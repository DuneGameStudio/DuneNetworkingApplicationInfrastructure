using System.Buffers.Binary;
using System.Security.Cryptography;

namespace DuneNetworkingInfrastructure.Security;

/// <summary>
/// Hardware-accelerated, zero-allocation in-place AES-GCM cipher with directional sequence nonces
/// and AAD binding of frame plaintext length and stream sequence.
/// Thread-safe for full-duplex concurrent <see cref="TryEncryptInPlace"/>, <see cref="TryDecryptInPlace"/>,
/// and <see cref="Dispose"/>. For lossy/reordered UDP datagrams, prefer <see cref="DatagramAesGcmPacketCipher"/>.
/// </summary>
public sealed class AesGcmPacketCipher : IPacketCipher
{
    /// <summary>AES-GCM authentication tag length in bytes (16).</summary>
    public const int TagSizeBytes = 16;

    /// <summary>Required per-connection salt length in bytes (12).</summary>
    public const int SaltSizeBytes = 12;

    private const uint ClientToServerDirection = 0x43_53_44_4Eu;
    private const uint ServerToClientDirection = 0x53_43_44_4Eu;

    private readonly Lock _encryptLock = new();
    private readonly Lock _decryptLock = new();
    private readonly AesGcm _encryptGcm;
    private readonly AesGcm _decryptGcm;
    private readonly byte[] _salt;
    private readonly uint _outboundDirection;
    private readonly uint _inboundDirection;
    private ulong _outboundSequence;
    private ulong _inboundSequence;
    private int _disposed;

    /// <summary>
    /// Initializes a new <see cref="AesGcmPacketCipher"/> with a unique per-connection key and 12-byte salt.
    /// Never reuse the same <c>(key, salt)</c> pair across connections or reconnects.
    /// </summary>
    public AesGcmPacketCipher(ReadOnlySpan<byte> key, ReadOnlySpan<byte> salt, CipherEndpointRole role)
    {
        if (key.Length is not (16 or 24 or 32))
        {
            throw new ArgumentException("AES-GCM key must be 16, 24, or 32 bytes.", nameof(key));
        }

        if (salt.Length != SaltSizeBytes)
        {
            throw new ArgumentException($"Salt must be exactly {SaltSizeBytes} bytes.", nameof(salt));
        }

        if (role is not (CipherEndpointRole.Client or CipherEndpointRole.Server))
        {
            throw new ArgumentOutOfRangeException(nameof(role), role, "Role must be Client or Server.");
        }

        _encryptGcm = new AesGcm(key, TagSizeBytes);
        _decryptGcm = new AesGcm(key, TagSizeBytes);
        _salt = salt.ToArray();
        _outboundDirection = role == CipherEndpointRole.Client ? ClientToServerDirection : ServerToClientDirection;
        _inboundDirection = role == CipherEndpointRole.Client ? ServerToClientDirection : ClientToServerDirection;
    }

    /// <inheritdoc />
    public int OverheadBytes => TagSizeBytes;

    /// <inheritdoc />
    public bool TryEncryptInPlace(Span<byte> buffer, int plaintextLength, out int ciphertextLength)
    {
        if (Volatile.Read(ref _disposed) != 0 ||
            plaintextLength < 0 ||
            buffer.Length < TagSizeBytes ||
            plaintextLength > buffer.Length - TagSizeBytes)
        {
            ciphertextLength = 0;
            return false;
        }

        Span<byte> nonce = stackalloc byte[SaltSizeBytes];
        Span<byte> aad = stackalloc byte[12];
        Span<byte> dataSlice = buffer.Slice(0, plaintextLength);
        Span<byte> tagSlice = buffer.Slice(plaintextLength, TagSizeBytes);

        // Serialize _encryptGcm and _outboundSequence without contending with concurrent Decrypt calls.
        using (_encryptLock.EnterScope())
        {
            if (Volatile.Read(ref _disposed) != 0 || _outboundSequence == ulong.MaxValue)
            {
                ciphertextLength = 0;
                return false;
            }

            ulong seq = _outboundSequence;
            BuildNonce(nonce, _outboundDirection, seq);
            BinaryPrimitives.WriteInt32LittleEndian(aad, plaintextLength);
            BinaryPrimitives.WriteUInt64LittleEndian(aad.Slice(4), seq);
            _encryptGcm.Encrypt(nonce, dataSlice, dataSlice, tagSlice, aad);
            _outboundSequence = seq + 1;
        }

        ciphertextLength = plaintextLength + TagSizeBytes;
        return true;
    }

    /// <inheritdoc />
    public bool TryDecryptInPlace(Span<byte> buffer, out int plaintextLength)
    {
        if (Volatile.Read(ref _disposed) != 0 || buffer.Length < TagSizeBytes)
        {
            plaintextLength = 0;
            return false;
        }

        int plainLen = buffer.Length - TagSizeBytes;
        Span<byte> nonce = stackalloc byte[SaltSizeBytes];
        Span<byte> aad = stackalloc byte[12];
        Span<byte> dataSlice = buffer.Slice(0, plainLen);
        ReadOnlySpan<byte> tagSlice = buffer.Slice(plainLen, TagSizeBytes);

        // Serialize _decryptGcm, _inboundSequence, and Dispose() without contending with concurrent Encrypt calls.
        using (_decryptLock.EnterScope())
        {
            if (Volatile.Read(ref _disposed) != 0 || _inboundSequence == ulong.MaxValue)
            {
                plaintextLength = 0;
                return false;
            }

            ulong seq = _inboundSequence;
            BuildNonce(nonce, _inboundDirection, seq);
            BinaryPrimitives.WriteInt32LittleEndian(aad, plainLen);
            BinaryPrimitives.WriteUInt64LittleEndian(aad.Slice(4), seq);

            if (!TryDecryptCore(nonce, dataSlice, tagSlice, aad))
            {
                plaintextLength = 0;
                return false;
            }

            _inboundSequence = seq + 1;
        }

        plaintextLength = plainLen;
        return true;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        // Fixed lock order (_encryptLock -> _decryptLock) prevents racing active Encrypt/Decrypt calls.
        using (_encryptLock.EnterScope())
        {
            using (_decryptLock.EnterScope())
            {
                _encryptGcm.Dispose();
                _decryptGcm.Dispose();
                CryptographicOperations.ZeroMemory(_salt);
            }
        }
    }

    private void BuildNonce(Span<byte> nonce, uint directionPrefix, ulong sequence)
    {
        BinaryPrimitives.WriteUInt32LittleEndian(nonce, directionPrefix);
        BinaryPrimitives.WriteUInt64LittleEndian(nonce.Slice(4), sequence);

        for (int i = 0; i < SaltSizeBytes; i++)
        {
            nonce[i] ^= _salt[i];
        }
    }

    private bool TryDecryptCore(
        ReadOnlySpan<byte> nonce,
        Span<byte> inPlaceData,
        ReadOnlySpan<byte> tag,
        ReadOnlySpan<byte> aad)
    {
        // Isolated BCL boundary: AesGcm.Decrypt throws CryptographicException on authentication failure.
        try
        {
            _decryptGcm.Decrypt(nonce, inPlaceData, tag, inPlaceData, aad);
            return true;
        }
        catch (CryptographicException)
        {
            return false;
        }
    }
}
