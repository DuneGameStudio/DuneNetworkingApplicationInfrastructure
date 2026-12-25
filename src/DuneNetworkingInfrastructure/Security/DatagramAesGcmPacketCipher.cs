using System.Buffers.Binary;
using System.Security.Cryptography;

namespace DuneNetworkingInfrastructure.Security;

/// <summary>
/// Hardware-accelerated, zero-allocation in-place AES-GCM cipher safe for unreliable and out-of-order datagrams.
/// Appends an explicit 8-byte wire sequence number and 16-byte authentication tag
/// (<c>[Ciphertext: N][Seq: 8 B LE][Tag: 16 B]</c>) with a 64-packet sliding replay window.
/// Survives packet loss and reordering without breaking nonce sequencing or shifting plaintext.
/// </summary>
public sealed class DatagramAesGcmPacketCipher : IPacketCipher
{
    /// <summary>Wire sequence trailer length in bytes (8).</summary>
    public const int SequenceSizeBytes = 8;

    /// <summary>AES-GCM authentication tag length in bytes (16).</summary>
    public const int TagSizeBytes = 16;

    /// <summary>Total trailer overhead in bytes (8-byte sequence + 16-byte GCM tag).</summary>
    public const int TotalOverheadBytes = SequenceSizeBytes + TagSizeBytes;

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

    private ulong _replayHead;
    private ulong _replayBitmap;
    private bool _hasInbound;
    private int _disposed;

    /// <summary>
    /// Initializes a new <see cref="DatagramAesGcmPacketCipher"/> with a unique per-connection key and 12-byte salt.
    /// Never reuse the same <c>(key, salt)</c> pair across connections or reconnects.
    /// </summary>
    public DatagramAesGcmPacketCipher(ReadOnlySpan<byte> key, ReadOnlySpan<byte> salt, CipherEndpointRole role)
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
    public int OverheadBytes => TotalOverheadBytes;

    /// <inheritdoc />
    public bool TryEncryptInPlace(Span<byte> buffer, int plaintextLength, out int ciphertextLength)
    {
        if (Volatile.Read(ref _disposed) != 0 ||
            plaintextLength < 0 ||
            buffer.Length < TotalOverheadBytes ||
            plaintextLength > buffer.Length - TotalOverheadBytes)
        {
            ciphertextLength = 0;
            return false;
        }

        Span<byte> nonce = stackalloc byte[SaltSizeBytes];
        Span<byte> aad = stackalloc byte[12];
        Span<byte> dataSlice = buffer.Slice(0, plaintextLength);
        Span<byte> seqSlice = buffer.Slice(plaintextLength, SequenceSizeBytes);
        Span<byte> tagSlice = buffer.Slice(plaintextLength + SequenceSizeBytes, TagSizeBytes);

        // Serialize _encryptGcm access because OpenSSL EVP_CIPHER_CTX is not safe for concurrent Encrypt calls.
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
            BinaryPrimitives.WriteUInt64LittleEndian(seqSlice, seq);
            _encryptGcm.Encrypt(nonce, dataSlice, dataSlice, tagSlice, aad);
            _outboundSequence = seq + 1;
        }

        ciphertextLength = plaintextLength + TotalOverheadBytes;
        return true;
    }

    /// <inheritdoc />
    public bool TryDecryptInPlace(Span<byte> buffer, out int plaintextLength)
    {
        if (Volatile.Read(ref _disposed) != 0 || buffer.Length < TotalOverheadBytes)
        {
            plaintextLength = 0;
            return false;
        }

        int plainLen = buffer.Length - TotalOverheadBytes;
        ulong seq = BinaryPrimitives.ReadUInt64LittleEndian(buffer.Slice(plainLen, SequenceSizeBytes));

        Span<byte> nonce = stackalloc byte[SaltSizeBytes];
        Span<byte> aad = stackalloc byte[12];
        Span<byte> dataSlice = buffer.Slice(0, plainLen);
        ReadOnlySpan<byte> tagSlice = buffer.Slice(plainLen + SequenceSizeBytes, TagSizeBytes);

        // Serialize _decryptGcm, replay window, and Dispose() without contending with concurrent Encrypt calls.
        using (_decryptLock.EnterScope())
        {
            if (Volatile.Read(ref _disposed) != 0 || IsKnownReplay(seq))
            {
                plaintextLength = 0;
                return false;
            }

            BuildNonce(nonce, _inboundDirection, seq);
            BinaryPrimitives.WriteInt32LittleEndian(aad, plainLen);
            BinaryPrimitives.WriteUInt64LittleEndian(aad.Slice(4), seq);

            if (!TryDecryptCore(nonce, dataSlice, tagSlice, aad))
            {
                plaintextLength = 0;
                return false;
            }

            RecordAccepted(seq);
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

    private bool IsKnownReplay(ulong seq)
    {
        if (!_hasInbound)
        {
            return false;
        }

        if (seq > _replayHead)
        {
            return false;
        }

        ulong age = _replayHead - seq;
        if (age >= 64)
        {
            return true;
        }

        return (_replayBitmap & (1UL << (int)age)) != 0;
    }

    private void RecordAccepted(ulong seq)
    {
        if (!_hasInbound)
        {
            _hasInbound = true;
            _replayHead = seq;
            _replayBitmap = 1UL;
            return;
        }

        if (seq > _replayHead)
        {
            ulong delta = seq - _replayHead;
            _replayBitmap = delta >= 64 ? 1UL : (_replayBitmap << (int)delta) | 1UL;
            _replayHead = seq;
            return;
        }

        ulong age = _replayHead - seq;
        if (age < 64)
        {
            _replayBitmap |= 1UL << (int)age;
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
