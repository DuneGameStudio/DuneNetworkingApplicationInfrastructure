using System.Buffers.Binary;
using System.Security.Cryptography;
using DuneNetworkingUDP;

namespace DuneNetworkingInfrastructure.Security;

/// <summary>
/// Hardware-accelerated, zero-allocation in-place AES-GCM cipher safe for unreliable and out-of-order datagrams.
/// Appends an explicit 8-byte wire sequence number and 16-byte authentication tag
/// (<c>[Ciphertext: N][Seq: 8 B LE][Tag: 16 B]</c>) with independent per-<see cref="UdpDeliveryMode"/> lanes
/// (separate outbound sequences, 64-packet sliding replay windows, nonce direction bits, and 13-byte AAD).
/// Survives packet loss, reordering, and mixed delivery modes without breaking nonce sequencing or allowing cross-lane replay.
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
    private const byte LaneSequenced = 0;
    private const byte LaneUnreliable = 1;
    private const int AadSizeBytes = 13;

    private readonly Lock _encryptLock = new();
    private readonly Lock _decryptLock = new();
    private readonly AesGcm _encryptGcm;
    private readonly AesGcm _decryptGcm;
    private readonly byte[] _salt;
    private readonly uint _outboundDirection;
    private readonly uint _inboundDirection;

    // Lane 0: UdpDeliveryMode.UnreliableSequenced
    private ulong _outboundSeqSequenced;
    private ulong _replayHeadSeq;
    private ulong _replayBitmapSeq;
    private bool _hasInboundSeq;

    // Lane 1: UdpDeliveryMode.Unreliable
    private ulong _outboundSeqUnreliable;
    private ulong _replayHeadUnrel;
    private ulong _replayBitmapUnrel;
    private bool _hasInboundUnrel;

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
    public bool TryEncryptInPlace(Span<byte> buffer, int plaintextLength, out int ciphertextLength) =>
        TryEncryptInPlace(buffer, plaintextLength, UdpDeliveryMode.UnreliableSequenced, out ciphertextLength);

    /// <inheritdoc />
    public bool TryEncryptInPlace(Span<byte> buffer, int plaintextLength, UdpDeliveryMode mode, out int ciphertextLength)
    {
        if (Volatile.Read(ref _disposed) != 0 ||
            plaintextLength < 0 ||
            buffer.Length < TotalOverheadBytes ||
            plaintextLength > buffer.Length - TotalOverheadBytes)
        {
            ciphertextLength = 0;
            return false;
        }

        byte lane = GetLane(mode);
        Span<byte> nonce = stackalloc byte[SaltSizeBytes];
        Span<byte> aad = stackalloc byte[AadSizeBytes];
        Span<byte> dataSlice = buffer.Slice(0, plaintextLength);
        Span<byte> seqSlice = buffer.Slice(plaintextLength, SequenceSizeBytes);
        Span<byte> tagSlice = buffer.Slice(plaintextLength + SequenceSizeBytes, TagSizeBytes);

        // Serialize _encryptGcm access because OpenSSL EVP_CIPHER_CTX is not safe for concurrent Encrypt calls.
        using (_encryptLock.EnterScope())
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                ciphertextLength = 0;
                return false;
            }

            ref ulong outboundSequence = ref (lane == LaneUnreliable ? ref _outboundSeqUnreliable : ref _outboundSeqSequenced);
            if (outboundSequence == ulong.MaxValue)
            {
                ciphertextLength = 0;
                return false;
            }

            ulong seq = outboundSequence;
            BuildNonce(nonce, _outboundDirection ^ lane, seq);
            BinaryPrimitives.WriteInt32LittleEndian(aad, plaintextLength);
            BinaryPrimitives.WriteUInt64LittleEndian(aad.Slice(4), seq);
            aad[12] = lane;
            BinaryPrimitives.WriteUInt64LittleEndian(seqSlice, seq);
            _encryptGcm.Encrypt(nonce, dataSlice, dataSlice, tagSlice, aad);
            outboundSequence = seq + 1;
        }

        ciphertextLength = plaintextLength + TotalOverheadBytes;
        return true;
    }

    /// <inheritdoc />
    public bool TryDecryptInPlace(Span<byte> buffer, out int plaintextLength) =>
        TryDecryptInPlace(buffer, UdpDeliveryMode.UnreliableSequenced, out plaintextLength);

    /// <inheritdoc />
    public bool TryDecryptInPlace(Span<byte> buffer, UdpDeliveryMode mode, out int plaintextLength)
    {
        if (Volatile.Read(ref _disposed) != 0 || buffer.Length < TotalOverheadBytes)
        {
            plaintextLength = 0;
            return false;
        }

        byte lane = GetLane(mode);
        int plainLen = buffer.Length - TotalOverheadBytes;
        ulong seq = BinaryPrimitives.ReadUInt64LittleEndian(buffer.Slice(plainLen, SequenceSizeBytes));

        Span<byte> nonce = stackalloc byte[SaltSizeBytes];
        Span<byte> aad = stackalloc byte[AadSizeBytes];
        Span<byte> dataSlice = buffer.Slice(0, plainLen);
        ReadOnlySpan<byte> tagSlice = buffer.Slice(plainLen + SequenceSizeBytes, TagSizeBytes);

        // Serialize _decryptGcm, per-lane replay window, and Dispose() without contending with concurrent Encrypt calls.
        using (_decryptLock.EnterScope())
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                plaintextLength = 0;
                return false;
            }

            ref ulong replayHead = ref (lane == LaneUnreliable ? ref _replayHeadUnrel : ref _replayHeadSeq);
            ref ulong replayBitmap = ref (lane == LaneUnreliable ? ref _replayBitmapUnrel : ref _replayBitmapSeq);
            ref bool hasInbound = ref (lane == LaneUnreliable ? ref _hasInboundUnrel : ref _hasInboundSeq);

            if (IsKnownReplay(seq, replayHead, replayBitmap, hasInbound))
            {
                plaintextLength = 0;
                return false;
            }

            BuildNonce(nonce, _inboundDirection ^ lane, seq);
            BinaryPrimitives.WriteInt32LittleEndian(aad, plainLen);
            BinaryPrimitives.WriteUInt64LittleEndian(aad.Slice(4), seq);
            aad[12] = lane;

            if (!TryDecryptCore(nonce, dataSlice, tagSlice, aad))
            {
                plaintextLength = 0;
                return false;
            }

            RecordAccepted(seq, ref replayHead, ref replayBitmap, ref hasInbound);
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

    private static byte GetLane(UdpDeliveryMode mode) =>
        mode == UdpDeliveryMode.Unreliable ? LaneUnreliable : LaneSequenced;

    private static bool IsKnownReplay(ulong seq, ulong replayHead, ulong replayBitmap, bool hasInbound)
    {
        if (!hasInbound)
        {
            return false;
        }

        if (seq > replayHead)
        {
            return false;
        }

        ulong age = replayHead - seq;
        if (age >= 64)
        {
            return true;
        }

        return (replayBitmap & (1UL << (int)age)) != 0;
    }

    private static void RecordAccepted(ulong seq, ref ulong replayHead, ref ulong replayBitmap, ref bool hasInbound)
    {
        if (!hasInbound)
        {
            hasInbound = true;
            replayHead = seq;
            replayBitmap = 1UL;
            return;
        }

        if (seq > replayHead)
        {
            ulong delta = seq - replayHead;
            replayBitmap = delta >= 64 ? 1UL : (replayBitmap << (int)delta) | 1UL;
            replayHead = seq;
            return;
        }

        ulong age = replayHead - seq;
        if (age < 64)
        {
            replayBitmap |= 1UL << (int)age;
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
