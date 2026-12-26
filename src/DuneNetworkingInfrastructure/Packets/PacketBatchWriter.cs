using System.Buffers.Binary;
using DuneNetworkingUDP;
using DuneNetworkingInfrastructure.Correlation;
using DuneNetworkingInfrastructure.Security;

namespace DuneNetworkingInfrastructure.Packets;

/// <summary>
/// Callback delegate that populates a <see cref="PacketBatchWriter"/> with one or more packets
/// using caller-provided <paramref name="state"/> (use a <see langword="static"/> lambda for zero allocations).
/// Return <see langword="true"/> to commit all added packets, or <see langword="false"/> to roll back the batch.
/// </summary>
public delegate bool PacketBatchAction<TState>(ref PacketBatchWriter batch, ref TState state);

/// <summary>
/// Callback delegate that populates a <see cref="PacketBatchWriter"/> with one or more packets.
/// Return <see langword="true"/> to commit all added packets, or <see langword="false"/> to roll back the batch.
/// </summary>
public delegate bool PacketBatchAction(ref PacketBatchWriter batch);

/// <summary>
/// Zero-copy, stack-only writer that packs multiple packets into a single framed message
/// (and a single cipher call when encryption is active) while preserving strict per-peer FIFO order.
/// Wire envelope: <c>[0xFFFF:2B LE][Count:2B LE]([SubLen:2B LE][SubPacketId:2B LE][Optional 4B WireCid][Fields])*</c>.
/// </summary>
public ref struct PacketBatchWriter
{
    /// <summary>Reserved envelope <c>PacketId</c> identifying a packet batch frame (<c>0xFFFF</c>).</summary>
    public const ushort BatchPacketId = 0xFFFF;

    private readonly Span<byte> _buffer;
    private int _position;
    private int _count;

    internal PacketBatchWriter(Span<byte> buffer)
    {
        _buffer = buffer;
        _position = 0;
        _count = 0;
    }

    /// <summary>Gets the number of packets successfully added to this batch.</summary>
    public readonly int Count => _count;

    /// <summary>Gets the number of bytes written inside the batch body so far.</summary>
    public readonly int Position => _position;

    /// <summary>Gets the remaining writable bytes inside the batch body.</summary>
    public readonly int Remaining => _buffer.Length - _position;

    /// <summary>
    /// Appends a fire-and-forget packet directly into the batch buffer.
    /// Returns <see langword="false"/> without mutating the batch if it does not fit or serialization fails.
    /// </summary>
    public bool TryAdd<TPacket>(in TPacket packet)
        where TPacket : IPacketData<TPacket>
    {
        if (_count >= ushort.MaxValue || _buffer.Length - _position < 4)
        {
            return false;
        }

        int start = _position;
        BinaryPrimitives.WriteUInt16LittleEndian(_buffer.Slice(start + 2, 2), TPacket.PacketId);
        var writer = new PacketWriter(_buffer.Slice(start + 4));
        if (!packet.TryWrite(ref writer))
        {
            return false;
        }

        int subLen = 2 + writer.Position;
        if (subLen > ushort.MaxValue)
        {
            return false;
        }

        BinaryPrimitives.WriteUInt16LittleEndian(_buffer.Slice(start, 2), (ushort)subLen);
        _position = start + 2 + subLen;
        _count++;
        return true;
    }

    /// <summary>
    /// Appends a correlated reply matching <paramref name="request"/> directly into the batch buffer.
    /// Returns <see langword="false"/> without mutating the batch if it does not fit or serialization fails.
    /// </summary>
    public bool TryAddReply<TRequest, TResponse>(in TRequest request, in TResponse response)
        where TRequest : ICorrelatedPacketData<TRequest>
        where TResponse : ICorrelatedPacketData<TResponse> =>
        TryAddReply(request.CorrelationId, in response);

    /// <summary>
    /// Appends a correlated reply using a captured <paramref name="correlationId"/> directly into the batch buffer.
    /// Returns <see langword="false"/> without mutating the batch if it does not fit or serialization fails.
    /// </summary>
    public bool TryAddReply<TResponse>(int correlationId, in TResponse response)
        where TResponse : ICorrelatedPacketData<TResponse>
    {
        if (_count >= ushort.MaxValue || _buffer.Length - _position < 8)
        {
            return false;
        }

        int start = _position;
        int wireCorrelationId = (correlationId & RequestCorrelator.IdMask) | RequestCorrelator.ReplyBit;
        BinaryPrimitives.WriteUInt16LittleEndian(_buffer.Slice(start + 2, 2), TResponse.PacketId);
        BinaryPrimitives.WriteInt32LittleEndian(_buffer.Slice(start + 4, 4), wireCorrelationId);

        var writer = new PacketWriter(_buffer.Slice(start + 8));
        if (!response.TryWrite(ref writer))
        {
            return false;
        }

        int subLen = 6 + writer.Position;
        if (subLen > ushort.MaxValue)
        {
            return false;
        }

        BinaryPrimitives.WriteUInt16LittleEndian(_buffer.Slice(start, 2), (ushort)subLen);
        _position = start + 2 + subLen;
        _count++;
        return true;
    }
}

internal ref struct PacketBatchFrameWriter<TState> : IUdpFrameWriter
{
    private ref TState _state;
    private readonly PacketBatchAction<TState> _action;
    private readonly IPacketCipher? _cipher;
    private readonly UdpDeliveryMode _deliveryMode;

    internal PacketBatchFrameWriter(ref TState state, PacketBatchAction<TState> action, IPacketCipher? cipher, UdpDeliveryMode deliveryMode)
    {
        _state = ref state;
        _action = action;
        _cipher = cipher;
        _deliveryMode = deliveryMode;
    }

    internal bool SerializeFailed { get; private set; }

    internal bool EncryptFailed { get; private set; }

    public int Write(scoped Span<byte> destination)
    {
        int overhead = _cipher?.OverheadBytes ?? 0;
        if (destination.Length < 4 + overhead)
        {
            SerializeFailed = true;
            return -1;
        }

        BinaryPrimitives.WriteUInt16LittleEndian(destination, PacketBatchWriter.BatchPacketId);
        var batch = new PacketBatchWriter(destination.Slice(4, destination.Length - 4 - overhead));
        if (!_action(ref batch, ref _state) || batch.Count == 0)
        {
            SerializeFailed = true;
            return -1;
        }

        BinaryPrimitives.WriteUInt16LittleEndian(destination.Slice(2, 2), (ushort)batch.Count);
        int plainLen = 4 + batch.Position;
        if (_cipher is null)
        {
            return plainLen;
        }

        if (!_cipher.TryEncryptInPlace(destination.Slice(0, plainLen + overhead), plainLen, _deliveryMode, out int cipherLen))
        {
            EncryptFailed = true;
            return -1;
        }

        return cipherLen;
    }
}

internal ref struct PacketBatchSimpleFrameWriter : IUdpFrameWriter
{
    private readonly PacketBatchAction _action;
    private readonly IPacketCipher? _cipher;
    private readonly UdpDeliveryMode _deliveryMode;

    internal PacketBatchSimpleFrameWriter(PacketBatchAction action, IPacketCipher? cipher, UdpDeliveryMode deliveryMode)
    {
        _action = action;
        _cipher = cipher;
        _deliveryMode = deliveryMode;
    }

    internal bool SerializeFailed { get; private set; }

    internal bool EncryptFailed { get; private set; }

    public int Write(scoped Span<byte> destination)
    {
        int overhead = _cipher?.OverheadBytes ?? 0;
        if (destination.Length < 4 + overhead)
        {
            SerializeFailed = true;
            return -1;
        }

        BinaryPrimitives.WriteUInt16LittleEndian(destination, PacketBatchWriter.BatchPacketId);
        var batch = new PacketBatchWriter(destination.Slice(4, destination.Length - 4 - overhead));
        if (!_action(ref batch) || batch.Count == 0)
        {
            SerializeFailed = true;
            return -1;
        }

        BinaryPrimitives.WriteUInt16LittleEndian(destination.Slice(2, 2), (ushort)batch.Count);
        int plainLen = 4 + batch.Position;
        if (_cipher is null)
        {
            return plainLen;
        }

        if (!_cipher.TryEncryptInPlace(destination.Slice(0, plainLen + overhead), plainLen, _deliveryMode, out int cipherLen))
        {
            EncryptFailed = true;
            return -1;
        }

        return cipherLen;
    }
}
