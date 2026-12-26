using System.Buffers.Binary;
using DuneNetworkingUDP;
using DuneNetworkingInfrastructure.Packets;
using DuneNetworkingInfrastructure.Peers;

namespace DuneNetworkingInfrastructure.Dispatch;

/// <summary>
/// Zero-allocation value-type work item handed from the I/O thread to <see cref="IPacketDispatcher{TApp}"/>.
/// Carries a zero-copy <see cref="UdpFrameLease"/> for packet items. Ownership transfers to the dispatcher
/// when <see cref="IPacketDispatcher{TApp}.TryEnqueue"/> returns <see langword="true"/>;
/// callers must invoke <see cref="Execute"/> or <see cref="Discard"/> exactly once.
/// </summary>
/// <typeparam name="TApp">Application state/context type.</typeparam>
public struct NetworkWorkItem<TApp>
{
    private readonly DunePeer<TApp>? _peer;
    private UdpFrameLease _lease;
    private readonly PacketTrampoline<TApp>? _trampoline;
    private readonly PacketRegistry<TApp>? _registry;
    private readonly int _plaintextLength;
    private readonly int _wireCorrelationId;
    private readonly UdpDisconnectReason _reason;
    private readonly NetworkWorkKind _kind;
    private readonly ushort _packetId;
    private readonly ushort _batchCount;
    private readonly bool _isCorrelated;
    private readonly bool _disconnectOnInvalidInbound;

    internal static NetworkWorkItem<TApp> CreateConnected(DunePeer<TApp> peer) =>
        new(peer, default, null, null, 0, 0, UdpDisconnectReason.None, NetworkWorkKind.Connected, 0, 0, false, false);

    internal static NetworkWorkItem<TApp> CreateDisconnected(DunePeer<TApp> peer, UdpDisconnectReason reason) =>
        new(peer, default, null, null, 0, 0, reason, NetworkWorkKind.Disconnected, 0, 0, false, false);

    internal static NetworkWorkItem<TApp> CreatePacket(
        DunePeer<TApp> peer,
        UdpFrameLease lease,
        PacketTrampoline<TApp> trampoline,
        int plaintextLength,
        ushort packetId,
        int wireCorrelationId,
        bool isCorrelated) =>
        new(peer, lease, trampoline, null, plaintextLength, wireCorrelationId, UdpDisconnectReason.None, NetworkWorkKind.Packet, packetId, 0, isCorrelated, false);

    internal static NetworkWorkItem<TApp> CreatePacketBatch(
        DunePeer<TApp> peer,
        UdpFrameLease lease,
        PacketRegistry<TApp> registry,
        int plaintextLength,
        ushort batchCount,
        bool disconnectOnInvalidInbound) =>
        new(peer, lease, null, registry, plaintextLength, 0, UdpDisconnectReason.None, NetworkWorkKind.PacketBatch, PacketBatchWriter.BatchPacketId, batchCount, false, disconnectOnInvalidInbound);

    private NetworkWorkItem(
        DunePeer<TApp> peer,
        UdpFrameLease lease,
        PacketTrampoline<TApp>? trampoline,
        PacketRegistry<TApp>? registry,
        int plaintextLength,
        int wireCorrelationId,
        UdpDisconnectReason reason,
        NetworkWorkKind kind,
        ushort packetId,
        ushort batchCount,
        bool isCorrelated,
        bool disconnectOnInvalidInbound)
    {
        _peer = peer;
        _lease = lease;
        _trampoline = trampoline;
        _registry = registry;
        _plaintextLength = plaintextLength;
        _wireCorrelationId = wireCorrelationId;
        _reason = reason;
        _kind = kind;
        _packetId = packetId;
        _batchCount = batchCount;
        _isCorrelated = isCorrelated;
        _disconnectOnInvalidInbound = disconnectOnInvalidInbound;
    }

    /// <summary>Gets the kind of work encapsulated by this item.</summary>
    public readonly NetworkWorkKind Kind => _kind;

    /// <summary>Gets the peer associated with this event.</summary>
    public readonly DunePeer<TApp> Peer => _peer!;

    /// <summary>
    /// Gets the packet identifier when <see cref="Kind"/> is <see cref="NetworkWorkKind.Packet"/>
    /// or <see cref="NetworkWorkKind.PacketBatch"/> (<c>0xFFFF</c>).
    /// </summary>
    public readonly ushort PacketId => _packetId;

    /// <summary>Gets the disconnect reason when <see cref="Kind"/> is <see cref="NetworkWorkKind.Disconnected"/>.</summary>
    public readonly UdpDisconnectReason Reason => _reason;

    /// <summary>
    /// Executes this item on the caller's execution thread and guarantees release of any underlying
    /// <see cref="UdpFrameLease"/> via <see langword="finally"/> even if user logic throws.
    /// </summary>
    public void Execute() => ExecuteCore(out _);

    internal void ExecuteCore(out ushort failedPacketId)
    {
        UdpFrameLease lease = _lease;
        _lease = default;
        failedPacketId = _packetId;

        try
        {
            switch (_kind)
            {
                case NetworkWorkKind.Connected:
                    _peer?.InvokeOnPeerConnected();
                    break;
                case NetworkWorkKind.Packet:
                {
                    int headerBytes = _isCorrelated ? 6 : 2;
                    int bodyLength = _plaintextLength - headerBytes;
                    ReadOnlySpan<byte> body = bodyLength > 0
                        ? lease.Payload.Slice(headerBytes, bodyLength)
                        : ReadOnlySpan<byte>.Empty;
                    _trampoline!(_peer!, body, _wireCorrelationId);
                    break;
                }
                case NetworkWorkKind.PacketBatch:
                    ExecuteBatch(lease.Payload.Slice(0, _plaintextLength), out failedPacketId);
                    break;
                case NetworkWorkKind.Disconnected:
                    _peer?.InvokeOnPeerDisconnected(_reason);
                    break;
            }
        }
        finally
        {
            lease.Dispose();
        }
    }

    private void ExecuteBatch(ReadOnlySpan<byte> payload, out ushort failedPacketId)
    {
        DunePeer<TApp> peer = _peer!;
        PacketRegistry<TApp> registry = _registry!;
        int pos = 4;
        failedPacketId = PacketBatchWriter.BatchPacketId;

        for (int i = 0; i < _batchCount; i++)
        {
            if (pos + 2 > payload.Length)
            {
                ReportMalformedBatch(peer, PacketBatchWriter.BatchPacketId);
                return;
            }

            ushort subLen = BinaryPrimitives.ReadUInt16LittleEndian(payload.Slice(pos, 2));
            pos += 2;
            if (subLen < 2 || pos + subLen > payload.Length)
            {
                ReportMalformedBatch(peer, PacketBatchWriter.BatchPacketId);
                return;
            }

            ReadOnlySpan<byte> subFrame = payload.Slice(pos, subLen);
            pos += subLen;

            ushort subPacketId = BinaryPrimitives.ReadUInt16LittleEndian(subFrame);
            failedPacketId = subPacketId;
            if (subPacketId == PacketBatchWriter.BatchPacketId)
            {
                ReportMalformedBatch(peer, PacketBatchWriter.BatchPacketId);
                return;
            }

            if (!registry.TryLookup(subPacketId, out PacketDispatchEntry<TApp> entry))
            {
                peer.ReportDrop(PacketDirection.Inbound, PacketDropReason.UnknownPacketId, subPacketId);
                continue;
            }

            bool ok;
            if (entry.IsCorrelated)
            {
                if (subLen < 6)
                {
                    ReportMalformedBatch(peer, subPacketId);
                    return;
                }

                int wireCorrelationId = BinaryPrimitives.ReadInt32LittleEndian(subFrame.Slice(2, 4));
                ReadOnlySpan<byte> body = subLen > 6 ? subFrame.Slice(6, subLen - 6) : ReadOnlySpan<byte>.Empty;
                ok = entry.Trampoline!(peer, body, wireCorrelationId);
            }
            else
            {
                ReadOnlySpan<byte> body = subLen > 2 ? subFrame.Slice(2, subLen - 2) : ReadOnlySpan<byte>.Empty;
                ok = entry.Trampoline!(peer, body, 0);
            }

            if ((!ok && _disconnectOnInvalidInbound) || peer.IsDisconnectRequested || !peer.IsConnected)
            {
                return;
            }
        }

        if (pos != payload.Length)
        {
            ReportMalformedBatch(peer, PacketBatchWriter.BatchPacketId);
        }
    }

    private void ReportMalformedBatch(DunePeer<TApp> peer, ushort packetId)
    {
        peer.ReportDrop(PacketDirection.Inbound, PacketDropReason.MalformedEnvelope, packetId);
        if (_disconnectOnInvalidInbound)
        {
            peer.Disconnect(UdpDisconnectReason.ProtocolError);
        }
    }

    /// <summary>Releases any underlying <see cref="UdpFrameLease"/> without invoking application logic.</summary>
    public void Discard()
    {
        UdpFrameLease lease = _lease;
        _lease = default;
        lease.Dispose();
        if (_kind == NetworkWorkKind.Disconnected)
        {
            _peer?.FailPendingCorrelations();
        }
    }
}
