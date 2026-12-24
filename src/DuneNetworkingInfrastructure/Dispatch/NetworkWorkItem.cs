using DuneNetworking;
using DuneNetworkingInfrastructure.Packets;
using DuneNetworkingInfrastructure.Peers;

namespace DuneNetworkingInfrastructure.Dispatch;

/// <summary>
/// Zero-allocation value-type work item handed from Layer 2's I/O thread to <see cref="IPacketDispatcher{TApp}"/>.
/// Carries a zero-copy <see cref="FrameLease"/> for packet items. Ownership transfers to the dispatcher
/// when <see cref="IPacketDispatcher{TApp}.TryEnqueue"/> returns <see langword="true"/>;
/// callers must invoke <see cref="Execute"/> or <see cref="Discard"/> exactly once.
/// </summary>
/// <typeparam name="TApp">Application state/context type.</typeparam>
public struct NetworkWorkItem<TApp>
{
    private readonly DunePeer<TApp>? _peer;
    private FrameLease _lease;
    private readonly PacketTrampoline<TApp>? _trampoline;
    private readonly int _plaintextLength;
    private readonly int _wireCorrelationId;
    private readonly DisconnectReason _reason;
    private readonly NetworkWorkKind _kind;
    private readonly ushort _packetId;
    private readonly bool _isCorrelated;

    internal static NetworkWorkItem<TApp> CreateConnected(DunePeer<TApp> peer) =>
        new(peer, default, null, 0, 0, DisconnectReason.None, NetworkWorkKind.Connected, 0, false);

    internal static NetworkWorkItem<TApp> CreateDisconnected(DunePeer<TApp> peer, DisconnectReason reason) =>
        new(peer, default, null, 0, 0, reason, NetworkWorkKind.Disconnected, 0, false);

    internal static NetworkWorkItem<TApp> CreatePacket(
        DunePeer<TApp> peer,
        FrameLease lease,
        PacketTrampoline<TApp> trampoline,
        int plaintextLength,
        ushort packetId,
        int wireCorrelationId,
        bool isCorrelated) =>
        new(peer, lease, trampoline, plaintextLength, wireCorrelationId, DisconnectReason.None, NetworkWorkKind.Packet, packetId, isCorrelated);

    private NetworkWorkItem(
        DunePeer<TApp> peer,
        FrameLease lease,
        PacketTrampoline<TApp>? trampoline,
        int plaintextLength,
        int wireCorrelationId,
        DisconnectReason reason,
        NetworkWorkKind kind,
        ushort packetId,
        bool isCorrelated)
    {
        _peer = peer;
        _lease = lease;
        _trampoline = trampoline;
        _plaintextLength = plaintextLength;
        _wireCorrelationId = wireCorrelationId;
        _reason = reason;
        _kind = kind;
        _packetId = packetId;
        _isCorrelated = isCorrelated;
    }

    /// <summary>Gets the kind of work encapsulated by this item.</summary>
    public readonly NetworkWorkKind Kind => _kind;

    /// <summary>Gets the peer associated with this event.</summary>
    public readonly DunePeer<TApp> Peer => _peer!;

    /// <summary>Gets the packet identifier when <see cref="Kind"/> is <see cref="NetworkWorkKind.Packet"/>.</summary>
    public readonly ushort PacketId => _packetId;

    /// <summary>Gets the disconnect reason when <see cref="Kind"/> is <see cref="NetworkWorkKind.Disconnected"/>.</summary>
    public readonly DisconnectReason Reason => _reason;

    /// <summary>
    /// Executes this item on the caller's execution thread and guarantees release of any underlying
    /// <see cref="FrameLease"/> via <see langword="finally"/> even if user logic throws.
    /// </summary>
    public void Execute()
    {
        FrameLease lease = _lease;
        _lease = default;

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

    /// <summary>Releases any underlying <see cref="FrameLease"/> without invoking application logic.</summary>
    public void Discard()
    {
        FrameLease lease = _lease;
        _lease = default;
        lease.Dispose();
        if (_kind == NetworkWorkKind.Disconnected)
        {
            _peer?.FailPendingCorrelations();
        }
    }
}
