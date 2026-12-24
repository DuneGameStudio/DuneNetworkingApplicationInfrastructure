using System.Net;
using DuneNetworking;
using DuneNetworkingInfrastructure.Peers;
using DuneNetworkingInfrastructure.Security;

namespace DuneNetworkingInfrastructure;

/// <summary>Configuration options for <see cref="DuneServer{TApp}"/>.</summary>
/// <typeparam name="TApp">Application state/context type.</typeparam>
public sealed class DuneServerOptions<TApp>
{
    /// <summary>Gets or initializes the local IP endpoint to bind. Defaults to <c>[::]:7777</c>.</summary>
    public IPEndPoint BindEndPoint { get; init; } = new(IPAddress.IPv6Any, 7777);

    /// <summary>Gets or initializes Layer 1 transport options.</summary>
    public NetworkHostOptions Transport { get; init; } = new();

    /// <summary>Gets or initializes Layer 1 listener options (defaults to <c>Backlog = 2,048</c>).</summary>
    public ListenerOptions Listener { get; init; } = new();

    /// <summary>Optional per-connection cipher factory invoked on connect (leave null for plaintext or handshake upgrade).</summary>
    public Func<ConnectionHandle, CipherEndpointRole, IPacketCipher>? CipherFactory { get; init; }

    /// <summary>Gets or initializes whether malformed envelopes or failed deserializations disconnect the peer. Defaults to <see langword="true"/>.</summary>
    public bool DisconnectOnInvalidInbound { get; init; } = true;

    /// <summary>
    /// Gets or initializes consecutive outbound <see cref="SendStatus.BufferFull"/> drops before auto-disconnecting
    /// a slow peer with <see cref="DisconnectReason.SendBackpressure"/> (0 = drop + report only).
    /// </summary>
    public int MaxConsecutiveSendDrops { get; init; }

    /// <summary>Gets or initializes the shared correlation timeout sweep interval. Defaults to 100 ms.</summary>
    public TimeSpan CorrelationSweepInterval { get; init; } = TimeSpan.FromMilliseconds(100);

    /// <summary>Gets or initializes the maximum concurrent pending correlated requests per peer. Defaults to 256.</summary>
    public int MaxPendingRequestsPerPeer { get; init; } = 256;

    /// <summary>Callback invoked on the dispatcher thread when a peer connects.</summary>
    public Action<DunePeer<TApp>>? OnPeerConnected { get; init; }

    /// <summary>Callback invoked on the dispatcher thread after a peer disconnects.</summary>
    public Action<DunePeer<TApp>, DisconnectReason>? OnPeerDisconnected { get; init; }

    /// <summary>Callback invoked whenever an inbound or outbound packet is dropped.</summary>
    public Action<PacketDropInfo>? OnPacketDropped { get; init; }
}
