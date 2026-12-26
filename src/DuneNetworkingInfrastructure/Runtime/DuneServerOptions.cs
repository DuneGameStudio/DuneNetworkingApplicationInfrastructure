using System.Net;
using DuneNetworkingUDP;
using DuneNetworkingInfrastructure.Peers;
using DuneNetworkingInfrastructure.Security;

namespace DuneNetworkingInfrastructure;

/// <summary>Configuration options for <see cref="DuneServer{TApp}"/> over UDP.</summary>
/// <typeparam name="TApp">Application state/context type.</typeparam>
public sealed class DuneServerOptions<TApp>
{
    /// <summary>Gets or initializes the local IP endpoint to bind. Defaults to <c>[::]:7777</c>.</summary>
    public IPEndPoint BindEndPoint { get; init; } = new(IPAddress.IPv6Any, 7777);

    /// <summary>Gets or initializes the UDP transport options.</summary>
    public UdpNetworkHostOptions Transport { get; init; } = new();

    /// <summary>Gets or initializes the UDP listener options (including optional Linux <c>SO_REUSEPORT</c>).</summary>
    public UdpListenerOptions Listener { get; init; } = new();

    /// <summary>Optional per-session cipher factory invoked on connect (leave null for plaintext or handshake upgrade).</summary>
    public Func<UdpConnectionHandle, CipherEndpointRole, IPacketCipher>? CipherFactory { get; init; }

    /// <summary>Gets or initializes whether malformed envelopes or failed deserializations disconnect the peer. Defaults to <see langword="true"/>.</summary>
    public bool DisconnectOnInvalidInbound { get; init; } = true;

    /// <summary>
    /// Gets or initializes whether inbound cipher decryption/authentication failures disconnect the peer.
    /// Defaults to <see langword="false"/> on UDP so forged, replayed, or &gt;64-late datagrams drop and report
    /// <see cref="PacketDropReason.DecryptFailed"/> without terminating the session.
    /// </summary>
    public bool DisconnectOnDecryptFailed { get; init; }

    /// <summary>
    /// Gets or initializes consecutive outbound <see cref="UdpSendStatus.BufferFull"/> drops before auto-disconnecting
    /// a slow peer (0 = drop + report only).
    /// </summary>
    public int MaxConsecutiveSendDrops { get; init; }

    /// <summary>Gets or initializes the shared correlation timeout sweep interval. Defaults to 100 ms.</summary>
    public TimeSpan CorrelationSweepInterval { get; init; } = TimeSpan.FromMilliseconds(100);

    /// <summary>Gets or initializes the maximum concurrent pending correlated requests per peer. Defaults to 256.</summary>
    public int MaxPendingRequestsPerPeer { get; init; } = 256;

    /// <summary>Gets or initializes the default delivery mode used when sending packets without an explicit mode.</summary>
    public UdpDeliveryMode DefaultDeliveryMode { get; init; } = UdpDeliveryMode.UnreliableSequenced;

    /// <summary>Callback invoked on the dispatcher thread when a peer connects.</summary>
    public Action<DunePeer<TApp>>? OnPeerConnected { get; init; }

    /// <summary>Callback invoked on the dispatcher thread after a peer disconnects.</summary>
    public Action<DunePeer<TApp>, UdpDisconnectReason>? OnPeerDisconnected { get; init; }

    /// <summary>Callback invoked whenever an inbound or outbound packet is dropped.</summary>
    public Action<PacketDropInfo>? OnPacketDropped { get; init; }
}
