using System.Net;
using DuneNetworking;
using DuneNetworkingInfrastructure.Peers;
using DuneNetworkingInfrastructure.Security;

namespace DuneNetworkingInfrastructure;

/// <summary>Configuration options for <see cref="DuneClient{TApp}"/>.</summary>
/// <typeparam name="TApp">Application state/context type.</typeparam>
public sealed class DuneClientOptions<TApp>
{
    /// <summary>Gets or initializes the target server endpoint (<see cref="IPEndPoint"/> or <see cref="DnsEndPoint"/>).</summary>
    public required EndPoint RemoteEndPoint { get; init; }

    /// <summary>Gets or initializes the per-attempt connect timeout. Defaults to 5 seconds.</summary>
    public TimeSpan ConnectTimeout { get; init; } = TimeSpan.FromSeconds(5);

    /// <summary>Gets or initializes Layer 1 transport options (defaults to 1 connection slot).</summary>
    public NetworkHostOptions Transport { get; init; } = new()
    {
        MaxConnections = 1,
        PreAllocatedConnections = 1,
    };

    /// <summary>Optional per-connection cipher factory invoked on connect (leave null for plaintext or handshake upgrade).</summary>
    public Func<ConnectionHandle, CipherEndpointRole, IPacketCipher>? CipherFactory { get; init; }

    /// <summary>Gets or initializes whether malformed envelopes or failed deserializations disconnect. Defaults to <see langword="true"/>.</summary>
    public bool DisconnectOnInvalidInbound { get; init; } = true;

    /// <summary>Gets or initializes consecutive outbound <see cref="SendStatus.BufferFull"/> drops before auto-disconnect (0 = drop + report only).</summary>
    public int MaxConsecutiveSendDrops { get; init; }

    /// <summary>Gets or initializes the correlation timeout sweep interval. Defaults to 100 ms.</summary>
    public TimeSpan CorrelationSweepInterval { get; init; } = TimeSpan.FromMilliseconds(100);

    /// <summary>Gets or initializes the maximum concurrent pending correlated requests. Defaults to 256.</summary>
    public int MaxPendingRequestsPerPeer { get; init; } = 256;

    /// <summary>Gets or initializes the automatic reconnection policy.</summary>
    public ReconnectPolicy Reconnect { get; init; } = new();

    /// <summary>Callback invoked on the dispatcher thread when connected.</summary>
    public Action<DunePeer<TApp>>? OnConnected { get; init; }

    /// <summary>Callback invoked on the dispatcher thread after disconnecting.</summary>
    public Action<DunePeer<TApp>, DisconnectReason>? OnDisconnected { get; init; }

    /// <summary>Callback invoked whenever <see cref="DuneClient{TApp}.State"/> changes.</summary>
    public Action<ClientConnectionState>? OnStateChanged { get; init; }

    /// <summary>Callback invoked whenever an inbound or outbound packet is dropped.</summary>
    public Action<PacketDropInfo>? OnPacketDropped { get; init; }
}
