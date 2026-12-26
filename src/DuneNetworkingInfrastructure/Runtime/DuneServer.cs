using System.Diagnostics;
using System.Net;
using DuneNetworkingUDP;
using DuneNetworkingInfrastructure.Dispatch;
using DuneNetworkingInfrastructure.Packets;
using DuneNetworkingInfrastructure.Peers;
using DuneNetworkingInfrastructure.Security;

namespace DuneNetworkingInfrastructure;

/// <summary>
/// High-concurrency UDP application server built on <see cref="UdpNetworkHost"/> and <see cref="IPacketDispatcher{TApp}"/>.
/// Guarantees all packet execution and peer lifecycle callbacks run off the I/O threads.
/// </summary>
/// <typeparam name="TApp">Application state/context type.</typeparam>
public sealed class DuneServer<TApp> : IAsyncDisposable, IDisposable
{
    private readonly PacketRegistry<TApp> _registry;
    private readonly IPacketDispatcher<TApp> _dispatcher;
    private readonly DuneServerOptions<TApp> _options;
    private readonly UdpNetworkHost _host;
    private readonly int _effectiveMaxPayloadLength;
    private readonly Lock _lifecycleLock = new();
    private UdpServerListener? _listener;
    private Timer? _correlationSweepTimer;
    private Task? _stopCoreTask;
    private int _isSweeping;
    private bool _started;
    private bool _stopped;

    /// <summary>Initializes a new <see cref="DuneServer{TApp}"/>.</summary>
    public DuneServer(
        TApp app,
        PacketRegistry<TApp> registry,
        IPacketDispatcher<TApp> dispatcher,
        DuneServerOptions<TApp>? options = null)
    {
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentNullException.ThrowIfNull(dispatcher);

        App = app;
        _registry = registry;
        _dispatcher = dispatcher;
        _options = options ?? new DuneServerOptions<TApp>();

        if (_options.MaxPendingRequestsPerPeer is < 1 or > 1_048_576)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "MaxPendingRequestsPerPeer must be between 1 and 1,048,576.");
        }

        if (_options.MaxConsecutiveSendDrops < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "MaxConsecutiveSendDrops cannot be negative.");
        }

        if (_options.CorrelationSweepInterval < TimeSpan.Zero ||
            _options.CorrelationSweepInterval.TotalMilliseconds > uint.MaxValue - 1)
        {
            throw new ArgumentOutOfRangeException(
                nameof(options),
                $"CorrelationSweepInterval must be between TimeSpan.Zero and {uint.MaxValue - 1} ms.");
        }

        if (_options.Transport.MaxConnections < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "Transport.MaxConnections must be at least 1.");
        }

        Peers = new PeerTable<TApp>(_options.Transport.MaxConnections);
        Sessions = new SessionManager<TApp>();
        _effectiveMaxPayloadLength = _options.Transport.MaxPayloadBytes;

        UdpNetworkHostOptions resolvedTransport = InboundFrameProcessor.BuildResolvedTransportOptions(
            _options.Transport,
            _options.OnPacketDropped);
        _host = new UdpNetworkHost(resolvedTransport, new TransportBridge(this));
    }

    /// <summary>Gets the shared application context.</summary>
    public TApp App { get; }

    /// <summary>Gets the O(1) slot-indexed table of active peers.</summary>
    public PeerTable<TApp> Peers { get; }

    /// <summary>Gets the named room/session manager.</summary>
    public SessionManager<TApp> Sessions { get; }

    /// <summary>Gets the bound listening endpoint after <see cref="Start"/> succeeds.</summary>
    public IPEndPoint? BoundEndPoint => _listener?.BoundEndPoint;

    /// <summary>Gets a value indicating whether the server is actively listening.</summary>
    public bool IsRunning => Volatile.Read(ref _started) && !Volatile.Read(ref _stopped);

    /// <summary>Gets the number of currently active peers.</summary>
    public int ActivePeerCount => Peers.Count;

    /// <summary>Freezes the packet registry, binds the UDP listener, and begins accepting sessions.</summary>
    public void Start()
    {
        using (_lifecycleLock.EnterScope())
        {
            ObjectDisposedException.ThrowIf(_stopped, this);
            if (_started)
            {
                throw new InvalidOperationException("DuneServer has already been started.");
            }

            _registry.Freeze();
            _listener = _host.StartListener(_options.BindEndPoint, _options.Listener);
            _started = true;

            if (_options.CorrelationSweepInterval > TimeSpan.Zero)
            {
                _correlationSweepTimer = new Timer(
                    static state => ((DuneServer<TApp>)state!).SweepCorrelators(),
                    this,
                    _options.CorrelationSweepInterval,
                    _options.CorrelationSweepInterval);
            }
        }
    }

    /// <summary>Broadcasts a fire-and-forget packet to all active peers with zero allocations.</summary>
    public (int SentCount, int FailedCount) Broadcast<TPacket>(
        in TPacket packet,
        UdpConnectionHandle exclude = default,
        UdpDeliveryMode? deliveryMode = null)
        where TPacket : IPacketData<TPacket> =>
        Peers.Broadcast(in packet, exclude, deliveryMode ?? _options.DefaultDeliveryMode);

    /// <summary>Stops listening, disconnects active peers, stops timers, and awaits clean transport drain.</summary>
    public Task StopAsync(CancellationToken cancellationToken = default)
    {
        Task core;
        using (_lifecycleLock.EnterScope())
        {
            _stopped = true;
            _stopCoreTask ??= StopCoreAsync();
            core = _stopCoreTask;
        }

        return cancellationToken.CanBeCanceled ? core.WaitAsync(cancellationToken) : core;
    }

    private async Task StopCoreAsync()
    {
        Timer? timer;
        using (_lifecycleLock.EnterScope())
        {
            timer = _correlationSweepTimer;
            _correlationSweepTimer = null;
        }

        if (timer is not null)
        {
            await timer.DisposeAsync().ConfigureAwait(false);
        }

        await _host.ShutdownAsync().ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        await StopAsync().ConfigureAwait(false);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        StopAsync().GetAwaiter().GetResult();
    }

    private void SweepCorrelators()
    {
        if (Interlocked.CompareExchange(ref _isSweeping, 1, 0) != 0)
        {
            return;
        }

        try
        {
            Peers.SweepCorrelators(Stopwatch.GetTimestamp());
        }
        finally
        {
            Volatile.Write(ref _isSweeping, 0);
        }
    }

    private sealed class TransportBridge(DuneServer<TApp> server) : IUdpTransportCallbacks
    {
        public void OnConnected(UdpConnectionContext ctx)
        {
            IPacketCipher? cipher = server._options.CipherFactory?.Invoke(ctx.Handle, CipherEndpointRole.Server);
            int negotiated = server._host.GetNegotiatedMaxPayload(ctx.Handle);
            int maxPayload = negotiated > 0 ? Math.Min(negotiated, server._effectiveMaxPayloadLength) : server._effectiveMaxPayloadLength;

            var peer = new DunePeer<TApp>(
                server._host,
                ctx.Handle,
                ctx.RemoteEndPoint,
                server.App,
                maxPayload,
                server._options.MaxPendingRequestsPerPeer,
                server._options.MaxConsecutiveSendDrops,
                server._options.DisconnectOnInvalidInbound,
                server._options.DefaultDeliveryMode,
                cipher,
                server._options.OnPeerConnected,
                server._options.OnPeerDisconnected,
                server._options.OnPacketDropped);

            ctx.Tag = peer;
            server.Peers.Register(peer);

            if (server._dispatcher.TryEnqueue(NetworkWorkItem<TApp>.CreateConnected(peer)))
            {
                peer.MarkConnectedEnqueued();
            }
            else
            {
                peer.ReportDrop(PacketDirection.Inbound, PacketDropReason.DispatcherRejected, 0);
                peer.Disconnect(UdpDisconnectReason.LocalDisconnect);
            }
        }

        public bool TryAuthenticateFrame(UdpConnectionContext ctx, Span<byte> payload, UdpDeliveryMode mode, out int authenticatedLength) =>
            InboundFrameProcessor.TryAuthenticate<TApp>(
                ctx,
                payload,
                mode,
                server._options.DisconnectOnDecryptFailed,
                out authenticatedLength);

        public void OnFrame(UdpConnectionContext ctx, UdpFrameLease lease, UdpDeliveryMode mode)
        {
            InboundFrameProcessor.ProcessDecrypted(
                ctx,
                lease,
                server._registry,
                server._dispatcher,
                server._options.DisconnectOnInvalidInbound);
        }

        public void OnDisconnected(UdpConnectionContext ctx, UdpDisconnectReason reason)
        {
            if (ctx.Tag is not DunePeer<TApp> peer)
            {
                return;
            }

            peer.OnTransportDisconnected();
            server.Peers.Unregister(peer);
            server.Sessions.LeaveSession(peer);
            if (peer.ConnectedEnqueued)
            {
                if (!server._dispatcher.TryEnqueue(NetworkWorkItem<TApp>.CreateDisconnected(peer, reason)))
                {
                    peer.FailPendingCorrelations();
                }
            }
            else
            {
                peer.FailPendingCorrelations();
            }
        }
    }
}
