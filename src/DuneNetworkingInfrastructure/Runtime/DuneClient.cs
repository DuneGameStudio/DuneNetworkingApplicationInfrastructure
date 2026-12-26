using System.Diagnostics;
using System.Net;
using DuneNetworkingUDP;
using DuneNetworkingInfrastructure.Correlation;
using DuneNetworkingInfrastructure.Dispatch;
using DuneNetworkingInfrastructure.Packets;
using DuneNetworkingInfrastructure.Peers;
using DuneNetworkingInfrastructure.Security;

namespace DuneNetworkingInfrastructure;

/// <summary>
/// Application UDP client built on <see cref="UdpNetworkHost"/> and <see cref="IPacketDispatcher{TApp}"/>
/// with generation-isolated peers and hardened exponential-backoff reconnection.
/// </summary>
/// <typeparam name="TApp">Application state/context type.</typeparam>
public sealed class DuneClient<TApp> : IAsyncDisposable, IDisposable
{
    private readonly PacketRegistry<TApp> _registry;
    private readonly IPacketDispatcher<TApp> _dispatcher;
    private readonly DuneClientOptions<TApp> _options;
    private readonly UdpNetworkHost _host;
    private readonly int _effectiveMaxPayloadLength;
    private readonly Lock _stateLock = new();
    private readonly Timer? _correlationSweepTimer;

    private DunePeer<TApp>? _activePeer;
    private ClientConnectionState _state = ClientConnectionState.Disconnected;
    private ReconnectRun? _reconnectRun;
    private ReconnectRun? _claimedReconnectRun;
    private ConnectAttempt? _activeConnectAttempt;
    private TaskCompletionSource? _disconnectTcs;
    private Task? _disposeCoreTask;
    private long _connectAttemptId;
    private bool _deliberateDisconnect;
    private bool _disposed;
    private int _isSweeping;

    /// <summary>Initializes a new <see cref="DuneClient{TApp}"/>.</summary>
    public DuneClient(
        TApp app,
        PacketRegistry<TApp> registry,
        IPacketDispatcher<TApp> dispatcher,
        DuneClientOptions<TApp> options)
    {
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentNullException.ThrowIfNull(dispatcher);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(options.RemoteEndPoint);

        App = app;
        _registry = registry;
        _dispatcher = dispatcher;
        _options = options;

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

        _effectiveMaxPayloadLength = _options.Transport.MaxPayloadBytes;
        UdpNetworkHostOptions resolvedTransport = InboundFrameProcessor.BuildResolvedTransportOptions(
            _options.Transport,
            _options.OnPacketDropped);
        _host = new UdpNetworkHost(resolvedTransport, new TransportBridge(this));

        if (_options.CorrelationSweepInterval > TimeSpan.Zero)
        {
            _correlationSweepTimer = new Timer(
                static state => ((DuneClient<TApp>)state!).SweepCorrelator(),
                this,
                _options.CorrelationSweepInterval,
                _options.CorrelationSweepInterval);
        }
    }

    /// <summary>Gets the shared application context.</summary>
    public TApp App { get; }

    /// <summary>Gets the current connection lifecycle state.</summary>
    public ClientConnectionState State
    {
        get
        {
            using (_stateLock.EnterScope())
            {
                return _state;
            }
        }
    }

    /// <summary>Gets the active connected peer, or <see langword="null"/> when not connected.</summary>
    public DunePeer<TApp>? Peer => Volatile.Read(ref _activePeer);

    /// <summary>Gets a value indicating whether the client currently holds an active session.</summary>
    public bool IsConnected => Peer?.IsConnected == true;

    /// <summary>Freezes the packet registry and establishes the initial UDP handshake to the remote endpoint.</summary>
    public async Task<UdpConnectResult> ConnectAsync(CancellationToken cancellationToken = default)
    {
        long attemptId;
        ConnectAttempt attempt;

        using (_stateLock.EnterScope())
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_state is ClientConnectionState.Connecting or ClientConnectionState.Connected or ClientConnectionState.Reconnecting)
            {
                throw new InvalidOperationException($"Cannot call ConnectAsync while client is in state {_state}.");
            }

            _registry.Freeze();
            _deliberateDisconnect = false;
            attemptId = ++_connectAttemptId;
            attempt = new ConnectAttempt(
                cancellationToken.CanBeCanceled
                    ? CancellationTokenSource.CreateLinkedTokenSource(cancellationToken)
                    : new CancellationTokenSource());
            _activeConnectAttempt = attempt;
            SetStateLocked(ClientConnectionState.Connecting);
        }

        UdpConnectResult result;
        try
        {
            result = await DialAsync(attempt.Cts.Token).ConfigureAwait(false);
        }
        finally
        {
            using (_stateLock.EnterScope())
            {
                if (ReferenceEquals(_activeConnectAttempt, attempt))
                {
                    _activeConnectAttempt = null;
                }
            }

            attempt.Release();
        }

        if (result.IsSuccess)
        {
            bool stale;
            using (_stateLock.EnterScope())
            {
                stale = _disposed || _deliberateDisconnect || _connectAttemptId != attemptId;
            }

            if (stale)
            {
                _host.Disconnect(result.Handle, UdpDisconnectReason.LocalDisconnect);
                return result;
            }
        }
        else
        {
            bool notifyFailed = false;
            using (_stateLock.EnterScope())
            {
                if (!_disposed && _state == ClientConnectionState.Connecting && _connectAttemptId == attemptId)
                {
                    SetStateLocked(ClientConnectionState.FailedInitial);
                    notifyFailed = true;
                }
            }

            if (notifyFailed)
            {
                _options.OnStateChanged?.Invoke(ClientConnectionState.FailedInitial);
            }
        }

        return result;
    }

    /// <summary>Sends a fire-and-forget packet through the active peer.</summary>
    public UdpSendStatus Send<TPacket>(in TPacket packet, UdpDeliveryMode? deliveryMode = null)
        where TPacket : IPacketData<TPacket>
    {
        DunePeer<TApp>? peer = Peer;
        if (peer is null)
        {
            _options.OnPacketDropped?.Invoke(new PacketDropInfo(UdpConnectionHandle.Invalid, PacketDirection.Outbound, PacketDropReason.PeerClosed, TPacket.PacketId));
            return UdpSendStatus.Closed;
        }

        return peer.Send(in packet, deliveryMode);
    }

    /// <summary>Packs multiple outbound packets into a single datagram through the active peer.</summary>
    public UdpSendStatus SendBatch<TState>(
        int maxBatchBytes,
        ref TState state,
        PacketBatchAction<TState> write,
        UdpDeliveryMode? deliveryMode = null)
    {
        DunePeer<TApp>? peer = Peer;
        if (peer is null)
        {
            _options.OnPacketDropped?.Invoke(new PacketDropInfo(UdpConnectionHandle.Invalid, PacketDirection.Outbound, PacketDropReason.PeerClosed, PacketBatchWriter.BatchPacketId));
            return UdpSendStatus.Closed;
        }

        return peer.SendBatch(maxBatchBytes, ref state, write, deliveryMode);
    }

    /// <summary>Packs multiple outbound packets into a single datagram through the active peer.</summary>
    public UdpSendStatus SendBatch(int maxBatchBytes, PacketBatchAction write, UdpDeliveryMode? deliveryMode = null)
    {
        DunePeer<TApp>? peer = Peer;
        if (peer is null)
        {
            _options.OnPacketDropped?.Invoke(new PacketDropInfo(UdpConnectionHandle.Invalid, PacketDirection.Outbound, PacketDropReason.PeerClosed, PacketBatchWriter.BatchPacketId));
            return UdpSendStatus.Closed;
        }

        return peer.SendBatch(maxBatchBytes, write, deliveryMode);
    }

    /// <summary>Sends a correlated request through the active peer.</summary>
    public ValueTask<CorrelationResult<TResponse>> SendRequestAsync<TRequest, TResponse>(
        TRequest request,
        TimeSpan timeout,
        UdpDeliveryMode? deliveryMode = null,
        CancellationToken cancellationToken = default)
        where TRequest : ICorrelatedPacketData<TRequest>
        where TResponse : ICorrelatedPacketData<TResponse>
    {
        DunePeer<TApp>? peer = Peer;
        if (peer is null)
        {
            _options.OnPacketDropped?.Invoke(new PacketDropInfo(UdpConnectionHandle.Invalid, PacketDirection.Outbound, PacketDropReason.PeerClosed, TRequest.PacketId));
            return ValueTask.FromResult(CorrelationResult<TResponse>.Failed(CorrelationFailure.ConnectionLost, TimeSpan.Zero, UdpSendStatus.Closed));
        }

        return peer.SendRequestAsync<TRequest, TResponse>(request, timeout, deliveryMode, cancellationToken);
    }

    /// <summary>Sends a callback-based correlated request through the active peer.</summary>
    public bool SendRequest<TRequest, TResponse>(
        TRequest request,
        TimeSpan timeout,
        Action<CorrelationResult<TResponse>> callback,
        UdpDeliveryMode? deliveryMode = null)
        where TRequest : ICorrelatedPacketData<TRequest>
        where TResponse : ICorrelatedPacketData<TResponse>
    {
        ArgumentNullException.ThrowIfNull(callback);
        DunePeer<TApp>? peer = Peer;
        if (peer is null)
        {
            _options.OnPacketDropped?.Invoke(new PacketDropInfo(UdpConnectionHandle.Invalid, PacketDirection.Outbound, PacketDropReason.PeerClosed, TRequest.PacketId));
            callback(CorrelationResult<TResponse>.Failed(CorrelationFailure.ConnectionLost, TimeSpan.Zero, UdpSendStatus.Closed));
            return false;
        }

        return peer.SendRequest(request, timeout, callback, deliveryMode);
    }

    /// <summary>Deliberately disconnects the active session, suppresses automatic reconnection, and awaits teardown.</summary>
    public async Task DisconnectAsync()
    {
        ReconnectRun? reconnectRun;
        Task? alreadyClaimedTask = null;
        ConnectAttempt? connectAttempt = null;
        DunePeer<TApp>? peerToClose;
        Task? waitForClose = null;
        bool stateChanged = false;

        using (_stateLock.EnterScope())
        {
            if (_disposed)
            {
                return;
            }

            _deliberateDisconnect = true;
            _connectAttemptId++;

            connectAttempt = _activeConnectAttempt;
            _activeConnectAttempt = null;
            connectAttempt?.AddRef();

            reconnectRun = _reconnectRun;
            _reconnectRun = null;
            if (reconnectRun is not null)
            {
                reconnectRun.ClaimedByTeardown = true;
                _claimedReconnectRun = reconnectRun;
            }
            else
            {
                alreadyClaimedTask = _claimedReconnectRun?.LoopTask;
            }

            peerToClose = _activePeer;

            if (peerToClose is not null)
            {
                _disconnectTcs ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                waitForClose = _disconnectTcs.Task;
            }
            else if (_state != ClientConnectionState.Disconnected)
            {
                SetStateLocked(ClientConnectionState.Disconnected);
                stateChanged = true;
            }
        }

        if (connectAttempt is not null)
        {
            try
            {
                connectAttempt.Cts.Cancel();
            }
            finally
            {
                connectAttempt.Release();
            }
        }

        if (reconnectRun is not null)
        {
            try
            {
                await reconnectRun.Cts.CancelAsync().ConfigureAwait(false);
                if (reconnectRun.LoopTask is not null)
                {
                    await reconnectRun.LoopTask.ConfigureAwait(false);
                }
            }
            finally
            {
                using (_stateLock.EnterScope())
                {
                    if (ReferenceEquals(_claimedReconnectRun, reconnectRun))
                    {
                        _claimedReconnectRun = null;
                    }
                }

                reconnectRun.Cts.Dispose();
            }
        }
        else if (alreadyClaimedTask is not null)
        {
            await alreadyClaimedTask.ConfigureAwait(false);
        }

        if (peerToClose is not null)
        {
            peerToClose.Disconnect(UdpDisconnectReason.LocalDisconnect);
            if (waitForClose is not null)
            {
                await waitForClose.ConfigureAwait(false);
            }
        }

        if (stateChanged)
        {
            _options.OnStateChanged?.Invoke(ClientConnectionState.Disconnected);
        }
    }

    /// <inheritdoc />
    public ValueTask DisposeAsync()
    {
        Task core;
        using (_stateLock.EnterScope())
        {
            _disposeCoreTask ??= DisposeCoreAsync();
            core = _disposeCoreTask;
        }

        return new ValueTask(core);
    }

    private async Task DisposeCoreAsync()
    {
        ReconnectRun? reconnectRun;
        Task? alreadyClaimedTask = null;
        ConnectAttempt? connectAttempt = null;
        bool stateChanged = false;

        using (_stateLock.EnterScope())
        {
            _disposed = true;
            _deliberateDisconnect = true;
            _connectAttemptId++;

            connectAttempt = _activeConnectAttempt;
            _activeConnectAttempt = null;
            connectAttempt?.AddRef();

            reconnectRun = _reconnectRun;
            _reconnectRun = null;
            if (reconnectRun is not null)
            {
                reconnectRun.ClaimedByTeardown = true;
                _claimedReconnectRun = reconnectRun;
            }
            else
            {
                alreadyClaimedTask = _claimedReconnectRun?.LoopTask;
            }

            if (_state != ClientConnectionState.Disposed)
            {
                SetStateLocked(ClientConnectionState.Disposed);
                stateChanged = true;
            }
        }

        if (stateChanged)
        {
            _options.OnStateChanged?.Invoke(ClientConnectionState.Disposed);
        }

        if (connectAttempt is not null)
        {
            try
            {
                connectAttempt.Cts.Cancel();
            }
            finally
            {
                connectAttempt.Release();
            }
        }

        if (reconnectRun is not null)
        {
            await reconnectRun.Cts.CancelAsync().ConfigureAwait(false);
        }

        if (_correlationSweepTimer is not null)
        {
            await _correlationSweepTimer.DisposeAsync().ConfigureAwait(false);
        }

        await _host.ShutdownAsync().ConfigureAwait(false);

        if (reconnectRun is not null)
        {
            try
            {
                if (reconnectRun.LoopTask is not null)
                {
                    await reconnectRun.LoopTask.ConfigureAwait(false);
                }
            }
            finally
            {
                using (_stateLock.EnterScope())
                {
                    if (ReferenceEquals(_claimedReconnectRun, reconnectRun))
                    {
                        _claimedReconnectRun = null;
                    }
                }

                reconnectRun.Cts.Dispose();
            }
        }
        else if (alreadyClaimedTask is not null)
        {
            await alreadyClaimedTask.ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        DisposeAsync().AsTask().GetAwaiter().GetResult();
    }

    private ValueTask<UdpConnectResult> DialAsync(CancellationToken cancellationToken)
    {
        return _options.RemoteEndPoint switch
        {
            IPEndPoint ipEp => _host.ConnectAsync(ipEp, _options.ConnectTimeout, cancellationToken),
            DnsEndPoint dnsEp => _host.ConnectAsync(dnsEp.Host, dnsEp.Port, _options.ConnectTimeout, cancellationToken),
            _ => throw new NotSupportedException($"Unsupported EndPoint type: {_options.RemoteEndPoint.GetType().Name}."),
        };
    }

    private void SetStateLocked(ClientConnectionState next)
    {
        _state = next;
    }

    private void SweepCorrelator()
    {
        if (Interlocked.CompareExchange(ref _isSweeping, 1, 0) != 0)
        {
            return;
        }

        try
        {
            DunePeer<TApp>? peer = Volatile.Read(ref _activePeer);
            if (peer is not null && peer.HasCorrelator)
            {
                peer.SweepCorrelator(Stopwatch.GetTimestamp());
            }
        }
        finally
        {
            Volatile.Write(ref _isSweeping, 0);
        }
    }

    private async Task RunReconnectLoopAsync(ReconnectRun run)
    {
        CancellationToken cancellationToken = run.Cts.Token;
        ReconnectPolicy policy = _options.Reconnect;
        int attempt = 0;

        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                if (policy.MaxAttempts > 0 && attempt >= policy.MaxAttempts)
                {
                    bool exhausted = false;
                    using (_stateLock.EnterScope())
                    {
                        if (!_disposed && !_deliberateDisconnect && _state == ClientConnectionState.Reconnecting)
                        {
                            SetStateLocked(ClientConnectionState.FailedRetriesExhausted);
                            exhausted = true;
                        }
                    }

                    if (exhausted)
                    {
                        _options.OnStateChanged?.Invoke(ClientConnectionState.FailedRetriesExhausted);
                    }

                    return;
                }

                TimeSpan delay = policy.ComputeDelay(attempt);
                attempt++;

                if (delay > TimeSpan.Zero)
                {
                    bool cancelled = await DelayOrCancelAsync(delay, cancellationToken).ConfigureAwait(false);
                    if (cancelled)
                    {
                        return;
                    }
                }

                if (cancellationToken.IsCancellationRequested)
                {
                    return;
                }

                UdpConnectResult res = await DialAsync(cancellationToken).ConfigureAwait(false);
                if (res.IsSuccess)
                {
                    return;
                }
            }
        }
        finally
        {
            bool disposeHere;
            using (_stateLock.EnterScope())
            {
                if (ReferenceEquals(_reconnectRun, run))
                {
                    _reconnectRun = null;
                }

                disposeHere = !run.ClaimedByTeardown;
            }

            if (disposeHere)
            {
                run.Cts.Dispose();
            }
        }
    }

    private static async Task<bool> DelayOrCancelAsync(TimeSpan delay, CancellationToken cancellationToken)
    {
        // Isolated boundary: Task.Delay has no non-throwing cancel overload.
        try
        {
            await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
            return false;
        }
        catch (OperationCanceledException)
        {
            return true;
        }
    }

    private sealed class ConnectAttempt(CancellationTokenSource cts)
    {
        public readonly CancellationTokenSource Cts = cts;
        private int _refCount = 1;

        public void AddRef() => Interlocked.Increment(ref _refCount);

        public void Release()
        {
            if (Interlocked.Decrement(ref _refCount) == 0)
            {
                Cts.Dispose();
            }
        }
    }

    private sealed class ReconnectRun(CancellationTokenSource cts)
    {
        public readonly CancellationTokenSource Cts = cts;
        public Task? LoopTask;
        public bool ClaimedByTeardown;
    }

    private sealed class TransportBridge(DuneClient<TApp> client) : IUdpTransportCallbacks
    {
        public void OnConnected(UdpConnectionContext ctx)
        {
            IPacketCipher? cipher = client._options.CipherFactory?.Invoke(ctx.Handle, CipherEndpointRole.Client);
            int negotiated = client._host.GetNegotiatedMaxPayload(ctx.Handle);
            int maxPayload = negotiated > 0 ? Math.Min(negotiated, client._effectiveMaxPayloadLength) : client._effectiveMaxPayloadLength;

            var peer = new DunePeer<TApp>(
                client._host,
                ctx.Handle,
                ctx.RemoteEndPoint,
                client.App,
                maxPayload,
                client._options.MaxPendingRequestsPerPeer,
                client._options.MaxConsecutiveSendDrops,
                client._options.DisconnectOnInvalidInbound,
                client._options.DefaultDeliveryMode,
                cipher,
                client._options.OnConnected,
                client._options.OnDisconnected,
                client._options.OnPacketDropped);

            bool rejected = false;
            bool stateChanged = false;
            using (client._stateLock.EnterScope())
            {
                if (client._disposed ||
                    client._deliberateDisconnect ||
                    client._activePeer is not null ||
                    client._state is not (ClientConnectionState.Connecting or ClientConnectionState.Reconnecting))
                {
                    rejected = true;
                }
                else
                {
                    ctx.Tag = peer;
                    Volatile.Write(ref client._activePeer, peer);
                    if (client._state != ClientConnectionState.Connected)
                    {
                        client.SetStateLocked(ClientConnectionState.Connected);
                        stateChanged = true;
                    }
                }
            }

            if (rejected)
            {
                peer.OnTransportDisconnected();
                peer.Disconnect(UdpDisconnectReason.LocalDisconnect);
                return;
            }

            if (stateChanged)
            {
                client._options.OnStateChanged?.Invoke(ClientConnectionState.Connected);
            }

            if (client._dispatcher.TryEnqueue(NetworkWorkItem<TApp>.CreateConnected(peer)))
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
                client._options.DisconnectOnDecryptFailed,
                out authenticatedLength);

        public void OnFrame(UdpConnectionContext ctx, UdpFrameLease lease, UdpDeliveryMode mode)
        {
            InboundFrameProcessor.ProcessDecrypted(
                ctx,
                lease,
                client._registry,
                client._dispatcher,
                client._options.DisconnectOnInvalidInbound);
        }

        public void OnDisconnected(UdpConnectionContext ctx, UdpDisconnectReason reason)
        {
            if (ctx.Tag is not DunePeer<TApp> peer)
            {
                return;
            }

            peer.OnTransportDisconnected();

            ClientConnectionState? nextStateToNotify = null;
            TaskCompletionSource? disconnectTcs = null;
            ReconnectRun? pendingReconnectRun = null;

            using (client._stateLock.EnterScope())
            {
                if (ReferenceEquals(client._activePeer, peer))
                {
                    Volatile.Write(ref client._activePeer, null);
                }

                disconnectTcs = client._disconnectTcs;
                client._disconnectTcs = null;

                if (!client._disposed)
                {
                    bool shouldReconnect =
                        !client._deliberateDisconnect &&
                        reason != UdpDisconnectReason.LocalDisconnect &&
                        reason != UdpDisconnectReason.HostShutdown &&
                        client._options.Reconnect.Enabled;

                    if (shouldReconnect)
                    {
                        client.SetStateLocked(ClientConnectionState.Reconnecting);
                        nextStateToNotify = ClientConnectionState.Reconnecting;

                        pendingReconnectRun = new ReconnectRun(new CancellationTokenSource());
                        client._reconnectRun = pendingReconnectRun;
                    }
                    else if (client._state != ClientConnectionState.Disconnected)
                    {
                        client.SetStateLocked(ClientConnectionState.Disconnected);
                        nextStateToNotify = ClientConnectionState.Disconnected;
                    }
                }
            }

            if (peer.ConnectedEnqueued)
            {
                if (!client._dispatcher.TryEnqueue(NetworkWorkItem<TApp>.CreateDisconnected(peer, reason)))
                {
                    peer.FailPendingCorrelations();
                }
            }
            else
            {
                peer.FailPendingCorrelations();
            }

            // Publish state transitions (including Disconnected/Reconnecting) BEFORE completing disconnectTcs
            // or launching the reconnect task so callers awaiting DisconnectAsync observe final state immediately.
            if (nextStateToNotify.HasValue)
            {
                client._options.OnStateChanged?.Invoke(nextStateToNotify.Value);
            }

            disconnectTcs?.TrySetResult();

            if (pendingReconnectRun is not null)
            {
                bool shouldStart = false;
                bool shouldDisposeAborted = false;
                using (client._stateLock.EnterScope())
                {
                    if (!client._disposed &&
                        !client._deliberateDisconnect &&
                        ReferenceEquals(client._reconnectRun, pendingReconnectRun))
                    {
                        pendingReconnectRun.LoopTask = Task.Run(
                            () => client.RunReconnectLoopAsync(pendingReconnectRun),
                            CancellationToken.None);
                        shouldStart = true;
                    }
                    else if (!pendingReconnectRun.ClaimedByTeardown)
                    {
                        shouldDisposeAborted = true;
                    }
                }

                if (!shouldStart && shouldDisposeAborted)
                {
                    pendingReconnectRun.Cts.Dispose();
                }
            }
        }
    }
}
