using System.Diagnostics;
using DuneNetworking;
using DuneNetworkingInfrastructure.Correlation;
using DuneNetworkingInfrastructure.Dispatch;
using DuneNetworkingInfrastructure.Packets;
using DuneNetworkingInfrastructure.Peers;
using DuneNetworkingInfrastructure.Security;

namespace DuneNetworkingInfrastructure;

/// <summary>
/// Application TCP client built on <see cref="NetworkHost"/> and <see cref="IPacketDispatcher{TApp}"/>
/// with generation-isolated peers and hardened exponential-backoff reconnection.
/// </summary>
/// <typeparam name="TApp">Application state/context type.</typeparam>
public sealed class DuneClient<TApp> : IAsyncDisposable, IDisposable
{
    private readonly PacketRegistry<TApp> _registry;
    private readonly IPacketDispatcher<TApp> _dispatcher;
    private readonly DuneClientOptions<TApp> _options;
    private readonly NetworkHost _host;
    private readonly int _effectiveMaxPayloadLength;
    private readonly Lock _stateLock = new();
    private readonly Timer? _correlationSweepTimer;

    private DunePeer<TApp>? _activePeer;
    private ClientConnectionState _state = ClientConnectionState.Disconnected;
    private long _connectAttemptId;
    private ConnectAttempt? _inFlightConnectAttempt;
    private ReconnectRun? _reconnectRun;
    private Task? _claimedReconnectLoopTask;
    private TaskCompletionSource? _disconnectTcs;
    private Task? _disposeCoreTask;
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

        if (_options.Transport.MaxConnections < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "Transport.MaxConnections must be at least 1.");
        }

        if (_options.CorrelationSweepInterval < TimeSpan.Zero || _options.CorrelationSweepInterval.TotalMilliseconds > uint.MaxValue - 1)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "CorrelationSweepInterval must be non-negative and at most uint.MaxValue - 1 milliseconds.");
        }

        int headerSize = (int)_options.Transport.HeaderWidth;
        int defaultMax = _options.Transport.HeaderWidth == LengthPrefixWidth.OneByte ? byte.MaxValue : ushort.MaxValue;
        _effectiveMaxPayloadLength = _options.Transport.MaxPayloadLength ?? Math.Min(defaultMax, _options.Transport.ReceiveBufferBytes - headerSize);

        _host = new NetworkHost(_options.Transport, new TransportBridge(this));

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

    /// <summary>Gets a value indicating whether the client currently holds an active connection.</summary>
    public bool IsConnected => Peer?.IsConnected == true;

    /// <summary>Freezes the packet registry and establishes the initial connection to the remote endpoint.</summary>
    public async Task<ConnectResult> ConnectAsync(CancellationToken cancellationToken = default)
    {
        Task? priorConnectTask;
        Task? priorReconnectTask;

        using (_stateLock.EnterScope())
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_state is ClientConnectionState.Connecting or ClientConnectionState.Connected or ClientConnectionState.Reconnecting)
            {
                throw new InvalidOperationException($"Cannot call ConnectAsync while client is in state {_state}.");
            }

            priorConnectTask = _inFlightConnectAttempt?.DoneTcs.Task;
            priorReconnectTask = _claimedReconnectLoopTask;
        }

        if (priorConnectTask is not null)
        {
            await priorConnectTask.ConfigureAwait(false);
        }

        if (priorReconnectTask is not null)
        {
            await priorReconnectTask.ConfigureAwait(false);
        }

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
            CancellationTokenSource linkedCts = cancellationToken.CanBeCanceled
                ? CancellationTokenSource.CreateLinkedTokenSource(cancellationToken)
                : new CancellationTokenSource();
            attempt = new ConnectAttempt(++_connectAttemptId, linkedCts);
            _inFlightConnectAttempt = attempt;
            SetStateLocked(ClientConnectionState.Connecting);
        }

        ConnectResult result;
        bool notifyFailed = false;
        bool disposeCts;
        try
        {
            result = await _host.ConnectAsync(
                _options.RemoteEndPoint,
                _options.ConnectTimeout,
                cancellationToken: attempt.Cts.Token).ConfigureAwait(false);

            if (!result.IsSuccess)
            {
                using (_stateLock.EnterScope())
                {
                    if (!_disposed &&
                        !_deliberateDisconnect &&
                        ReferenceEquals(_inFlightConnectAttempt, attempt) &&
                        _state == ClientConnectionState.Connecting)
                    {
                        SetStateLocked(ClientConnectionState.FailedInitial);
                        notifyFailed = true;
                    }
                }
            }
        }
        finally
        {
            using (_stateLock.EnterScope())
            {
                if (ReferenceEquals(_inFlightConnectAttempt, attempt))
                {
                    _inFlightConnectAttempt = null;
                }

                attempt.Completed = true;
                disposeCts = attempt.ActiveCancelers == 0;
            }

            attempt.DoneTcs.TrySetResult();
            if (disposeCts)
            {
                attempt.Cts.Dispose();
            }
        }

        if (notifyFailed)
        {
            _options.OnStateChanged?.Invoke(ClientConnectionState.FailedInitial);
        }

        return result;
    }

    /// <summary>Sends a fire-and-forget packet through the active peer.</summary>
    public SendStatus Send<TPacket>(in TPacket packet)
        where TPacket : IPacketData<TPacket>
    {
        DunePeer<TApp>? peer = Peer;
        if (peer is null)
        {
            _options.OnPacketDropped?.Invoke(new PacketDropInfo(ConnectionHandle.Invalid, PacketDirection.Outbound, PacketDropReason.PeerClosed, TPacket.PacketId));
            return SendStatus.Closed;
        }

        return peer.Send(in packet);
    }

    /// <summary>Packs multiple outbound packets into a single framed (and single-cipher) message through the active peer.</summary>
    public SendStatus SendBatch<TState>(
        int maxBatchBytes,
        ref TState state,
        PacketBatchAction<TState> write)
    {
        DunePeer<TApp>? peer = Peer;
        if (peer is null)
        {
            _options.OnPacketDropped?.Invoke(new PacketDropInfo(ConnectionHandle.Invalid, PacketDirection.Outbound, PacketDropReason.PeerClosed, PacketBatchWriter.BatchPacketId));
            return SendStatus.Closed;
        }

        return peer.SendBatch(maxBatchBytes, ref state, write);
    }

    /// <summary>Packs multiple outbound packets into a single framed (and single-cipher) message through the active peer.</summary>
    public SendStatus SendBatch(int maxBatchBytes, PacketBatchAction write)
    {
        DunePeer<TApp>? peer = Peer;
        if (peer is null)
        {
            _options.OnPacketDropped?.Invoke(new PacketDropInfo(ConnectionHandle.Invalid, PacketDirection.Outbound, PacketDropReason.PeerClosed, PacketBatchWriter.BatchPacketId));
            return SendStatus.Closed;
        }

        return peer.SendBatch(maxBatchBytes, write);
    }

    /// <summary>Sends a correlated request through the active peer.</summary>
    public ValueTask<CorrelationResult<TResponse>> SendRequestAsync<TRequest, TResponse>(
        TRequest request,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
        where TRequest : ICorrelatedPacketData<TRequest>
        where TResponse : ICorrelatedPacketData<TResponse>
    {
        DunePeer<TApp>? peer = Peer;
        if (peer is null)
        {
            _options.OnPacketDropped?.Invoke(new PacketDropInfo(ConnectionHandle.Invalid, PacketDirection.Outbound, PacketDropReason.PeerClosed, TRequest.PacketId));
            return ValueTask.FromResult(CorrelationResult<TResponse>.Failed(CorrelationFailure.ConnectionLost, TimeSpan.Zero, SendStatus.Closed));
        }

        return peer.SendRequestAsync<TRequest, TResponse>(request, timeout, cancellationToken);
    }

    /// <summary>Sends a callback-based correlated request through the active peer.</summary>
    public bool SendRequest<TRequest, TResponse>(
        TRequest request,
        TimeSpan timeout,
        Action<CorrelationResult<TResponse>> callback)
        where TRequest : ICorrelatedPacketData<TRequest>
        where TResponse : ICorrelatedPacketData<TResponse>
    {
        ArgumentNullException.ThrowIfNull(callback);
        DunePeer<TApp>? peer = Peer;
        if (peer is null)
        {
            _options.OnPacketDropped?.Invoke(new PacketDropInfo(ConnectionHandle.Invalid, PacketDirection.Outbound, PacketDropReason.PeerClosed, TRequest.PacketId));
            callback(CorrelationResult<TResponse>.Failed(CorrelationFailure.ConnectionLost, TimeSpan.Zero, SendStatus.Closed));
            return false;
        }

        return peer.SendRequest(request, timeout, callback);
    }

    /// <summary>
    /// Deliberately disconnects the active connection, suppresses automatic reconnection,
    /// and waits for teardown to complete.
    /// </summary>
    public async Task DisconnectAsync()
    {
        ReconnectRun? reconnectRun;
        Task? claimedReconnectTask;
        ConnectAttempt? cancelConnectAttempt = null;
        Task? waitConnectTask = null;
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
            reconnectRun = _reconnectRun;
            _reconnectRun = null;
            if (reconnectRun is not null)
            {
                reconnectRun.ClaimedByTeardown = true;
                if (reconnectRun.LoopTask is not null)
                {
                    _claimedReconnectLoopTask = reconnectRun.LoopTask;
                }
            }

            claimedReconnectTask = reconnectRun?.LoopTask ?? _claimedReconnectLoopTask;

            if (_inFlightConnectAttempt is { } attempt)
            {
                waitConnectTask = attempt.DoneTcs.Task;
                if (!attempt.Completed)
                {
                    attempt.ActiveCancelers++;
                    cancelConnectAttempt = attempt;
                }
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

        if (cancelConnectAttempt is not null)
        {
            await CancelConnectAttemptAsync(cancelConnectAttempt).ConfigureAwait(false);
        }

        if (reconnectRun is not null)
        {
            await reconnectRun.Cts.CancelAsync().ConfigureAwait(false);
        }

        if (waitConnectTask is not null)
        {
            await waitConnectTask.ConfigureAwait(false);
        }

        if (claimedReconnectTask is not null)
        {
            try
            {
                await claimedReconnectTask.ConfigureAwait(false);
            }
            finally
            {
                using (_stateLock.EnterScope())
                {
                    if (ReferenceEquals(_claimedReconnectLoopTask, claimedReconnectTask))
                    {
                        _claimedReconnectLoopTask = null;
                    }
                }
            }
        }

        if (reconnectRun is not null)
        {
            reconnectRun.Cts.Dispose();
        }

        if (peerToClose is not null)
        {
            peerToClose.DisconnectAfterFlush(DisconnectReason.LocalDisconnect);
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
        Task? claimedReconnectTask;
        ConnectAttempt? cancelConnectAttempt = null;
        Task? waitConnectTask = null;
        bool stateChanged = false;

        using (_stateLock.EnterScope())
        {
            _disposed = true;
            _deliberateDisconnect = true;
            reconnectRun = _reconnectRun;
            _reconnectRun = null;
            if (reconnectRun is not null)
            {
                reconnectRun.ClaimedByTeardown = true;
            }

            claimedReconnectTask = _claimedReconnectLoopTask;

            if (_inFlightConnectAttempt is { } attempt)
            {
                waitConnectTask = attempt.DoneTcs.Task;
                if (!attempt.Completed)
                {
                    attempt.ActiveCancelers++;
                    cancelConnectAttempt = attempt;
                }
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

        if (cancelConnectAttempt is not null)
        {
            await CancelConnectAttemptAsync(cancelConnectAttempt).ConfigureAwait(false);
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

        if (waitConnectTask is not null)
        {
            await waitConnectTask.ConfigureAwait(false);
        }

        if (reconnectRun is not null)
        {
            if (reconnectRun.LoopTask is not null)
            {
                await reconnectRun.LoopTask.ConfigureAwait(false);
            }

            reconnectRun.Cts.Dispose();
        }

        if (claimedReconnectTask is not null)
        {
            await claimedReconnectTask.ConfigureAwait(false);
        }
    }

    private async Task CancelConnectAttemptAsync(ConnectAttempt attempt)
    {
        try
        {
            await attempt.Cts.CancelAsync().ConfigureAwait(false);
        }
        finally
        {
            bool disposeCts;
            using (_stateLock.EnterScope())
            {
                attempt.ActiveCancelers--;
                disposeCts = attempt.Completed && attempt.ActiveCancelers == 0;
            }

            if (disposeCts)
            {
                attempt.Cts.Dispose();
            }
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        DisposeAsync().AsTask().GetAwaiter().GetResult();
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

                ConnectResult res = await _host.ConnectAsync(
                    _options.RemoteEndPoint,
                    _options.ConnectTimeout,
                    cancellationToken: cancellationToken).ConfigureAwait(false);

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

    private sealed class ConnectAttempt(long id, CancellationTokenSource cts)
    {
        public readonly long Id = id;
        public readonly CancellationTokenSource Cts = cts;
        public readonly TaskCompletionSource DoneTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public bool Completed;
        public int ActiveCancelers;
    }

    private sealed class ReconnectRun(CancellationTokenSource cts)
    {
        public readonly CancellationTokenSource Cts = cts;
        public Task? LoopTask;
        public bool ClaimedByTeardown;
    }

    private sealed class TransportBridge(DuneClient<TApp> client) : ITransportCallbacks
    {
        public void OnConnected(ConnectionContext ctx)
        {
            IPacketCipher? cipher = client._options.CipherFactory?.Invoke(ctx.Handle, CipherEndpointRole.Client);
            var peer = new DunePeer<TApp>(
                client._host,
                ctx.Handle,
                ctx.RemoteEndPoint,
                client.App,
                client._effectiveMaxPayloadLength,
                client._options.MaxPendingRequestsPerPeer,
                client._options.MaxConsecutiveSendDrops,
                client._options.DisconnectOnInvalidInbound,
                cipher,
                client._options.OnConnected,
                client._options.OnDisconnected,
                client._options.OnPacketDropped);

            bool aborted = false;
            bool stateChanged = false;
            using (client._stateLock.EnterScope())
            {
                if (client._disposed || client._deliberateDisconnect)
                {
                    aborted = true;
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

            if (aborted)
            {
                peer.OnTransportDisconnected();
                peer.Disconnect(DisconnectReason.LocalDisconnect);
                return;
            }

            if (stateChanged)
            {
                client._options.OnStateChanged?.Invoke(ClientConnectionState.Connected);
            }

            peer.MarkConnectedEnqueued();
            if (!client._dispatcher.TryEnqueue(NetworkWorkItem<TApp>.CreateConnected(peer)))
            {
                peer.ClearConnectedEnqueued();
                peer.ReportDrop(PacketDirection.Inbound, PacketDropReason.DispatcherRejected, 0);
                peer.Disconnect(DisconnectReason.LocalDisconnect);
            }
        }

        public void OnFrame(ConnectionContext ctx, FrameLease lease)
        {
            InboundFrameProcessor.Process(
                ctx,
                lease,
                client._registry,
                client._dispatcher,
                client._options.DisconnectOnInvalidInbound);
        }

        public void OnDisconnected(ConnectionContext ctx, DisconnectReason reason)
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
                        reason != DisconnectReason.LocalDisconnect &&
                        reason != DisconnectReason.HostShutdown &&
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

            if (!peer.ConnectedEnqueued ||
                !client._dispatcher.TryEnqueue(NetworkWorkItem<TApp>.CreateDisconnected(peer, reason)))
            {
                peer.FailPendingCorrelations();
            }

            // Publish state changes BEFORE unblocking DisconnectAsync and launching any reconnect loop
            // so callers never observe Connected before Disconnected/Reconnecting.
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
