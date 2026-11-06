using System;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DunePresentation.Packet;
using DunePresentation.Peer;
using DunePresentation.Peer.Interfaces;
using DuneApplication.RequestResponse;
using DuneApplication.RequestResponse.Interfaces;
using DunePresentation.Encryption.Interface;
using DuneTransport.Transport;


namespace DuneClient
{
    public class DuneClient : IConnectionManager, IDisposable, IAsyncDisposable
    {
        private readonly PeerClient _peerClient;
        private DuneManagedPeer? _currentPeerClientPeer;
        private DuneClientPipeline? _pipeline;
        // The pipeline currently serving the live generation (the one Start was called
        // with in OnPeerConnected); null when no generation is live. Kept separate from
        // _pipeline so a mid-generation reassignment can retire the serving pipeline at
        // generation end instead of disposing it while it is still running.
        private DuneClientPipeline? _servingPipeline;
        private RequestCorrelator? _currentCorrelator;
        private readonly object _lock = new object();
        private ConnectionState _state;
        private int _disposed;
        private int _reconnectAttempts;
        private string? _lastAddress;
        private int _lastPort;
        private CancellationTokenSource? _reconnectCts;
        private bool _userDisconnect;

        public ConnectionState State
        {
            get
            {
                lock (_lock) return _state;
            }
            private set
            {
                Action<ConnectionState>? handler = null;
                ConnectionState newState = default;
                lock (_lock)
                {
                    if (_state != value)
                    {
                        _state = value;
                        newState = value;
                        handler = StateChanged;
                    }
                }
                handler?.Invoke(newState);
            }
        }

        public IManagedPeer? CurrentPeer
        {
            get
            {
                lock (_lock)
                    return _currentPeerClientPeer;
            }
        }

        // The terminal state transition used by Dispose/DisposeAsync: a disposed client
        // must not report a live state (Connecting/Connected/Reconnecting). An
        // already-terminal state (Disconnected, FailedInitial, FailedMaxRetries)
        // carries the reason the connection died — preserve it rather than demoting it
        // to a generic Disconnected.
        private void SetDisconnectedForTeardown()
        {
            Action<ConnectionState>? handler = null;
            bool changed;
            lock (_lock)
            {
                changed = _state != ConnectionState.Disconnected
                    && _state != ConnectionState.FailedInitial
                    && _state != ConnectionState.FailedMaxRetries;
                if (changed)
                {
                    _state = ConnectionState.Disconnected;
                    handler = StateChanged;
                }
            }
            if (changed)
                handler?.Invoke(ConnectionState.Disconnected);
        }

        public RequestCorrelator? Correlator
            => Volatile.Read(ref _currentCorrelator);

        public DuneClientPipeline? Pipeline
        {
            get => _pipeline;
            set
            {
                lock (_lock)
                {
                    var outgoing = _pipeline;
                    if (ReferenceEquals(outgoing, value))
                        return;

                    _pipeline = value;
                    if (outgoing == null)
                        return;

                    // If the outgoing pipeline serves the live generation, its disposal
                    // is deferred to generation end (OnPeerDisconnected): disposing it
                    // here would kill the running connection's receive pump, and the new
                    // pipeline takes over from the next generation.
                    if (ReferenceEquals(outgoing, _servingPipeline))
                        return;

                    outgoing.Dispose();
                }
            }
        }

        private readonly Func<ICorrelationStrategy>? _correlationStrategyFactory;

        public ReconnectPolicy ReconnectPolicy { get; set; }

        public event Action<ConnectionState>? StateChanged;
        public event Action<IManagedPeer>? PeerConnected;
        public event Action<DisconnectReason>? PeerDisconnected;
        public event Action<SocketError>? ConnectFailed;

        public DuneClient()
            : this(new PacketRegistry(), null)
        {
        }

        public DuneClient(PacketRegistry packetRegistry)
            : this(packetRegistry, null)
        {
        }

        public DuneClient(PacketRegistry packetRegistry, Func<IPacketEncryptor>? encryptorFactory)
            : this(packetRegistry, encryptorFactory, null)
        {
        }

        public DuneClient(PacketRegistry packetRegistry, Func<IPacketEncryptor>? encryptorFactory, Func<ICorrelationStrategy>? correlationStrategyFactory)
        {
            _correlationStrategyFactory = correlationStrategyFactory;
            _peerClient = new PeerClient(packetRegistry ?? throw new ArgumentNullException(nameof(packetRegistry)), encryptorFactory);
            ReconnectPolicy = new ReconnectPolicy();
            _state = ConnectionState.Disconnected;

            _peerClient.OnPeerConnected += OnPeerConnected;
            _peerClient.OnConnectFailed += OnConnectFailed;
        }

        private void OnPeerConnected(IPeer peer)
        {
            // The whole connect runs under _lock. The disconnect handler takes the same lock,
            // so a fast FIN (e.g. the server closed the connection right after accept) cannot
            // run its teardown concurrently with this method: the two paths serialize, events
            // always arrive in Connected -> Disconnected order, and no zombie pipeline or
            // orphaned correlator can survive. Lock reentrancy keeps the same-thread cases
            // safe (a synchronous disconnect completing inside another caller's lock, or a
            // PeerConnected subscriber calling Connect/Disconnect on this thread).
            lock (_lock)
            {
                if (_disposed != 0)
                {
                    peer.Dispose();
                    return;
                }

                _reconnectCts?.Cancel();
                _reconnectCts = null;
                _userDisconnect = false;

                var managed = new DuneManagedPeer(peer);
                _currentPeerClientPeer = managed;
                _reconnectAttempts = 0;

                // The transport's receive-failed report is what tells us the peer is gone:
                // only a graceful close or a fatal socket fault tears the peer down — the
                // other reasons are the pipeline's to handle (read restart).
                var transport = peer.Connection.Transport;
                transport.OnPacketReceiveFailed += (t, reason) =>
                {
                    if (reason != TransportError.SocketDisconnected && reason != TransportError.SocketError)
                        return;
                    OnPeerDisconnected(managed);
                };

                var strategy = _correlationStrategyFactory?.Invoke();
                var correlator = new DuneApplication.RequestResponse.RequestCorrelator(managed.Peer, strategy);
                correlator.ExternalSendCallback = packet =>
                {
                    var (segment, _) = managed.Peer.SerializeAndEncrypt(packet);
                    if (segment == null)
                        return CorrelationFailureReason.SerializationError;
                    if (managed.EnqueueSend(packet, segment.Value, packet.PacketSize))
                        return null;
                    return CorrelationFailureReason.SendDropped;
                };
                Volatile.Write(ref _currentCorrelator, correlator);

                var pipeline = _pipeline;
                if (pipeline != null)
                {
                    // Claim the serving pointer BEFORE Start: a first read that completes
                    // synchronously (fast FIN) runs the disconnect handler reentrantly
                    // inside Start, and that handler settles the generation through
                    // _servingPipeline — it must already point at this pipeline.
                    _servingPipeline = pipeline;
                    try
                    {
                        pipeline.Start(managed);
                        pipeline.TimeoutSweep = () =>
                        {
                            if (ReferenceEquals(Volatile.Read(ref _currentCorrelator), correlator))
                                correlator.ProcessTimeouts(DateTimeOffset.UtcNow);
                        };
                    }
                    catch
                    {
                    }
                }

                // A first read that completes synchronously (fast FIN, e.g. a server that
                // closes on accept) runs the disconnect handler reentrantly inside Start:
                // the teardown already disposed the peer and the correlator and set the
                // state. Re-check before announcing a connection that is already dead.
                if (!ReferenceEquals(_currentPeerClientPeer, managed))
                    return;

                State = ConnectionState.Connected;
                PeerConnected?.Invoke(managed);
            }
        }

        private void OnPeerDisconnected(DuneManagedPeer managed)
        {
            RequestCorrelator? correlator = null;
            bool wasCurrent;
            bool reconnect = false;
            string? address = null;
            int port = 0;

            lock (_lock)
            {
                if (Volatile.Read(ref _disposed) == 1) return;

                // A user-initiated disconnect owns its own teardown (Disconnect() disposes
                // the peer and fires the event with the caller's reason); a late transport
                // report for that peer must not run this path.
                if (_userDisconnect) return;

                wasCurrent = ReferenceEquals(_currentPeerClientPeer, managed);
                if (wasCurrent)
                {
                    _currentPeerClientPeer = null;

                    // Generation end: settle the pipeline that served this generation.
                    // A pipeline is a reusable engine started per generation, so if it
                    // is still the assigned pipeline it is only stopped — it survives
                    // to the next generation. If a mid-generation reassignment happened,
                    // the serving pipeline is retired: dispose it now, and _pipeline
                    // takes over from the next generation.
                    var serving = _servingPipeline;
                    _servingPipeline = null;
                    if (serving != null)
                    {
                        if (ReferenceEquals(serving, _pipeline))
                            serving.Stop();
                        else
                            serving.Dispose();
                    }

                    correlator = Volatile.Read(ref _currentCorrelator);
                    Volatile.Write(ref _currentCorrelator, null);
                    State = ConnectionState.Disconnected;
                }

                managed.Dispose();

                reconnect = wasCurrent && ReconnectPolicy.Enabled
                    && _lastAddress != null && _reconnectCts == null;
                if (reconnect)
                {
                    State = ConnectionState.Reconnecting;
                    address = _lastAddress;
                    port = _lastPort;
                }
            }

            correlator?.OnConnectionLost();
            correlator?.Dispose();

            // The transport report only means the peer side went away, so the reason is
            // always RemoteDisconnect (local reasons are named by the caller in Disconnect()).
            if (wasCurrent)
                PeerDisconnected?.Invoke(DisconnectReason.RemoteDisconnect);

            if (reconnect && address != null)
                Connect(address, port);
        }

        private void OnConnectFailed(SocketError error)
        {
            if (Volatile.Read(ref _disposed) == 1)
                return;

            string? address;
            int port;
            int attempts;
            lock (_lock)
            {
                _reconnectAttempts++;
                attempts = _reconnectAttempts;
                address = _lastAddress;
                port = _lastPort;

                _reconnectCts?.Cancel();
                _reconnectCts?.Dispose();
                _reconnectCts = null;
            }

            // Faithful relay of the connector's report — the same shape the layer
            // below exposes (IPeerClient.OnConnectFailed(SocketError)).
            ConnectFailed?.Invoke(error);

            if (address == null)
            {
                State = ConnectionState.FailedInitial;
                return;
            }

            if (ReconnectPolicy.Enabled && attempts < ReconnectPolicy.MaxAttempts)
            {
                State = ConnectionState.Reconnecting;

                var delay = CalculateReconnectDelay(attempts);
                _reconnectCts = new System.Threading.CancellationTokenSource();
                System.Threading.Tasks.Task.Delay(delay, _reconnectCts.Token).ContinueWith(_ =>
                {
                    lock (_lock)
                    {
                        if (_disposed != 0)
                            return;
                        if (_state == ConnectionState.Reconnecting)
                            Connect(_lastAddress!, _lastPort, isRetry: true);
                    }
                }, CancellationToken.None,
                   TaskContinuationOptions.ExecuteSynchronously,
                   TaskScheduler.Default);
            }
            else
            {
                State = ConnectionState.FailedMaxRetries;
            }
        }

        private TimeSpan CalculateReconnectDelay(int attempts)
        {
            var delay = ReconnectPolicy.InitialDelay.TotalMilliseconds * Math.Pow(ReconnectPolicy.BackoffMultiplier, attempts - 1);
            delay = Math.Min(delay, ReconnectPolicy.MaxDelay.TotalMilliseconds);
            return TimeSpan.FromMilliseconds(delay);
        }

        public bool Connect(string address, int port)
        {
            return Connect(address, port, isRetry: false);
        }

        private bool Connect(string address, int port, bool isRetry)
        {
            bool started;

            lock (_lock)
            {
                if (_disposed != 0) return false;

                _reconnectCts?.Cancel();
                _reconnectCts?.Dispose();
                _reconnectCts = null;

                // The latest request wins as the reconnect target even when this
                // request is declined (already connected): if the current connection
                // later drops, reconnect goes to the endpoint last requested.
                _lastAddress = address;
                _lastPort = port;

                if (!isRetry)
                    _reconnectAttempts = 0;

                // Decline is the connector's own verdict: ConnectAsync returns false
                // when already connected or an attempt is in flight — the same signal
                // the layer below exposes, so no pre-check is needed here.
                started = _peerClient.ConnectAsync(address, port);
            }

            if (started)
                State = ConnectionState.Connecting;

            return started;
        }

        public void Disconnect(DisconnectReason reason = DisconnectReason.None)
        {
            DuneManagedPeer? peer;
            lock (_lock)
            {
                _userDisconnect = true;
                _reconnectCts?.Cancel();
                _reconnectCts?.Dispose();
                _reconnectCts = null;

                peer = _currentPeerClientPeer;
                if (peer != null)
                {
                    // A local (user-initiated) disconnect owns its own teardown: the
                    // transport's report for this peer is ignored by OnPeerDisconnected
                    // (it checks _userDisconnect), so nothing else disposes the peer —
                    // do it here.
                    //
                    // This is a synchronous force close: peer.Dispose() closes the
                    // socket. Per the BCL, Close cancels any pending IO on the socket,
                    // and when that cancellation actually happens the close changes
                    // from a graceful FIN to an abortive RST — with nothing in flight
                    // it is a clean FIN (dotnet/runtime#43385). The DisconnectAsync
                    // call that used to precede it only started a FIN handshake that
                    // this very Dispose unregisters and voids — a graceful path that
                    // could never be observed to complete. If an async graceful
                    // teardown becomes a first-class grade (R1), it gets its own path.
                    peer.Dispose();
                    _currentPeerClientPeer = null;
                }
                _reconnectAttempts = 0;
            }

            // This path owns the local teardown: fail the pending requests, dispose the
            // correlator, and fire the one PeerDisconnected with the caller's reason.
            var correlator = Interlocked.Exchange(ref _currentCorrelator, null);
            if (correlator != null)
            {
                correlator.OnConnectionLost();
                correlator.Dispose();
            }
            State = ConnectionState.Disconnected;

            if (peer != null)
                PeerDisconnected?.Invoke(reason);
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;

            _reconnectCts?.Cancel();
            _reconnectCts?.Dispose();
            _reconnectCts = null;

            // Both the assigned pipeline and the one still serving a live generation
            // are owned by the client: stop and dispose each (they may be the same
            // object, and Dispose is idempotent).
            var serving = _servingPipeline;
            var assigned = _pipeline;
            _servingPipeline = null;
            _pipeline = null;
            if (serving != null)
            {
                serving.Stop();
                serving.Dispose();
            }
            if (assigned != null && !ReferenceEquals(assigned, serving))
                assigned.Dispose();

            _peerClient.OnPeerConnected -= OnPeerConnected;
            _peerClient.OnConnectFailed -= OnConnectFailed;
            _peerClient.Dispose();

            lock (_lock)
            {
                if (_currentPeerClientPeer != null)
                {
                    _currentPeerClientPeer.Dispose();
                    _currentPeerClientPeer = null;
                }
            }
            SetDisconnectedForTeardown();
            // Canonical connection-terminating teardown (same order the server's
            // DuneCorrelatorManager.CleanupAll uses): fail in-flight requests with
            // the true reason (ConnectionLost, not Cancelled) before disposing.
            // The guard covers the race where a concurrent OnPeerDisconnected has
            // already settled and disposed this correlator.
            var correlator = Interlocked.Exchange(ref _currentCorrelator, null);
            if (correlator != null)
            {
                try { correlator.OnConnectionLost(); } catch { }
                correlator.Dispose();
            }
        }

        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;

            try { _reconnectCts?.Cancel(); } catch { }
            try { _reconnectCts?.Dispose(); } catch { }
            _reconnectCts = null;

            var serving = _servingPipeline;
            var assigned = _pipeline;
            _servingPipeline = null;
            _pipeline = null;

            try
            {
                if (serving != null)
                    await serving.StopAsync().ConfigureAwait(false);
                if (assigned != null && !ReferenceEquals(assigned, serving))
                    await assigned.StopAsync().ConfigureAwait(false);
            }
            catch { }
            finally
            {
                if (serving != null)
                {
                    try { serving.Dispose(); } catch { }
                }
                if (assigned != null && !ReferenceEquals(assigned, serving))
                {
                    try { assigned.Dispose(); } catch { }
                }

                try { _peerClient.OnPeerConnected -= OnPeerConnected; } catch { }
                try { _peerClient.OnConnectFailed -= OnConnectFailed; } catch { }
                try { _peerClient.Dispose(); } catch { }

                lock (_lock)
                {
                    try { _currentPeerClientPeer?.Dispose(); } catch { }
                    _currentPeerClientPeer = null;
                }
                SetDisconnectedForTeardown();
                // Same canonical order as Dispose: OnConnectionLost first (true
                // reason), then Dispose; guarded for the double-settlement race.
                var correlator = Interlocked.Exchange(ref _currentCorrelator, null);
                if (correlator != null)
                {
                    try { correlator.OnConnectionLost(); } catch { }
                    try { correlator.Dispose(); } catch { }
                }
            }
        }
    }
}