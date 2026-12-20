using System;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DunePresentation.Packet;
using DunePresentation.Peer;
using DunePresentation.Peer.Interfaces;
using DunePresentation.Encryption.Interface;
using DuneTransport.Transport;

namespace DuneClient
{
    /// <summary>
    /// One outbound connection and the machinery that keeps it: the connector, the receive pipeline,
    /// the reconnect cycle, and the state that tells the application where it all stands.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>What it owns.</b> The <c>PeerClient</c> underneath (and so the listener-side socket and its
    /// connector), the <see cref="DuneClientPipeline"/> that decodes what arrives — possibly two, the
    /// assigned one and the one still serving a live generation — the live
    /// <see cref="IConnectionManager.CurrentPeer"/>, and the retry timer with its cancellation source.
    /// A peer this client hands out stays its property: the client disposes it, on a disconnect, on a
    /// reconnect, or on teardown.
    /// </para>
    /// <para>
    /// <b>One decision per instant.</b> Every field that more than one thread touches lives behind one
    /// lock, and the rule that lock exists to keep is that the state and the machinery that acts on it
    /// are published together: a handler that sees <see cref="ConnectionState.Reconnecting"/> can
    /// cancel a retry cycle that already exists, and a cycle that was cancelled cannot start again
    /// behind its back. Reports follow the same rule — the state settles before
    /// <see cref="IConnectionManager.ConnectFailed"/> or <see cref="IConnectionManager.PeerDisconnected"/>
    /// fires, so a handler reads a finished picture.
    /// </para>
    /// <para>
    /// <b>What a generation is.</b> A connect attempt, its peer, its receive channel and its
    /// decryption state are one immutable snapshot inside the pipeline, and every late callback from an
    /// older socket carries its own generation rather than reading a field that has moved on. That is
    /// what makes a reconnect racing a delivery safe, and it is why a stale callback can still report
    /// its buffer honestly instead of dropping it or releasing someone else's.
    /// </para>
    /// <para>
    /// <b>What teardown means.</b> Both <see cref="Dispose"/> and <see cref="DisposeAsync"/> are
    /// one-way: they claim everything owned (inside the lock, release outside it), stop and dispose it,
    /// and refuse anything afterwards — a pipeline assigned after disposal is retired on the spot
    /// rather than stored. They report a step that threw instead of swallowing it, and they never fire
    /// <see cref="IConnectionManager.PeerDisconnected"/>: a client that is gone has no peer to hand
    /// back. The async form waits for the processing loop, so on return nothing of this client is
    /// still running and its buffers are back in the pool.
    /// </para>
    /// </remarks>
    public class DuneClient : IConnectionManager, IAsyncDisposable
    {
        private readonly PeerClient _peerClient;
        private DuneManagedPeer? _currentPeerClientPeer;
        private DuneClientPipeline? _pipeline;
        private DuneClientPipeline? _servingPipeline;
        private readonly object _lock = new object();
        /// <summary>
        /// The generation whose existence was announced to the application. A death is only
        /// announced for a generation that appears here: a connection that died before it was
        /// handed over (a fast FIN settling re-entrantly inside the pipeline's Start) was
        /// never the application's peer, so the application hears neither end of it.
        /// Announcing that death on its own reports the loss of a peer that was never given.
        /// </summary>
        private DuneManagedPeer? _announcedPeer;

        private ConnectionState _state;
        private int _disposed;
        private int _reconnectAttempts;
        private ReconnectPolicy _reconnectPolicy;
        private string? _lastAddress;
        private int _lastPort;
        private CancellationTokenSource? _reconnectCts;
        private bool _userDisconnect;

        private void CancelPendingRetry()
        {
            var retry = Interlocked.Exchange(ref _reconnectCts, null);
            if (retry == null)
                return;

            retry.Cancel();
            retry.Dispose();
        }

        /// <inheritdoc/>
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

        /// <inheritdoc/>
        public IManagedPeer? CurrentPeer
        {
            get
            {
                lock (_lock)
                    return _currentPeerClientPeer;
            }
        }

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

        /// <summary>
        /// The send engine handed to each new connection generation. Deliberately not on the
        /// interface: it is a wiring detail of this client, not part of what the application
        /// agreed to when it asked for a connection.
        /// </summary>
        /// <remarks>
        /// <para>
        /// Late-bound on purpose — the application may build and assign the engine after
        /// constructing the client, and may swap it at any time. A swap takes effect from the
        /// next generation; it never interrupts the live connection.
        /// </para>
        /// <para>
        /// The outgoing engine is retired without stopping it mid-run: if it is still serving
        /// the current generation its disposal waits for that generation to end (disposing it
        /// here would kill a receive pump that is still running), and the new engine takes
        /// over when the next connection is made.
        /// </para>
        /// </remarks>
        public DuneClientPipeline? Pipeline
        {
            get => _pipeline;
            set
            {
                lock (_lock)
                {
                    if (Volatile.Read(ref _disposed) != 0)
                    {
                        value?.Dispose();
                        return;
                    }

                    var outgoing = _pipeline;
                    if (ReferenceEquals(outgoing, value))
                        return;

                    _pipeline = value;
                    if (outgoing == null)
                        return;

                    if (ReferenceEquals(outgoing, _servingPipeline))
                        return;

                    outgoing.Dispose();
                }
            }
        }

        /// <inheritdoc/>
        /// <remarks>
        /// Readable and writable from any thread, including while a reconnect is in flight: the
        /// value is stored behind the client's lock (a five-field struct is assigned field by field,
        /// and a retry decision built from half one policy and half another is a decision no
        /// constructor would have produced), and it is normalised on the way in — see
        /// <see cref="Usable"/>. Reading it back gives the policy that will actually be applied, so
        /// an application sees what the retry machinery will do, not only what it asked for.
        /// </remarks>
        public ReconnectPolicy ReconnectPolicy
        {
            get { lock (_lock) return _reconnectPolicy; }
            set { lock (_lock) _reconnectPolicy = Usable(value); }
        }

        private static ReconnectPolicy Usable(ReconnectPolicy policy) => new ReconnectPolicy(
            policy.Enabled,
            policy.MaxAttempts,
            policy.InitialDelay,
            policy.MaxDelay,
            policy.BackoffMultiplier,
            policy.Jitter);

        private ReconnectPolicy PolicySnapshot()
        {
            lock (_lock) return _reconnectPolicy;
        }

        /// <inheritdoc/>
        public event Action<ConnectionState>? StateChanged;
        /// <inheritdoc/>
        public event Action<IManagedPeer>? PeerConnected;
        /// <inheritdoc/>
        public event Action<DisconnectReason>? PeerDisconnected;
        /// <inheritdoc/>
        public event Action<SocketError>? ConnectFailed;

        /// <summary>Creates a client that speaks plaintext, with default buffer-pool sizing.</summary>
        /// <param name="packetRegistry">Registry used to read and write packets on this connection.</param>
        public DuneClient(PacketRegistry packetRegistry)
            : this(packetRegistry, null)
        {
        }

        /// <summary>Creates a client with default buffer-pool sizing.</summary>
        /// <param name="packetRegistry">Registry used to read and write packets on this connection.</param>
        /// <param name="encryptorFactory">
        /// Invoked once per connection to make the encryptor that generation uses; <c>null</c>
        /// for plaintext. Per-connection because an encryptor carries per-key state, so two
        /// generations of one client must not share it.
        /// </param>
        public DuneClient(PacketRegistry packetRegistry, Func<IPacketEncryptor>? encryptorFactory)
            : this(packetRegistry, encryptorFactory, null)
        {
        }

        /// <summary>Creates a client, choosing how big the buffers behind it are.</summary>
        /// <param name="packetRegistry">Registry used to read and write packets on this connection.</param>
        /// <param name="encryptorFactory">Invoked once per connection; <c>null</c> for plaintext.</param>
        /// <param name="options">
        /// Buffer-pool sizing for the connector this client creates for itself. It is the only
        /// per-connection memory this layer decides, and the whole reason this overload exists.
        /// </param>
        public DuneClient(PacketRegistry packetRegistry, Func<IPacketEncryptor>? encryptorFactory, TransportOptions? options)
        {
            _peerClient = new PeerClient(packetRegistry ?? throw new ArgumentNullException(nameof(packetRegistry)), encryptorFactory, null, options);
            ReconnectPolicy = new ReconnectPolicy();
            _state = ConnectionState.Disconnected;

            _peerClient.OnPeerConnected += OnPeerConnected;
            _peerClient.OnConnectFailed += OnConnectFailed;
        }

        private void OnPeerConnected(IPeer peer)
        {
            lock (_lock)
            {
                if (Volatile.Read(ref _disposed) != 0)
                {
                    peer.Dispose();
                    return;
                }

                if (_state != ConnectionState.Connecting)
                {
                    peer.Dispose();
                    return;
                }

                CancelPendingRetry();
                _userDisconnect = false;

                var managed = new DuneManagedPeer(peer, info => _pipeline?.ReportDrop(info));
                _currentPeerClientPeer = managed;
                _reconnectAttempts = 0;

                var transport = peer.Connection.Transport;
                transport.OnPacketReceiveFailed += (t, reason) =>
                {
                    if (!DuneManagedPeer.IsFatalReceiveError(reason))
                        return;
                    OnPeerDisconnected(managed, DuneManagedPeer.ReasonForReceiveFailure(reason));
                };

                var pipeline = _pipeline;
                if (pipeline != null)
                {
                    _servingPipeline = pipeline;
                    try
                    {
                        pipeline.Start(managed);
                    }
                    catch
                    {
                    }
                }

                if (!ReferenceEquals(_currentPeerClientPeer, managed))
                    return;

                State = ConnectionState.Connected;
                _announcedPeer = managed;
                PeerConnected?.Invoke(managed);
            }
        }

        private void OnPeerDisconnected(DuneManagedPeer managed,
            DisconnectReason reason = DisconnectReason.RemoteDisconnect)
        {
            bool wasCurrent;
            bool wasAnnounced;
            bool reconnect = false;
            string? address = null;
            int port = 0;

            lock (_lock)
            {
                if (Volatile.Read(ref _disposed) != 0) return;

                if (_userDisconnect) return;

                wasCurrent = ReferenceEquals(_currentPeerClientPeer, managed);
                wasAnnounced = ReferenceEquals(_announcedPeer, managed);
                if (wasAnnounced)
                    _announcedPeer = null;
                if (wasCurrent)
                {
                    _currentPeerClientPeer = null;

                    var serving = _servingPipeline;
                    _servingPipeline = null;
                    if (serving != null)
                    {
                        if (ReferenceEquals(serving, _pipeline))
                            serving.Stop();
                        else
                            serving.Dispose();
                    }

                    State = ConnectionState.Disconnected;
                }

                managed.Dispose();

                var policy = PolicySnapshot();
                reconnect = wasCurrent && policy.Enabled
                    && _lastAddress != null && Volatile.Read(ref _reconnectCts) == null;
                if (reconnect)
                {
                    State = ConnectionState.Reconnecting;
                    address = _lastAddress;
                    port = _lastPort;
                }
            }

            if (wasAnnounced)
            {
                PeerDisconnected?.Invoke(reason);
            }
            else if (wasCurrent)
            {
                ConnectFailed?.Invoke(SocketError.ConnectionReset);
            }

            if (reconnect && address != null)
                Connect(address, port);
        }

        private void OnConnectFailed(SocketError error)
        {
            if (Volatile.Read(ref _disposed) != 0)
                return;

            HandleConnectFailure(error);
        }

        private void HandleConnectFailure(SocketError error)
        {
            int attempts;
            ReconnectPolicy policy;
            lock (_lock)
            {
                _reconnectAttempts++;
                attempts = _reconnectAttempts;

                policy = _reconnectPolicy;

                CancelPendingRetry();
            }

            if (policy.Enabled && attempts < policy.MaxAttempts)
            {
                var delay = CalculateReconnectDelay(policy, attempts);

                Action<ConnectionState>? stateChanged = null;
                lock (_lock)
                {
                    if (Volatile.Read(ref _disposed) != 0) return;

                    if (_state != ConnectionState.Reconnecting)
                    {
                        _state = ConnectionState.Reconnecting;
                        stateChanged = StateChanged;
                    }

                    var retryCts = new CancellationTokenSource();
                    Volatile.Write(ref _reconnectCts, retryCts);

                    Task.Delay(delay, retryCts.Token).ContinueWith(_ =>
                    {
                        lock (_lock)
                        {
                            if (Volatile.Read(ref _disposed) != 0)
                                return;
                            if (_state == ConnectionState.Reconnecting)
                                Connect(_lastAddress!, _lastPort, isRetry: true);
                        }
                    }, CancellationToken.None,
                       TaskContinuationOptions.ExecuteSynchronously,
                       TaskScheduler.Default);
                }

                stateChanged?.Invoke(ConnectionState.Reconnecting);
            }
            else
            {
                State = ConnectionState.FailedMaxRetries;
            }

            ConnectFailed?.Invoke(error);
        }

        internal static TimeSpan CalculateReconnectDelay(ReconnectPolicy policy, int attempts)
        {
            var delay = policy.InitialDelay.TotalMilliseconds * Math.Pow(policy.BackoffMultiplier, attempts - 1);

            if (policy.Jitter > 0)
                delay *= 1.0 + ((NextJitterUnit() * 2.0) - 1.0) * policy.Jitter;

            delay = Math.Min(delay, policy.MaxDelay.TotalMilliseconds);

            if (delay <= 0 || double.IsNaN(delay) || double.IsInfinity(delay))
                return TimeSpan.FromMilliseconds(1);

            var requestedTicks = delay * TimeSpan.TicksPerMillisecond;
            if (requestedTicks >= TimeSpan.MaxValue.Ticks)
                return TimeSpan.MaxValue;

            var ticks = (long)Math.Round(requestedTicks);
            return ticks <= 0 ? TimeSpan.FromMilliseconds(1) : TimeSpan.FromTicks(ticks);
        }

        private static long _jitterState = SeedJitterState();

        private static long SeedJitterState()
        {
            var seed = unchecked((DateTime.UtcNow.Ticks * 31L) ^ (Environment.TickCount * 0x9E3779B9L) ^ Environment.ProcessorCount);
            return seed == 0 ? 0x2545F4914F6CDD1DL : seed;
        }

        internal static double NextJitterUnit()
        {
            long state, next;
            do
            {
                state = Volatile.Read(ref _jitterState);
                next = state ^ (state << 13);
                next ^= (long)((ulong)next >> 7);
                next ^= next << 17;
            }
            while (Interlocked.CompareExchange(ref _jitterState, next, state) != state);

            return ((ulong)next >> 11) * (1.0 / 9007199254740992.0);
        }

        /// <inheritdoc/>
        public bool Connect(string address, int port)
        {
            return Connect(address, port, isRetry: false);
        }

        private bool Connect(string address, int port, bool isRetry)
        {
            ConnectionState previous;
            Action<ConnectionState>? announce = null;

            lock (_lock)
            {
                if (Volatile.Read(ref _disposed) != 0) return false;

                CancelPendingRetry();

                _lastAddress = address;
                _lastPort = port;

                if (!isRetry)
                    _reconnectAttempts = 0;

                if (_state == ConnectionState.Connected || _state == ConnectionState.Connecting)
                    return false;

                previous = _state;
                _state = ConnectionState.Connecting;
                announce = StateChanged;
            }

            announce?.Invoke(ConnectionState.Connecting);

            bool started;
            SocketError syncError;
            Action<ConnectionState>? undoAnnounce = null;

            lock (_lock)
            {
                if (Volatile.Read(ref _disposed) != 0 || _state != ConnectionState.Connecting)
                    return false;

                started = _peerClient.TryConnect(address, port, out syncError);

                if (!started && syncError == SocketError.SocketError)
                {
                    _state = previous;
                    undoAnnounce = StateChanged;
                }
            }

            undoAnnounce?.Invoke(previous);

            if (started)
                return true;

            if (syncError == SocketError.InvalidArgument)
            {
                State = ConnectionState.FailedInitial;
                ConnectFailed?.Invoke(syncError);
                return false;
            }

            if (syncError == SocketError.SocketError)
            {
                return false;
            }

            HandleConnectFailure(syncError);
            return false;
        }

        /// <inheritdoc/>
        public void Disconnect(DisconnectReason reason = DisconnectReason.None)
        {
            DuneManagedPeer? peer;
            bool announced;
            lock (_lock)
            {
                _userDisconnect = true;
                CancelPendingRetry();

                peer = _currentPeerClientPeer;
                announced = peer != null && ReferenceEquals(_announcedPeer, peer);
                if (announced)
                    _announcedPeer = null;
                if (peer != null)
                {
                    peer.Dispose();
                    _currentPeerClientPeer = null;
                }
                _reconnectAttempts = 0;
            }

            State = ConnectionState.Disconnected;

            if (announced)
                PeerDisconnected?.Invoke(reason);
        }

        /// <summary>
        /// Ends the client and everything it owns: the pending retry, the pipeline, the live
        /// peer. Idempotent, and safe to call from an event handler.
        /// </summary>
        /// <remarks>
        /// It reports the end as a state change only. <see cref="StateChanged"/> may fire once
        /// with <see cref="ConnectionState.Disconnected"/> (unless the state already carries a
        /// reason for the death, which is kept); <see cref="PeerDisconnected"/> and
        /// <see cref="ConnectFailed"/> never fire from here, because a client that is gone has
        /// no peer left to hand back and no attempt left to answer.
        /// </remarks>
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;

            CancelPendingRetry();

            var (serving, assigned) = ClaimPipelines();
            var reported = assigned ?? serving;

            try
            {
                if (serving != null)
                    serving.Stop();
                if (assigned != null && !ReferenceEquals(assigned, serving))
                    assigned.Dispose();
            }
            catch (Exception ex)
            {
                ReportTeardownFailure(reported, "Pipeline", ex);
            }
            finally
            {
                if (serving != null)
                {
                    try { serving.Dispose(); }
                    catch (Exception ex) { ReportTeardownFailure(reported, "Pipeline.Dispose", ex); }
                }
            }

            _peerClient.OnPeerConnected -= OnPeerConnected;
            _peerClient.OnConnectFailed -= OnConnectFailed;

            try { _peerClient.Dispose(); }
            catch (Exception ex) { ReportTeardownFailure(reported, "PeerClient.Dispose", ex); }

            lock (_lock)
            {
                if (_currentPeerClientPeer != null)
                {
                    _currentPeerClientPeer.Dispose();
                    _currentPeerClientPeer = null;
                }
            }
            SetDisconnectedForTeardown();
        }

        private (DuneClientPipeline? Serving, DuneClientPipeline? Assigned) ClaimPipelines()
        {
            lock (_lock)
            {
                var serving = _servingPipeline;
                var assigned = _pipeline;
                _servingPipeline = null;
                _pipeline = null;
                return (serving, assigned);
            }
        }

        /// <summary>
        /// Announces a teardown step that threw. The pipeline's own error sink is where the
        /// application is already listening for news of this kind, and the client has no sink of its
        /// own on purpose: a second one would be a second thing to remember to wire, and the one
        /// that goes unwired is always the one that had the news. Swallowing a teardown failure
        /// instead would leave a client that came down wrong looking exactly like one that came down
        /// cleanly.
        /// </summary>
        private static void ReportTeardownFailure(DuneClientPipeline? pipeline, string what, Exception ex)
            => pipeline?.ErrorSink?.Invoke(what, Guid.Empty, ex);

        /// <summary>
        /// The async twin of <see cref="Dispose"/>: it waits for each pipeline to come to a
        /// stop instead of only asking for one, so on return nothing of this client's is still
        /// running.
        /// </summary>
        /// <remarks>
        /// Teardown is best effort: an engine or peer that throws while coming down is skipped
        /// and the rest still comes down, so this does not throw, and the end state matches
        /// <see cref="Dispose"/>'s.
        /// </remarks>
        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;

            CancelPendingRetry();

            var (serving, assigned) = ClaimPipelines();
            var reported = assigned ?? serving;

            try
            {
                if (serving != null)
                    await serving.StopAsync().ConfigureAwait(false);
                if (assigned != null && !ReferenceEquals(assigned, serving))
                    await assigned.StopAsync().ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                ReportTeardownFailure(reported, "Pipeline.StopAsync", ex);
            }
            finally
            {
                if (serving != null)
                {
                    try { serving.Dispose(); }
                    catch (Exception ex) { ReportTeardownFailure(reported, "Pipeline.Dispose", ex); }
                }
                if (assigned != null && !ReferenceEquals(assigned, serving))
                {
                    try { assigned.Dispose(); }
                    catch (Exception ex) { ReportTeardownFailure(reported, "Pipeline.Dispose", ex); }
                }

                _peerClient.OnPeerConnected -= OnPeerConnected;
                _peerClient.OnConnectFailed -= OnConnectFailed;

                try { _peerClient.Dispose(); }
                catch (Exception ex) { ReportTeardownFailure(reported, "PeerClient.Dispose", ex); }

                lock (_lock)
                {
                    try { _currentPeerClientPeer?.Dispose(); }
                    catch (Exception ex) { ReportTeardownFailure(reported, "Peer.Dispose", ex); }
                    _currentPeerClientPeer = null;
                }
                SetDisconnectedForTeardown();
            }
        }
    }
}