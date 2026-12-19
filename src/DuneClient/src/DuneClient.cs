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
        // The pipeline currently serving the live generation (the one Start was called
        // with in OnPeerConnected); null when no generation is live. Kept separate from
        // _pipeline so a mid-generation reassignment can retire the serving pipeline at
        // generation end instead of disposing it while it is still running.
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
        // Normalised on write and read under _lock — see the ReconnectPolicy property.
        private ReconnectPolicy _reconnectPolicy;
        private string? _lastAddress;
        private int _lastPort;
        private CancellationTokenSource? _reconnectCts;
        private bool _userDisconnect;

        // Cancels and retires the pending retry timer, if there is one. The source is CLAIMED
        // rather than cleared: Dispose and DisposeAsync reach this field without _lock, so a
        // plain "Cancel, Dispose, null" let two threads settle the same source, and the second
        // Cancel would throw ObjectDisposedException out of a teardown that is meant to be
        // quiet. Exchanging the reference to null hands sole ownership to whoever got the
        // object, so the source is disposed exactly once no matter who races.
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
                    // A disposed client owns nothing, and it goes on owning nothing: an engine
                    // handed over after disposal is retired on the spot rather than stored. Stored,
                    // it left a live pipeline hanging off a client that could never start it and
                    // would never dispose it either, because the teardown had already run.
                    // A disposed client owns nothing, and it goes on owning nothing: an engine
                    // handed over after disposal is retired on the spot rather than stored. Stored,
                    // it left a live pipeline hanging off a client that could never start it and
                    // would never dispose it either, because the teardown had already run.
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

        // The policy as the retry math needs it. ReconnectPolicy is public MUTABLE data, and an
        // object initializer — `new ReconnectPolicy { Enabled = true }`, the obvious thing for an
        // application to write — never runs the constructor with its clamps, so it arrives with a
        // zero initial delay, a zero multiplier and no attempt ceiling. A client configured that way
        // reconnects as fast as the socket allows, forever; a hundred of them against a server that
        // is already down are the outage the retry was supposed to wait out. So the constructor's
        // rules are run over whatever arrives, at the one place where a policy becomes storage.
        //
        // Every field is listed by name, which is the shape that fails loudly: a field added to the
        // struct without a line here is dropped on the floor at the first assignment, and a policy
        // that silently loses its jitter is a fleet that reconnects in lockstep and nobody
        // reproducing it.
        private static ReconnectPolicy Usable(ReconnectPolicy policy) => new ReconnectPolicy(
            policy.Enabled,
            policy.MaxAttempts,
            policy.InitialDelay,
            policy.MaxDelay,
            policy.BackoffMultiplier,
            policy.Jitter);

        // One decision, one policy: the callers below take this once and use the copy, so a policy
        // assigned mid-decision applies to the NEXT decision instead of splitting this one.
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
            // The whole connect runs under _lock. The disconnect handler takes the same lock,
            // so a fast FIN (e.g. the server closed the connection right after accept) cannot
            // run its teardown concurrently with this method: the two paths serialize,
            // events always arrive in Connected -> Disconnected order, and no zombie
            // pipeline can survive. Lock reentrancy keeps the same-thread cases
            // safe (a synchronous disconnect completing inside another caller's lock, or a
            // PeerConnected subscriber calling Connect/Disconnect on this thread).
            lock (_lock)
            {
                if (Volatile.Read(ref _disposed) != 0)
                {
                    peer.Dispose();
                    return;
                }

                // A completion is only expected while this client has an attempt outstanding,
                // and Connecting is the state that says so. Anything else means the
                // application stopped wanting this connection while the connector was still
                // making it — Disconnect, or a state another path settled — and the peer
                // arriving now is one nobody asked for.
                //
                // Handing it out anyway was the hole: the application got a PeerConnected
                // with a live peer, and because the paths that had already run (_userDisconnect
                // from Disconnect, or a generation that is no longer current) swallow the
                // reports for it, that same peer could then die with no PeerDisconnected at
                // all. A peer the application is told about must always be a peer it will be
                // told is gone, so the un-wanted connection is closed here, quietly, and the
                // application is never introduced to it.
                if (_state != ConnectionState.Connecting)
                {
                    peer.Dispose();
                    return;
                }

                CancelPendingRetry();
                _userDisconnect = false;

                // Report the packets this connection's send engine discards — see the server's
                // equivalent. The pipeline is late-bound because a client can be handed a new one
                // between generations, and a peer outliving its pipeline's replacement must still be
                // able to say what it dropped.
                var managed = new DuneManagedPeer(peer, info => _pipeline?.ReportDrop(info));
                _currentPeerClientPeer = managed;
                _reconnectAttempts = 0;

                // The transport's receive-failed report is what tells us the
                // connection is done: socket death (either flavor), a remote
                // protocol violation, or dispose settles the generation — the
                // recoverable reasons are the pipeline's to handle (read restart).
                var transport = peer.Connection.Transport;
                transport.OnPacketReceiveFailed += (t, reason) =>
                {
                    // The recoverable reasons are the pipeline's (read restart); what is
                    // left means this connection can never deliver again — see
                    // DuneManagedPeer.IsFatalReceiveError for what each of them means.
                    if (!DuneManagedPeer.IsFatalReceiveError(reason))
                        return;
                    OnPeerDisconnected(managed, DuneManagedPeer.ReasonForReceiveFailure(reason));
                };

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
                    }
                    catch
                    {
                    }
                }

                // A first read that completes synchronously (fast FIN, e.g. a server that
                // closes on accept) runs the disconnect handler reentrantly inside Start:
                // the teardown already disposed the peer and set the
                // state. Re-check before announcing a connection that is already dead.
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

                // A user-initiated disconnect owns its own teardown (Disconnect() disposes
                // the peer and fires the event with the caller's reason); a late transport
                // report for that peer must not run this path.
                if (_userDisconnect) return;

                wasCurrent = ReferenceEquals(_currentPeerClientPeer, managed);
                wasAnnounced = ReferenceEquals(_announcedPeer, managed);
                if (wasAnnounced)
                    _announcedPeer = null;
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

            // The transport report names the death (socket gone vs protocol
            // violation); local reasons are named by the caller in Disconnect().
            if (wasAnnounced)
            {
                PeerDisconnected?.Invoke(reason);
            }
            else if (wasCurrent)
            {
                // A generation that died before it was ever handed over is not a peer the
                // application lost — it is a connection attempt that did not produce a
                // connection. Announcing its death would report the loss of a peer that was
                // never given; saying nothing would leave the application waiting for an
                // outcome after a Connect it was told had started. So the outcome is
                // reported where an outcome belongs: the attempt failed, and no peer changed
                // hands on either side of it.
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

                // Read in the same critical section as the count: "is another attempt left" and
                // "how long is its wait" are one decision, and reading the property twice let an
                // assignment between the two answer them from two different policies.
                policy = _reconnectPolicy;

                CancelPendingRetry();
            }

            // The outcome state and the reconnect machinery settle BEFORE the event
            // fires (the invariant every announce here follows): a ConnectFailed
            // handler reads the resulting state, and a handler that calls
            // Disconnect() from inside the event cancels a retry cycle that already
            // exists instead of racing one that is about to be created.
            if (policy.Enabled && attempts < policy.MaxAttempts)
            {
                var delay = CalculateReconnectDelay(policy, attempts);

                // The state and the timer that acts on it are published in the same critical
                // section, and both before the section ends. Two hazards live in that ordering:
                //
                //   • Creating the timer after releasing the lock let a Disconnect that ran in
                //     between cancel a cycle that did not exist yet, and then publish a retry nobody
                //     could cancel any more — a cancelled cycle must be unstartable by construction,
                //     not by the next thread happening to check the state.
                //   • Writing the state after releasing the lock let the RETRY itself win the race:
                //     the continuation below asks whether the state is already Reconnecting, and a
                //     short enough delay — a sub-millisecond initial delay, or a jitter draw at the
                //     bottom of its band — is something a legal policy can ask for, and it let the
                //     continuation take this lock while the state still named the attempt that just
                //     failed. It saw a
                //     state it did not recognise, did nothing, and the cycle ended there: ConnectFailed
                //     had been reported, Reconnecting was about to be announced, and no further
                //     attempt would ever be made or mentioned. A client that stops reconnecting in
                //     silence is the worst failure this file can have.
                //
                // The field is written here rather than the property, because the property raises
                // StateChanged — and raising an application event while holding the lock every
                // handler of this client needs is its own long-standing hazard here. The event is
                // raised after the section, exactly as the property would raise it, with the property's
                // "only when it actually changed" rule.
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

            // Faithful relay of the connector's report — the same shape the layer
            // below exposes (IPeerClient.OnConnectFailed(SocketError)).
            ConnectFailed?.Invoke(error);
        }

        // Takes the policy as an argument instead of reading the property: the caller has already
        // decided which policy this failure answers to. Every field here has been through Usable,
        // so the arithmetic can never be handed a zero delay, a multiplier below 1 or a NaN.
        internal static TimeSpan CalculateReconnectDelay(ReconnectPolicy policy, int attempts)
        {
            var delay = policy.InitialDelay.TotalMilliseconds * Math.Pow(policy.BackoffMultiplier, attempts - 1);

            // Scatter first, cap second, and the order is the promise in the docs: capping first
            // would let a wait that had already reached MaxDelay be pushed above it by the top of
            // its own band, so the ceiling would be a suggestion. The band is centred on the
            // computed wait — half of Jitter above, half below — so a policy that asks for no
            // scatter waits exactly the arithmetic, and one that asks for a whole wait's worth of it
            // spreads over [0, 2x). Random.Shared is the process-wide thread-safe generator: this
            // runs once per failed attempt, and a per-client generator would be state to lock for a
            // number nobody is timing.
            if (policy.Jitter > 0)
                delay *= 1.0 + ((NextJitterUnit() * 2.0) - 1.0) * policy.Jitter;

            delay = Math.Min(delay, policy.MaxDelay.TotalMilliseconds);

            // Never handed to the timer as a negative, an infinity or a NaN. Those are the three
            // that cost something rather than only meaning something: a negative due time makes
            // Task.Delay throw ArgumentOutOfRangeException out of the critical section above, which
            // ends the cycle for good with no attempt made and no reason given, and the arithmetic
            // reaches +Infinity on its own once a large multiplier has been multiplied at length
            // (an Infinity rounded to an int is int.MinValue, i.e. negative). A NaN outruns both
            // comparisons the policy maths makes on its own, so it is named here as well.
            //
            // What this floor deliberately does NOT promise is a wait long enough to arm a timer
            // with: the smallest positive TimeSpan still rounds down to a due time of zero
            // milliseconds, and the timer answers that with an already-completed task whose
            // continuation runs inline, on this thread, inside the lock that publishes the state the
            // continuation is about to check. That is not something arithmetic can prevent — the
            // application is entitled to a retry it wants now — so it is not defended here. It is
            // defended by the ordering in HandleConnectFailure, which publishes that state in the
            // same critical section that arms the timer, so an inline retry reads a state that
            // already exists. A wait of one tick and a wait of one second must behave the same way.
            if (delay <= 0 || double.IsNaN(delay) || double.IsInfinity(delay))
                return TimeSpan.FromMilliseconds(1);

            // Compared in double space BEFORE the cast, because on some runtimes a double too large
            // for a long does not saturate, it wraps: casting first and checking after is how a
            // policy with an enormous-but-legal MaxDelay (positive is all the clamp asks for) turns
            // into either a negative tick count or an OverflowException out of FromTicks, from a
            // failure path that has no business throwing at all. A wait this long is absurd; it is
            // also exactly what the application asked for, so it is honoured rather than corrected.
            var requestedTicks = delay * TimeSpan.TicksPerMillisecond;
            if (requestedTicks >= TimeSpan.MaxValue.Ticks)
                return TimeSpan.MaxValue;

            var ticks = (long)Math.Round(requestedTicks);
            return ticks <= 0 ? TimeSpan.FromMilliseconds(1) : TimeSpan.FromTicks(ticks);
        }

        // Retry jitter needs a draw that is safe to take from any thread and that costs nothing to
        // take. ReconnectPolicy lives in the same client as everything else here, so it inherits the
        // rules the rest of the file follows: no lock on a path the application's failure handling
        // runs through, and no allocation while doing it. netstandard2.1 has no Random.Shared, and a
        // plain Random instance is documented as unsafe to share. So: one word of state, one
        // xorshift64 step, published with a compare-exchange.
        //
        // What the race does to the numbers is worth stating, because it is the reason this is
        // acceptable at all: two threads drawing at the same moment may compute the same next state
        // and both hand back the same value. For a retry wait that is invisible — the point of jitter
        // is that a thousand clients do not pick the SAME second, not that a client never repeats a
        // number — and it buys the property without a mutex. The state is seeded per process so two
        // clients started in the same instant do not jitter in lockstep, which would defeat the whole
        // field, and it is never zero, because zero is xorshift's one fixed point.
        private static long _jitterState = SeedJitterState();

        private static long SeedJitterState()
        {
            // TickCount alone repeats across processes that start in the same jiffy, so the seed is
            // mixed with the clock and the machine's own shape. Any non-zero value works; 0 is
            // replaced rather than skipped, since a fixed point would freeze every later draw.
            var seed = unchecked((DateTime.UtcNow.Ticks * 31L) ^ (Environment.TickCount * 0x9E3779B9L) ^ Environment.ProcessorCount);
            return seed == 0 ? 0x2545F4914F6CDD1DL : seed;
        }

        // Returns [0, 1) from the top 53 bits, which is exactly the precision a double holds.
        // Internal rather than private so the draw's own properties — the range, the spread, and the
        // fact that concurrent draws do not wedge the state — are testable without waiting on
        // wall-clock retry timers to infer them.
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

            // The top 53 bits, which is exactly the precision a double in [0,1) carries. Kept at
            // their natural width: this is the line where the draw can go WRONG in a way that only a
            // test can catch, because narrowing it to an int first silently truncates a 53-bit
            // quantity to a signed 32-bit one, and every value at or above 2^31 comes back negative.
            // (It did, and a test that watched the range is what said so.)
            return ((ulong)next >> 11) * (1.0 / 9007199254740992.0);
        }

        /// <inheritdoc/>
        public bool Connect(string address, int port)
        {
            return Connect(address, port, isRetry: false);
        }

        private bool Connect(string address, int port, bool isRetry)
        {
            // Three steps, in this order: settle, announce, then re-validate and issue.
            // The old shape wrote Connecting while holding _lock, which raised
            // StateChanged *inside* this method's own critical section — a handler that
            // disconnected in response ran before the attempt was issued, and the attempt
            // went out anyway: the user had just asked this client to stop, and it
            // connected (and reported the outcome of a call nobody had made any more).
            // Announcing outside the section, and re-reading the state before issuing,
            // makes a cancelled call stay cancelled.
            ConnectionState previous;
            Action<ConnectionState>? announce = null;

            lock (_lock)
            {
                if (Volatile.Read(ref _disposed) != 0) return false;

                CancelPendingRetry();

                // The latest request wins as the reconnect target even when this request
                // is declined (already connected): if the current connection later drops,
                // reconnect goes to the endpoint last requested.
                _lastAddress = address;
                _lastPort = port;

                if (!isRetry)
                    _reconnectAttempts = 0;

                // Decline what this client can see for itself BEFORE any state is
                // written: an attempt that is never issued must never be announced (not
                // as Connecting, and not as a rollback out of it).
                if (_state == ConnectionState.Connected || _state == ConnectionState.Connecting)
                    return false;

                // Connecting settles before the attempt, never after: the connector may
                // complete a loopback connect synchronously, and that completion re-enters
                // this client on this thread and can already settle Connected — or
                // Reconnecting/FailedMaxRetries for a synchronous failure — during the
                // call. Written first, Connecting is strictly older than every outcome.
                previous = _state;
                _state = ConnectionState.Connecting;
                announce = StateChanged;
            }

            // The announce runs with no lock held, so a handler is free to call back into
            // this client — and whatever it decides is seen by the step below.
            announce?.Invoke(ConnectionState.Connecting);

            bool started;
            SocketError syncError;
            Action<ConnectionState>? undoAnnounce = null;

            lock (_lock)
            {
                // Still ours to issue? Disconnect, Dispose or a failure settled during the
                // announce moved the state off Connecting; anything that did so has already
                // announced itself, so nothing is restored here and nothing is reported.
                if (Volatile.Read(ref _disposed) != 0 || _state != ConnectionState.Connecting)
                    return false;

                started = _peerClient.TryConnect(address, port, out syncError);

                if (!started && syncError == SocketError.SocketError)
                {
                    // A state decline visible to this layer was handled above, before
                    // Connecting was written, so this is the belt for a decline this client
                    // cannot see (the connector refusing a start it should not get). Undo
                    // the pre-write so a call that issued no attempt leaves no state
                    // behind, and announce that undo — and only that undo — below.
                    _state = previous;
                    undoAnnounce = StateChanged;
                }
            }

            undoAnnounce?.Invoke(previous);

            if (started)
                return true;

            if (syncError == SocketError.InvalidArgument)
            {
                // A bad address or port can never connect: retrying the same endpoint
                // would fail identically, so this rejection settles the state instead of
                // entering the retry cycle. Settles first, then announces — a ConnectFailed
                // handler reads the resulting state.
                State = ConnectionState.FailedInitial;
                ConnectFailed?.Invoke(syncError);
                return false;
            }

            if (syncError == SocketError.SocketError)
            {
                // A state rejection (already connected, an attempt in flight, or
                // disposed): the same signal the old API returned as a bare false — no
                // state change, no report.
                return false;
            }

            // A synchronous socket failure is a failed attempt like any other: same report
            // and retry policy as the connector's async failure event.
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
                // ReferenceEquals(null, null) is true, so the peer has to be there first:
                // an idle client's Disconnect() must announce nothing at all.
                announced = peer != null && ReferenceEquals(_announcedPeer, peer);
                if (announced)
                    _announcedPeer = null;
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

            // This path owns the local teardown: fire the one PeerDisconnected with the
            // caller's reason.
            State = ConnectionState.Disconnected;

            // Same pairing as every other report here: the caller's Disconnect() takes back
            // a peer the application was given, not one it never held.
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

            // CLAIMED inside the client's lock and released outside it. Both fields are written
            // under _lock everywhere else — the property setter, the connect path, the disconnect
            // path — and taking them here without the lock let a swap that was already in flight
            // write a pipeline back over the null, leaving a disposed client holding a live engine
            // nobody would ever stop. Disposing outside the section is the other half of the same
            // rule: an engine's teardown may wait, and a wait must not sit on the lock that this
            // client's own event handlers need.
            var (serving, assigned) = ClaimPipelines();
            var reported = assigned ?? serving;

            // Both the assigned pipeline and the one still serving a live generation are owned by
            // the client: stop and dispose each (they may be the same object, and Dispose is
            // idempotent). A step that throws is reported and the rest still comes down.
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

            // Detaching a handler that was never attached is a no-op in the runtime, so these two
            // need no guard of their own: wrapping them in a catch would only hide the day the rule
            // stops holding.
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

        // Takes both pipeline references and leaves the client holding neither. Inside the lock,
        // because that is the section every other write to them happens in.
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

            // Claim-based, so there is nothing to catch: whoever takes the source owns it and the
            // other caller takes null. This used to sit inside `catch { }`, which could only ever
            // hide a fault in the claim itself.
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