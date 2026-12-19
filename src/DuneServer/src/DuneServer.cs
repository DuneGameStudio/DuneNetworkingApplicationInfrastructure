using System;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using System.Net.Sockets;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneApplication.Session.Interfaces;
using DuneSession.SocketConnectors;
using DunePresentation.Encryption.Interface;
using DunePresentation.Packet;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer;
using DunePresentation.Peer.Interfaces;
using DuneTransport.BufferManager;
using DuneTransport.Transport;
using DuneTransport.Transport.Interface;

namespace DuneServer
{
    /// <summary>
    /// A listening server: one listener, one peer set, one session map, one pipeline, all of it
    /// owned by this instance and coming down with it.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>What it owns.</b> The <see cref="PeerServer"/> (and through it the listener and the accept
    /// pump), the <see cref="DunePeerManager"/> that holds the peers, the
    /// <see cref="DuneSessionManager"/> and the default session, the <see cref="Pipeline"/> with its
    /// four loops, and the wiring loop that turns an accepted socket into a peer that is registered,
    /// sessioned, armed and then announced in that order. A peer it hands out is a peer it still
    /// owns: it is disposed by the server, by the peer manager's removal, or by a fatal read — never
    /// by whoever received the announcement.
    /// </para>
    /// <para>
    /// <b>Who owns it.</b> The application, exactly once. Construction is protected on purpose: a
    /// server is meant to be subclassed, and the extension points are the
    /// <see cref="OnServerPeerConnected"/>, <see cref="SetupPeer"/>, <see cref="HandlePacket"/> and
    /// <see cref="EnqueueResponse"/> overrides, not the events alone.
    /// </para>
    /// <para>
    /// <b>What starting means.</b> Nothing happens by itself: <see cref="StartPipeline"/> then
    /// <see cref="TryStartListening"/> are both required, and listening without the pipeline is
    /// refused rather than accepted and quietly unanswered. Both are once-only for the life of the
    /// instance — a restarted server is a new instance, and every "restart a listener" shortcut in
    /// this shape ends with two things reading one single-reader queue.
    /// </para>
    /// <para>
    /// <b>What teardown means.</b> <see cref="Stop"/> closes the listener FIRST (terminal for
    /// acceptance), then ends every peer with the caller's reason, then closes the queues and cancels
    /// the loops. <see cref="Dispose"/> and <see cref="DisposeAsync(DisconnectReason)"/> add the
    /// release of everything owned, and neither one throws or leaves anything behind: a stage that
    /// refuses to come down is reported through <see cref="Pipeline"/>'s error sink and the rest
    /// still comes down.
    /// </para>
    /// </remarks>
    public class DuneServer : IAsyncDisposable, IDisposable
    {
        private readonly PeerServer _peerServer;
        private readonly DunePeerManager _peerManager;
        private readonly DuneSessionManager _sessionManager;
        private readonly ISession _defaultSession;
        private readonly DuneServerPipeline _pipeline;
        private readonly CancellationTokenSource _shutdownCts = new CancellationTokenSource();
        private int _stopped;
        private int _disposed;
        private int _pipelineStarted;

        private readonly Channel<IManagedPeer> _setupChannel;
        private readonly CancellationTokenSource _setupCts = new CancellationTokenSource();
        // Written on the caller thread in StartPipeline, read on the accept-completion
        // thread in OnServerPeerConnected/TryStartListening: accessed only through
        // Volatile.
        private Task? _setupTask;

        /// <summary>
        /// The capacity the accept gate enforces, read from the peer manager that owns the number.
        /// It is a property and not a stored copy on purpose: the manager's own <c>MaxPeers</c> is
        /// publicly settable, and a cached field here would let the server report a capacity it is
        /// not actually applying — two numbers for one setting, which is the difference between a
        /// limit an application can reason about and a guess.
        /// </summary>
        public int MaxPeers => _peerManager.MaxPeers;

        /// <summary>The listener this server accepts through — the same object the pipeline's accept
        /// pump arms. Exposed to arm or stop listening through the methods on this class rather than
        /// directly: an accept armed against a listener that is not open is refused silently and
        /// spends the pump's one permission.</summary>
        public PeerServer PeerServer { get; }

        /// <summary>
        /// The backlog a server listens with when it is not told otherwise: how many completed
        /// connections the operating system holds for the accept loop to take.
        /// </summary>
        /// <remarks>
        /// <para>
        /// This is the one capacity in this layer that is about ARRIVAL rate rather than volume, and it
        /// fails in the least visible way available: a listener whose accept queue is full does not
        /// refuse a connection, it drops the SYN, and the client's stack quietly retransmits. The
        /// connection still comes up — about a second later — so nothing reports an error, and the only
        /// trace is a connection tail latency of roughly one second that nobody can attribute to
        /// anything.
        /// </para>
        /// <para>
        /// <b>Measured, not guessed</b> (20 000 loopback connections over 4 listeners, one server and
        /// two client processes; <c>docs/reports/Scale-Measurement.md</c> has the run): a backlog of
        /// <b>128</b> took 9.6 s to establish and produced a p99 connection latency of <b>1081 ms</b>
        /// with <b>3629</b> TCP segments retransmitted during the ramp. <b>1024</b> took 1.65 s, p99
        /// <b>54.6 ms</b>, and retransmitted <b>0</b>. <b>2048</b> took 1.6 s, p99 <b>37.8 ms</b>, still
        /// 0. That is why the default is 2048 rather than the conventional 128: the queue's cost is a
        /// few megabytes of kernel memory and only when it is actually full, and its benefit is that a
        /// server which is merely busy is not mistaken for one that is broken.
        /// </para>
        /// <para>
        /// Two bounds worth knowing. The kernel caps what <c>Listen()</c> will accept at
        /// <c>net.core.somaxconn</c> (4096 on the machine this was measured on), so asking for more
        /// than that gets you somaxconn, silently. And the number only matters against the accept
        /// loop's own throughput: this server accepts on a single pump, so a queue that is persistently
        /// full is telling you the pump is the limit, and a deeper queue would only be moving the
        /// latency from the kernel's queue into the application's.
        /// </para>
        /// </remarks>
        public const int DefaultListenBacklog = 2048;

        /// <summary>
        /// The accept backlog this server listens with, as decided at construction.
        /// </summary>
        /// <remarks>
        /// Read-only, and deliberately so: the backlog is given to the operating system when the
        /// listener opens, so a setter here would report a number the kernel is not honouring — the
        /// same rule <see cref="MaxPeers"/> follows, one number and one thing that enforces it.
        /// </remarks>
        public int ListenBacklog { get; }

        /// <summary>The peer set: who is connected, how many there are, and the door every peer
        /// leaves through (<see cref="IPeerManager.DisconnectPeer"/>). Membership is the server's act;
        /// what an application does here is read, count and end.</summary>
        public IPeerManager PeerManager { get; }

        /// <summary>The session map. Every peer this server wires is placed in
        /// <see cref="DefaultSession"/> on the way in, and removed from its session on the way out.</summary>
        public ISessionManager SessionManager { get; }

        /// <summary>The session every accepted peer starts in. The name is <c>"default"</c>; a peer
        /// that belongs somewhere else is moved, not left unmapped — a peer in no session is a peer
        /// that gets no session-scoped packets.</summary>
        public ISession DefaultSession { get; }

        /// <summary>The four loops behind the peers — serialize, deserialize, process, accept — and
        /// where their reporting is attached: <see cref="DuneServerPipeline.ErrorSink"/> for a stage
        /// that caught an exception (including every teardown failure this class reports) and
        /// <see cref="DuneServerPipeline.PacketDropped"/> for a packet that went nowhere.</summary>
        public DuneServerPipeline Pipeline => _pipeline;

        /// <summary>
        /// Raised when an inbound connection accept fails — a faithful relay of the
        /// connector's report (PeerServer.OnAcceptFailed). The pipeline's accept pump
        /// already consumes the same event to re-arm; this subscription surfaces it.
        /// </summary>
        public event Action<SocketError>? AcceptFailed;

        /// <summary>
        /// Builds the server and everything inside it. Protected because a server is subclassed to
        /// be used: <see cref="HandlePacket"/> and the other extension points are overrides, not
        /// events an application has to wire in the right order itself.
        /// </summary>
        /// <param name="packetRegistry">The packet types this server speaks, shared by every
        /// connection it accepts.</param>
        /// <param name="encryptorFactory">Called once per connection to make that connection's
        /// encryptor; <c>null</c> for plaintext. Per-connection because an encryptor carries per-key
        /// state, so two connections must not share one.</param>
        /// <param name="maxPeers">The capacity the accept gate applies, at least 1. It lives on the
        /// peer manager afterwards — <see cref="MaxPeers"/> reads it from there, so changing it there
        /// changes what is enforced AND what is reported.</param>
        /// <param name="options">Buffer-pool sizing for the connector behind the listener: the only
        /// per-connection memory this layer decides, and the knob that decides how far the server
        /// scales before it starts refusing reads.</param>
        /// <param name="listenBacklog">How many completed connections the operating system may hold
        /// for this server's accept loop, at least 1 — see <see cref="DefaultListenBacklog"/> for
        /// what the number costs and what too little of it costs.</param>
        protected DuneServer(PacketRegistry packetRegistry, Func<IPacketEncryptor>? encryptorFactory = null, int maxPeers = int.MaxValue, TransportOptions? options = null, int listenBacklog = DefaultListenBacklog)
        {
            if (maxPeers < 1) throw new ArgumentOutOfRangeException(nameof(maxPeers));
            if (listenBacklog < 1) throw new ArgumentOutOfRangeException(nameof(listenBacklog));

            _setupChannel = Channel.CreateBounded<IManagedPeer>(new BoundedChannelOptions(1024)
            { SingleReader = true, SingleWriter = false, FullMode = BoundedChannelFullMode.Wait });

            // The connector is built here rather than left to PeerServer's own default, so that the
            // backlog is this server's decision, made once, and readable afterwards through
            // ListenBacklog. options is still handed over: a supplied connector owns its pool sizing,
            // and this one is sized by exactly the argument the caller gave us — which is the same
            // object the internally-created connector would have been given.
            ListenBacklog = listenBacklog;
            _peerServer = new PeerServer(packetRegistry, encryptorFactory, new ServerConnector(listenBacklog, options), options);
            _peerManager = new DunePeerManager { MaxPeers = maxPeers };
            _sessionManager = new DuneSessionManager(_peerManager);

            _defaultSession = _sessionManager.Create("default");

            _pipeline = new DuneServerPipeline(_peerManager, _sessionManager, _defaultSession, HandlePacket);

            _peerServer.OnPeerConnected += OnServerPeerConnected;
            _peerServer.OnAcceptFailed += OnServerAcceptFailed;

            _peerManager.PeerDisconnected += OnPeerDisconnectedWired;

            PeerServer = _peerServer;
            PeerManager = _peerManager;
            SessionManager = _sessionManager;
            DefaultSession = _defaultSession;
        }

        private void OnServerAcceptFailed(SocketError error)
        {
            AcceptFailed?.Invoke(error);
        }

        /// <summary>
        /// The accept gate and the entrance to the setup queue: an accepted connection is counted
        /// against <see cref="MaxPeers"/> (peers plus what is already queued), wrapped, and handed to
        /// the wiring loop. Runs on the accept-completion thread, so it does no work that can wait.
        /// </summary>
        /// <remarks>
        /// Overriding this is how a server refuses connections on its own terms (a whitelist, a
        /// per-IP budget): call the base to accept, dispose <paramref name="peer"/> to refuse. It is
        /// NOT how a peer is wired — nothing here announces anyone; that is
        /// <see cref="SetupPeer"/>'s job on the wiring loop, and wiring on this thread would put
        /// socket work in front of the next accept.
        /// </remarks>
        protected virtual void OnServerPeerConnected(IPeer peer)
        {
            int queued = _setupChannel.Reader.Count;
            if (_peerManager.PeerCount + queued >= _peerManager.MaxPeers)
            {
                // Dispose the wrapper, not just the connection: the gate rejects the
                // whole peer, and the wrapper is what owns the connection.
                peer.Dispose();
                return;
            }

            // The only setup path is the pipeline's setup loop: listening requires a
            // started pipeline (TryStartListening refuses otherwise), so nothing wires a
            // peer on the accept thread any more, and a peer that cannot be queued is
            // ended here rather than left unowned.
            //
            // The drop observer names this pipeline outright instead of reading it through
            // a field late: unlike the client's, a server's pipeline is built in the
            // constructor and never replaced. Without an observer the send engine's
            // discards are invisible — a packet too large for the connection, a peer that
            // went away, a segment from another pool — because the disconnect announcement
            // says the connection ended, not what happened to the packet.
            var managedPeer = new DuneManagedPeer(peer, _pipeline.ReportDrop);
            if (!_setupChannel.Writer.TryWrite(managedPeer))
                managedPeer.Dispose();
        }

        private async Task SetupRunLoop(CancellationToken token)
        {
            var reader = _setupChannel.Reader;
            while (!token.IsCancellationRequested)
            {
                // The wait finishes the loop; a peer's wiring never does. This loop is the only
                // thing that wires anyone: an unexpected fault that took it down would leave the
                // server accepting connections it never finished setting up, announcing nothing —
                // so one peer that throws is reported and ended, and the next peer is still wired.
                // A fault in the WAIT is the one case that does end it, and it ends here rather
                // than unwinding so the drain below still runs for the peers already queued; the
                // funnel in StartSetupLoop is what keeps any other escape off the task.
                bool more;
                try
                {
                    more = await reader.WaitToReadAsync(token).ConfigureAwait(false);
                }
                catch (OperationCanceledException) { break; }
                catch (ChannelClosedException) { break; }
                catch (Exception ex)
                {
                    ReportWiringFailure(Guid.Empty, ex);
                    break;
                }

                if (!more) break;

                while (reader.TryRead(out var managedPeer))
                {
                    try
                    {
                        SetupPeer(managedPeer);
                    }
                    catch (Exception ex)
                    {
                        ReportWiringFailure(managedPeer.PeerId, ex);
                        managedPeer.Dispose();
                    }
                }
            }

            // Exit drain: Stop completes the writer BEFORE cancelling this loop,
            // so at this point no new item can arrive — anything still queued is
            // an accepted peer that was wired by nobody. Nobody else owns those
            // sockets: the wrapper (which owns the connection) is disposed here.
            while (_setupChannel.Reader.TryRead(out var pending))
                pending.Dispose();
        }

        /// <summary>
        /// Turns an accepted peer into a serving one, on the wiring loop and in this order: hook the
        /// pipeline, hook the callbacks, register it in the peer set, place it in the default session,
        /// arm its first read. Only then is it announced as connected.
        /// </summary>
        /// <remarks>
        /// <para>
        /// The order is not stylistic. Announcing before the first read is armed means a handler that
        /// sends immediately finds a peer with no receive outstanding; registering before the session
        /// placement means a session-scoped packet sent from that handler finds a peer in no session.
        /// </para>
        /// <para>
        /// A peer that is already gone when this runs is disposed and returned, quietly: it died
        /// between the accept and the wiring, which is normal at any scale. A throw from an override
        /// is reported (<c>SetupPeer</c>) and the peer is disposed — the wiring loop survives, because
        /// a loop that dies here leaves a server that keeps accepting peers it will never finish
        /// setting up and never announces.
        /// </para>
        /// </remarks>
        protected virtual void SetupPeer(IManagedPeer managedPeer)
        {
            if (_stopped != 0 || _shutdownCts.IsCancellationRequested || !managedPeer.IsConnected)
            {
                managedPeer.Dispose();
                return;
            }

            _pipeline.WirePeer(managedPeer);

            WirePeerCallbacks((DuneManagedPeer)managedPeer);

            _peerManager.AddPeer(managedPeer);
            _sessionManager.AddPeerToSession(managedPeer.PeerId, _defaultSession.SessionId);

            managedPeer.ArmReceive();

            // No liveness re-check here. The first read (armed above) completes on a pool
            // thread, so a disconnect is only *discovered* after this point, and the
            // transport's receive-failed report (wired in WirePeerCallbacks before
            // ArmReceive) owns the teardown. A peer that connects and closes during the
            // setup window is a normal PeerConnected -> PeerDisconnected lifecycle — we
            // announce it and let that handler clean it up. The GetPeer guard below still
            // prevents announcing a peer that the handler has already removed.
            if (_peerManager.GetPeer(managedPeer.PeerId) == managedPeer)
                _peerManager.FirePeerConnected(managedPeer);
        }

        private void OnPeerDisconnectedWired(IManagedPeer managedPeer, DisconnectReason reason)
        {
            _sessionManager.RemovePeerFromSession(managedPeer.PeerId);
        }

        /// <summary>
        /// The server's own first look at every inbound packet, before the registry's handler for
        /// that type runs. Returning <c>true</c> means "this one is mine" and the registry handler is
        /// not called; the default returns <c>false</c> and everything flows to the handlers.
        /// </summary>
        /// <remarks>
        /// Runs on the pipeline's processing loop, single-threaded per pipeline: a long handler here
        /// delays every other peer's packets, which is the reason this is a hook and not a queue of
        /// application work. Answer from here with <see cref="EnqueueResponse"/>, and never block on
        /// the answer.
        /// </remarks>
        /// <param name="peerId">The peer the packet arrived from.</param>
        /// <param name="packet">The packet, already decoded and already off the wire's buffer.</param>
        protected virtual bool HandlePacket(Guid peerId, IPacket packet)
        {
            return false;
        }

        /// <summary>
        /// Puts a packet on the outbound path for one peer: it joins that peer's queue and leaves on
        /// the socket, in order, when its turn comes. Safe from any thread, including a packet
        /// handler on the processing loop.
        /// </summary>
        /// <remarks>
        /// Never throws and never blocks on the socket, and a packet it cannot deliver is reported
        /// through the pipeline's drop report rather than lost quietly — including the case where
        /// this is called after the peer went away, which is not an error at this scale but is a
        /// packet the application is entitled to know about.
        /// </remarks>
        /// <param name="peerId">The peer to send to. Unknown or gone peers are a drop report.</param>
        /// <param name="packet">The packet. The engine serializes it when it reaches the front of the
        /// queue, not here, so mutating it after this call is a race with the send.</param>
        protected void EnqueueResponse(Guid peerId, IPacket packet)
        {
            _pipeline.EnqueueSerialize(peerId, packet);
        }

        /// <summary>
        /// Stops the server: no more connections, every peer disconnected, the pipeline
        /// shut down.
        /// </summary>
        /// <remarks>
        /// Closing the listener is the FIRST act, and the ordering is the whole point.
        /// Unhooking the peer events first — which is what this used to do — left the
        /// socket accepting: every connection that arrived afterwards was completed into a
        /// peer nobody had asked for, on a server that had already stopped, and the port
        /// kept answering the phone until the process exited. <see cref="StopListening"/>
        /// is terminal for acceptance and aborts an accept that is already in flight; that
        /// aborted completion settles silently by the connector's design, so stopping is
        /// never reported as an accept failure.
        /// </remarks>
        public void Stop(DisconnectReason reason = DisconnectReason.None)
        {
            if (Interlocked.Exchange(ref _stopped, 1) == 1) return;

            _peerServer.StopListening();

            _peerServer.OnPeerConnected -= OnServerPeerConnected;
            _peerServer.OnAcceptFailed -= OnServerAcceptFailed;

            _peerManager.DisconnectAll(reason);

            // TryComplete: closing a queue that is already closed must not abort the rest of
            // Stop — the token cancellations and the pipeline stop below are what actually
            // come down the loops.
            _setupChannel.Writer.TryComplete();

            _setupCts.Cancel();

            _shutdownCts.Cancel();

            _pipeline.Stop();
        }

        /// <summary>
        /// The shutdown signal as a token, read the one way that cannot throw at a caller.
        /// </summary>
        /// <remarks>
        /// <c>CancellationTokenSource.Token</c> throws <see cref="ObjectDisposedException"/> once the
        /// source is disposed, and "did this come down" is a question hosts legitimately ask after
        /// teardown — a teardown that answers it with an exception is worse than one that hangs. The
        /// ordering that makes the substitute correct is the server's own: disposal stops the server
        /// before it disposes anything (<see cref="Stop"/> is the first act of
        /// <see cref="Dispose"/>), so a source that is already gone was cancelled on the way out, and
        /// an already-cancelled token is exactly the truth.
        /// </remarks>
        private CancellationToken ShutdownSignal
        {
            get
            {
                try
                {
                    return _shutdownCts.Token;
                }
                catch (ObjectDisposedException)
                {
                    return new CancellationToken(canceled: true);
                }
            }
        }

        /// <summary>
        /// Returns when the server stops, for a host whose shutdown shape is "wait for it" rather
        /// than "subscribe to something".
        /// </summary>
        /// <param name="cancellationToken">
        /// Abandons the WAIT, not the server. Cancelling it says "I stopped caring whether this is
        /// shut down", and the server keeps running until someone calls <see cref="Stop"/>; it is
        /// what a caller with its own lifetime uses so that waiting here cannot outlive the reason
        /// for waiting.
        /// </param>
        /// <returns>
        /// A task that completes when <see cref="Stop"/> runs. It throws
        /// <see cref="OperationCanceledException"/> only if <paramref name="cancellationToken"/> is
        /// cancelled — never because the server stopped, which is the outcome being waited for, not
        /// a failure of the wait.
        /// </returns>
        /// <remarks>
        /// <para>
        /// <b>Why this replaced a <c>WaitHandle</c>.</b> The previous member was
        /// <c>CancellationToken.WaitHandle</c> behind a property, and reading that property forces a
        /// real kernel wait handle into existence and keeps it for the life of the source: a handle
        /// paid for on a process that signals once. It also parked a thread to learn about it. A
        /// registration costs nothing until somebody waits, releases its kernel object the moment the
        /// wait ends, and hands the completion to a thread pool thread instead of a dedicated one.
        /// </para>
        /// <para>
        /// <b>A server that already stopped completes immediately.</b> "Did this come down" is a
        /// question hosts ask during teardown, and answering it by timing out on a door that is
        /// already open is how a shutdown sequence ends up waiting for something that will never
        /// happen again. Disposal counts as stopped, because <see cref="Dispose"/> stops.
        /// </para>
        /// <para>
        /// Every waiter is served: this is a broadcast, not a claim, so N hosts waiting on one server
        /// all return from one <see cref="Stop"/>.
        /// </para>
        /// </remarks>
        public Task WaitForShutdownAsync(CancellationToken cancellationToken = default)
        {
            var token = ShutdownSignal;

            // Already stopped (or disposed, which stops): nothing to wait at.
            if (token.IsCancellationRequested)
                return Task.CompletedTask;

            // RunContinuationsAsynchronously is not a style choice here: the finally below disposes
            // these registrations, and disposing a registration waits for its callback to finish, so a
            // continuation that ran inline inside the callback would be waiting for itself.
            var signal = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            // No try/catch around the registration, and none is needed: the only way this source dies
            // is through Dispose, which stops the server first, so a wait racing a teardown either
            // sees the cancellation above or registers against an already-cancelled token — which
            // invokes the callback synchronously inside Register and settles the wait right there.
            CancellationTokenRegistration shutdownRegistration = token.Register(
                state => ((TaskCompletionSource<bool>)state!).TrySetResult(true),
                signal,
                useSynchronizationContext: false);

            // The caller's own token gets its own registration on the same source, so cancelling it
            // cancels THIS wait and nothing else: the shutdown signal stays unwired to anything the
            // caller owns, and the server is not touched by a caller giving up on it.
            var callerRegistration = default(CancellationTokenRegistration);
            if (cancellationToken.CanBeCanceled)
            {
                try
                {
                    callerRegistration = cancellationToken.Register(
                        state => ((TaskCompletionSource<bool>)state!).TrySetCanceled(),
                        signal,
                        useSynchronizationContext: false);
                }
                catch (ObjectDisposedException)
                {
                    // The caller's token source is already gone, which means that token is cancelled:
                    // the wait is over before it started.
                    shutdownRegistration.Dispose();
                    return Task.FromCanceled(cancellationToken);
                }
            }

            return AwaitAndUnregisterAsync(signal, shutdownRegistration, callerRegistration);

            static async Task AwaitAndUnregisterAsync(
                TaskCompletionSource<bool> source,
                CancellationTokenRegistration shutdownRegistration,
                CancellationTokenRegistration callerRegistration)
            {
                try
                {
                    await source.Task.ConfigureAwait(false);
                }
                finally
                {
                    // Released when the WAIT ends, not when the server is disposed: a host that waits
                    // and leaves would otherwise pin a callback in the source's list for the life of
                    // the process. A default registration (no caller token) disposes as a no-op.
                    shutdownRegistration.Dispose();
                    callerRegistration.Dispose();
                }
            }
        }

        private void WirePeerCallbacks(DuneManagedPeer managedPeer)
        {
            var peer = managedPeer.Peer;
            var transport = peer.Connection.Transport;

            Action<ITransport, Segment> onPacketReceived = (t, segment) =>
            {
                if (managedPeer.IsConnected)
                {
                    managedPeer.ArmReceive();
                    _pipeline.EnqueueDeserialize(managedPeer.PeerId, segment);
                }
                else
                {
                    segment.Release();
                }
            };
            transport.OnPacketReceived += onPacketReceived;

            // The transport's receive-failed report is what tells us the peer is
            // gone: the transient reasons (no buffer / read already in flight)
            // restart the read, and the fatal ones — socket death or a remote
            // protocol violation that destroyed the framing — tear the peer down.
            // The declaration is separate from the assignment (and pre-initialized):
            // the lambda unsubscribes itself, which the definite-assignment rules only
            // allow once the variable has a value.
            Action<ITransport, TransportError> onReceiveFailed = null!;
            onReceiveFailed = (t, error) =>
            {
                if (DuneManagedPeer.IsRecoverableReceiveError(error))
                {
                    if (managedPeer.IsConnected)
                        managedPeer.ArmReceive();
                }

                // Everything else was already handled by the restart branch above; what is
                // left means this connection can never deliver again (see IsFatalReceiveError),
                // so the peer's end is the peer manager's to announce. For a disposed transport
                // the teardown has already happened, and the DisconnectPeer below is a no-op.
                if (!DuneManagedPeer.IsFatalReceiveError(error))
                    return;

                transport.OnPacketReceived -= onPacketReceived;
                transport.OnPacketReceiveFailed -= onReceiveFailed;

                _peerManager.DisconnectPeer(managedPeer.PeerId, DuneManagedPeer.ReasonForReceiveFailure(error));
            };
            transport.OnPacketReceiveFailed += onReceiveFailed;
        }

        /// <summary>
        /// Opens the listener and hands the accept pump its one permission, in that order — the
        /// ordering being the whole point, since a permission granted before anything is listening can
        /// be spent on an accept the connector refuses silently, and the pump then sleeps forever
        /// with no error anywhere to find.
        /// </summary>
        /// <remarks>
        /// Requires <see cref="StartPipeline"/> to have run: accepted peers have somewhere to be read
        /// from, and without the wiring loop there is nobody. Terminal in the same direction as
        /// <see cref="StopListening"/> — accepting again after stopping means a new server.
        /// </remarks>
        /// <param name="address">The address to bind.</param>
        /// <param name="port">The port to bind.</param>
        /// <param name="error">
        /// <see cref="SocketError.Success"/> when the listener opened. Otherwise the connector's own
        /// reason, or <see cref="SocketError.SocketError"/> for "the pipeline was not started", which
        /// is the same shape the connector uses for a state refusal so that one handler can cover
        /// both.
        /// </param>
        public bool TryStartListening(string address, int port, out SocketError error)
        {
            // Listening requires a started pipeline: accepted peers go to the setup
            // channel, and without the setup loop there is no one to read it. The
            // catch-all SocketError is the same signal the connector uses for state
            // rejections.
            if (Volatile.Read(ref _setupTask) == null)
            {
                error = SocketError.SocketError;
                return false;
            }
            if (!_peerServer.TryStartListening(address, port, out error))
                return false;

            // The listener exists now: give the accept pump its token. Ordering is the
            // whole point — a token released before the listener opens can be spent on a
            // silently refused accept and lost forever (see DuneServerPipeline.ArmAccept).
            _pipeline.ArmAccept();
            return true;
        }

        /// <summary>
        /// Stops accepting new connections. TERMINAL for acceptance: the underlying
        /// listener cannot restart on this server instance (accepting again means a
        /// new server), and an accept armed at the moment of the stop is closed
        /// unowned without an AcceptFailed report — the accept pump's single token
        /// ends with the listener. Existing connections keep serving.
        /// </summary>
        public void StopListening() => _peerServer.StopListening();

        /// <summary>
        /// Starts the four pipeline loops and the wiring loop. Required before
        /// <see cref="TryStartListening"/>, once per instance, and the two claims are atomic: two
        /// threads calling this start one pair of loops, not two over a queue that promises a single
        /// reader.
        /// </summary>
        public void StartPipeline()
        {
            // Once-only, and CLAIMED rather than tested: deciding from _setupTask would let two
            // threads both see null — that field is written last, after the decision — and both
            // start a setup loop over a channel that declares a single reader. The claim is the
            // decision; the volatile write below stays for the readers on the accept-completion
            // thread, who are told to wait for that task. A restarted server is a new instance.
            if (Interlocked.Exchange(ref _pipelineStarted, 1) != 0) return;
            try
            {
                _pipeline.Start(_peerServer);
                // No token at the Run level: the sync Dispose waits on this task with
                // _setupTask.Wait(), and a token cancelled before the task starts would make
                // Wait throw TaskCanceledException mid-teardown. The loop observes its own
                // token (cancelled by Stop) and always terminates.
                Volatile.Write(ref _setupTask, StartSetupLoop());
            }
            catch
            {
                // A start that threw never happened. Giving the claim back keeps a retry honest,
                // instead of leaving a server that can never start and says so only by doing nothing.
                Volatile.Write(ref _pipelineStarted, 0);
                throw;
            }
        }

        /// <summary>
        /// Starts the wiring loop under a guard that turns an escaping fault into one report and a
        /// COMPLETED task.
        /// </summary>
        /// <remarks>
        /// <see cref="Dispose"/> is the only thing that ever waits on this task, and it waits
        /// synchronously: a fault left on it would either throw in the middle of a teardown — before
        /// the listener, the peer manager and the pipeline had been disposed — or, on the paths that
        /// do not wait, reach the host as an unobserved task exception. Same reasoning as
        /// DuneServerPipeline.StartLoop. The loop's own accepted-but-never-wired drain runs on the
        /// way out, so a fault reports through the pipeline's error sink like any other failure.
        /// </remarks>
        private Task StartSetupLoop()
        {
            return Task.Run(async () =>
            {
                try
                {
                    await SetupRunLoop(_setupCts.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                }
                catch (Exception ex)
                {
                    ReportWiringFailure(Guid.Empty, ex);
                }
            });
        }

        /// <summary>Ends one peer by id: out of the peer set, out of its session, with
        /// <see cref="IPeerManager.PeerDisconnected"/> fired and the reason the caller chose. An
        /// unknown id does nothing, because at this scale the peer may already have left.</summary>
        public void DisconnectPeer(Guid peerId, DisconnectReason reason) => _peerManager.DisconnectPeer(peerId, reason);

        // ---- Session facades ------------------------------------------------------------------
        // Each one forwards to SessionManager, and they exist because the server is the one object an
        // application holds from start to shutdown: making it reach for a second object to move a peer
        // after a connect is a choice to make the common path longer than the rare one. Nothing here
        // keeps a copy of anything, so there is no second source of truth to drift — read the
        // ISessionManager documentation for the rules, which are the same rules these follow.

        public ISession Create(string name) => _sessionManager.Create(name);

        /// <summary>Ends a session, unmapping its peers first. See
        /// <see cref="ISessionManager.Destroy"/>.</summary>
        public void Destroy(Guid sessionId) => _sessionManager.Destroy(sessionId);

        /// <summary>Places a peer in a session, taking it out of whichever one held it — a move, and
        /// <see cref="ISessionManager.MovePeer"/> exactly as much as <see cref="MovePeer"/> is.</summary>
        public void AddPeerToSession(Guid peerId, Guid sessionId) => _sessionManager.AddPeerToSession(peerId, sessionId);

        /// <summary>Unmaps a peer without disconnecting it. See
        /// <see cref="ISessionManager.RemovePeerFromSession"/>.</summary>
        public void RemovePeerFromSession(Guid peerId) => _sessionManager.RemovePeerFromSession(peerId);

        /// <summary>The other name for <see cref="AddPeerToSession"/>. Same door, same rules, same
        /// <see cref="ISessionManager.PeerMoved"/>.</summary>
        public void MovePeer(Guid peerId, Guid newSessionId) => _sessionManager.MovePeer(peerId, newSessionId);

        /// <summary>The session a peer is in, or <c>null</c> if it is in none.</summary>
        public ISession? GetSessionForPeer(Guid peerId) => _sessionManager.GetSessionForPeer(peerId);

        /// <summary>The session with this id, or <c>null</c> if it never existed or has been
        /// destroyed.</summary>
        public ISession? GetSession(Guid sessionId) => _sessionManager.GetSession(sessionId);

        /// <summary>
        /// Comes down without waiting for anything that is still running: the loops are told to
        /// stop, the resources this owns are released, and the method returns whether or not a
        /// stage cooperated.
        /// </summary>
        /// <remarks>
        /// Nothing here throws, and nothing here strands the rest: every step is contained the way
        /// <see cref="DisposeAsync"/>'s are, because a listener whose <c>Dispose</c> threw used to
        /// take the peer manager, the session manager, the pipeline and both token sources down with
        /// it — and the throw itself was lost. The wait on the wiring loop has the same containment:
        /// <c>Wait</c> rethrows, and the exception of a loop that died is news for the error sink,
        /// not a reason to stop shutting down. (Since the loop runs inside
        /// <see cref="StartSetupLoop"/>'s guard there is no fault left for it to rethrow; the
        /// containment stays so this path does not depend on that detail three files away.)
        /// </remarks>
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;

            Stop();

            var setupTask = Volatile.Read(ref _setupTask);
            if (setupTask != null)
            {
                try
                {
                    setupTask.Wait();
                }
                catch (OperationCanceledException)
                {
                }
                catch (Exception ex)
                {
                    ReportTeardownFailure("SetupLoop", ex);
                }
            }

            ReleaseOwnedResources();
        }

        /// <summary>
        /// The application's teardown: <see cref="Stop"/> with the caller's reason — so every peer is
        /// told why the server went away — then waits for the loops and releases everything owned.
        /// </summary>
        /// <remarks>
        /// The <see cref="IAsyncDisposable"/> implementation is the parameterless form, which uses
        /// <see cref="DisconnectReason.None"/>; this overload is the one to call directly when the
        /// reason matters, because a shutdown that arrives at a peer as "the connection went away" is
        /// indistinguishable from a crash. Never throws: a stage that fails to come down is reported
        /// through the pipeline's error sink and the rest still comes down.
        /// </remarks>
        public async ValueTask DisposeAsync(DisconnectReason reason = DisconnectReason.None)
        {
            await DisposeAllAsync(reason).ConfigureAwait(false);
        }

        async ValueTask IAsyncDisposable.DisposeAsync()
        {
            await DisposeAllAsync(DisconnectReason.None).ConfigureAwait(false);
        }

        async ValueTask DisposeAllAsync(DisconnectReason reason)
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;

            Stop(reason);

            // Teardown is best-effort and always continues: one stage refusing to shut
            // down must not strand the rest of the server's resources. What it must not do
            // is lose the reason. Cancellation is the expected ending of every loop here,
            // so it is the one case that is genuinely silence; anything else means a stage
            // threw while shutting down, and that goes to the error sink instead of into a
            // void — otherwise the only evidence that a pipeline loop died is a server that
            // quietly stopped answering.
            try
            {
                await _pipeline.StopAsync().ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }
            catch (Exception ex)
            {
                ReportTeardownFailure("Pipeline.StopAsync", ex);
            }

            var setupTask = Volatile.Read(ref _setupTask);
            if (setupTask != null)
            {
                try
                {
                    await setupTask.ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                }
                catch (Exception ex)
                {
                    ReportTeardownFailure("SetupLoop", ex);
                }
            }

            ReleaseOwnedResources();
        }

        /// <summary>
        /// Releases everything the server owns, in one order, with every step contained — the list
        /// the synchronous and the asynchronous teardown both run, so the two cannot drift into
        /// releasing different things.
        /// </summary>
        private void ReleaseOwnedResources()
        {
            DisposeQuietly("PeerServer", () => _peerServer.Dispose());
            DisposeQuietly("PeerManager", () => _peerManager.Dispose());
            DisposeQuietly("SessionManager", () => _sessionManager.Dispose());
            DisposeQuietly("Pipeline", () => _pipeline.Dispose());
            DisposeQuietly("ShutdownCts", () => _shutdownCts.Dispose());
            DisposeQuietly("SetupCts", () => _setupCts.Dispose());
        }

        /// <summary>
        /// Runs one teardown step to completion no matter what it throws, and reports the
        /// throw if there was one. Disposal must never be the reason the remaining
        /// resources went undisposed, and never the reason a bug went unseen.
        /// </summary>
        private void DisposeQuietly(string what, Action dispose)
        {
            try
            {
                dispose();
            }
            catch (Exception ex)
            {
                ReportTeardownFailure(what + ".Dispose", ex);
            }
        }

        private void ReportTeardownFailure(string what, Exception ex)
            => _pipeline.ErrorSink?.Invoke(what, Guid.Empty, ex);

        /// <summary>
        /// Reports a peer whose setup threw, naming the peer that could not be wired.
        /// </summary>
        private void ReportWiringFailure(Guid peerId, Exception ex)
            => _pipeline.ErrorSink?.Invoke("SetupPeer", peerId, ex);
    }
}