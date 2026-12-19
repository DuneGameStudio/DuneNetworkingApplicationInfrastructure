using System;
using System.Collections.Generic;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using DuneApplication.Peer.Interfaces;
using DuneApplication.Pipeline;
using DuneApplication.Session.Interfaces;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer;
using DunePresentation.Peer.Interfaces;
using DuneTransport.BufferManager;

namespace DuneServer
{
    /// <summary>
    /// The server's traffic path: four loops — accepting, decoding, running the application's
    /// logic, encoding and sending — joined by bounded queues, so a slow peer or a slow handler
    /// cannot occupy the accept path.
    /// </summary>
    /// <remarks>
    /// <para>
    /// One instance lives as long as the server it serves, unlike the client's pipeline, which is
    /// restarted per connection. Each stage is written in its own file as an extension of this
    /// partial class; this file holds the queues, the loops' lifetime, and the reports.
    /// </para>
    /// <para>
    /// Every queue is written non-blockingly and read by exactly one loop, and a queue that
    /// refuses a packet says so out loud — traffic that vanishes quietly is the one failure an
    /// application cannot notice for itself.
    /// </para>
    /// </remarks>
    public partial class DuneServerPipeline : IDisposable
    {
        // The queues carry named fields rather than bare Item1/Item2/Item3: every stage that
        // reads one is in a different file from the code that wrote it, and a queue whose payload
        // reads as (peerId, segment) is a queue nobody has to memorise.
        private readonly Channel<(Guid PeerId, Segment Segment)> _deserializeChannel;
        private readonly Channel<(Guid PeerId, IPacket Packet, Action<IPacket> Handler)> _processChannel;
        private readonly Channel<(Guid PeerId, IPacket Packet)> _serializeChannel;

        private readonly IPeerManager _peerManager;
        private readonly ISessionManager _sessionManager;
        private readonly ISession _defaultSession;
        private readonly CancellationTokenSource _pipelineShutdownCts = new CancellationTokenSource();
        private readonly Task[] _pipelineTasks = new Task[4];
        private int _disposed;
        private int _stopRequested;
        private int _started;

        private readonly Func<Guid, IPacket, bool>? _packetHandler;

        /// <summary>
        /// Raised for every packet lost on its way through these stages, with the reason. Losses
        /// noticed elsewhere reach the same event through <see cref="ReportDrop"/>, so a consumer
        /// watching this one sees all of them.
        /// </summary>
        public event Action<PacketDropInfo>? PacketDropped;

        /// <summary>
        /// Entry point for a drop this pipeline did not observe itself — a packet the send engine
        /// discarded, or anything else that lost traffic belonging to this pipeline's connections.
        /// Every drop reaches the application through one event, whichever component noticed it, so
        /// a consumer counting or alerting on <see cref="PacketDropped"/> sees the whole picture
        /// rather than the part that happened to flow through these loops.
        /// </summary>
        public void ReportDrop(PacketDropInfo info) => RaisePacketDropped(info);

        // Reporting is the client pipeline's shape too — both live in PipelineReports so a
        // dropped packet means the same thing whichever half of the application it came from.
        private void RaisePacketDropped(PacketDropInfo info) => PipelineReports.Raise(PacketDropped, info);

        private readonly SemaphoreSlim _acceptSemaphore = new SemaphoreSlim(0, 1);
        private PeerServer? _peerServer;
        private Action<IPeer>? _onPeerServerConnected;
        private Action<SocketError>? _onAcceptFailed;

        private const int ConnectionTaskIndex = 0;
        private const int InboundTaskIndex = 1;
        private const int OutboundTaskIndex = 2;
        private const int ProcessingTaskIndex = 3;

        /// <summary>
        /// Builds the pipeline and its three queues. Everything the loops share is created here,
        /// which is why starting a second set of loops over the same queues is refused rather
        /// than supported.
        /// </summary>
        /// <param name="peerManager">Keeps track of the live peers, and ends those that misbehave.</param>
        /// <param name="sessionManager">Decides which session a peer belongs to.</param>
        /// <param name="defaultSession">Where a peer goes until the session manager says otherwise.</param>
        /// <param name="packetHandler">
        /// A look at every decoded packet before that packet's own handler runs, told which peer it
        /// came from. Returning <c>true</c> claims the packet and the registered handler is not
        /// invoked; returning <c>false</c> passes it on. Runs on the processing loop.
        /// </param>
        /// <param name="deserializeCapacity">How many received buffers wait for the decode loop.</param>
        /// <param name="processCapacity">How many decoded packets wait for the application's logic.</param>
        /// <param name="serializeCapacity">How many replies wait for the send loop.</param>
        public DuneServerPipeline(
            IPeerManager peerManager,
            ISessionManager sessionManager,
            ISession defaultSession,
            Func<Guid, IPacket, bool>? packetHandler = null,
            int deserializeCapacity = 1024,
            int processCapacity = 1024,
            int serializeCapacity = 1024)
        {
            if (deserializeCapacity < 1) throw new ArgumentOutOfRangeException(nameof(deserializeCapacity));
            if (processCapacity < 1) throw new ArgumentOutOfRangeException(nameof(processCapacity));
            if (serializeCapacity < 1) throw new ArgumentOutOfRangeException(nameof(serializeCapacity));

            _peerManager = peerManager ?? throw new ArgumentNullException(nameof(peerManager));
            _sessionManager = sessionManager ?? throw new ArgumentNullException(nameof(sessionManager));
            _defaultSession = defaultSession ?? throw new ArgumentNullException(nameof(defaultSession));
            _packetHandler = packetHandler;

            _deserializeChannel = Channel.CreateBounded<(Guid PeerId, Segment Segment)>(new BoundedChannelOptions(deserializeCapacity)
            { SingleReader = true, SingleWriter = false, FullMode = BoundedChannelFullMode.Wait });
            _processChannel = Channel.CreateBounded<(Guid PeerId, IPacket Packet, Action<IPacket> Handler)>(new BoundedChannelOptions(processCapacity)
            { SingleReader = true, SingleWriter = false, FullMode = BoundedChannelFullMode.Wait });
            _serializeChannel = Channel.CreateBounded<(Guid PeerId, IPacket Packet)>(new BoundedChannelOptions(serializeCapacity)
            { SingleReader = true, SingleWriter = false, FullMode = BoundedChannelFullMode.Wait });
        }

        /// <summary>
        /// Hands a received buffer to the decode loop without blocking, from the thread that
        /// received it.
        /// </summary>
        /// <remarks>
        /// Ownership is settled here and never revisited: a buffer the queue takes belongs to the
        /// decode loop from then on, and one it refuses goes back to the pool on this thread and
        /// is reported.
        /// </remarks>
        public void EnqueueDeserialize(Guid peerId, Segment segment)
        {
            if (!_deserializeChannel.Writer.TryWrite((peerId, segment)))
            {
                segment.Release();
                RaisePacketDropped(new PacketDropInfo(peerId, null, PacketDropDirection.Inbound,
                    PipelineReports.ReasonForRefusal(Volatile.Read(ref _stopRequested) != 0
                        || Volatile.Read(ref _disposed) != 0)));
            }
        }

        /// <summary>
        /// Queues a packet for the outbound stage without ever blocking.
        /// </summary>
        /// <returns>
        /// <c>true</c> when the packet was accepted into the queue; <c>false</c> when it was
        /// refused (queue full, or the pipeline is stopping) — and a refusal is also
        /// reported on <see cref="PacketDropped"/>, because a silently dropped reply is
        /// invisible to the application that asked for it.
        /// </returns>
        /// <remarks>
        /// Non-blocking by contract: callers may be pipeline threads (the processing task
        /// answers packets; drop and error callbacks run on the outbound task), and a
        /// blocking write there would stall — or deadlock — the pipeline that is trying to
        /// drain the very queue being written to.
        /// </remarks>
        public bool EnqueueSerialize(Guid peerId, IPacket packet)
        {
            if (_serializeChannel.Writer.TryWrite((peerId, packet)))
                return true;

            RaisePacketDropped(new PacketDropInfo(peerId, packet, PacketDropDirection.Outbound,
                PipelineReports.ReasonForRefusal(Volatile.Read(ref _stopRequested) != 0
                    || Volatile.Read(ref _disposed) != 0)));
            return false;
        }

        /// <summary>
        /// Starts the four loops and attaches the pipeline to a listener.
        /// </summary>
        /// <remarks>
        /// Once only, and a second call does nothing rather than restarting: the queues and the
        /// shutdown token are constructor state, and a second set of loops would put two readers
        /// on queues that promise one. A server that is started again builds a fresh pipeline.
        /// </remarks>
        public void Start(PeerServer peerServer)
        {
            if (peerServer == null) throw new ArgumentNullException(nameof(peerServer));

            // Once-only: the channels and the CTS are created in the constructor and are
            // shared by everything this pipeline runs. Calling Start again would spawn a
            // second set of four loops reading the same SingleReader channels — a contract
            // violation. A restarted server is a new instance (same policy as
            // DuneServer.StartPipeline).
            //
            // The claim comes before ANYTHING is written, the listener field included: a refused
            // Start has to leave the pipeline exactly as it found it. Assigning _peerServer first
            // meant a second Start with a different PeerServer re-pointed the field at a listener
            // its loops were never attached to, so Stop() detached handlers from a listener that had
            // never fed this pipeline while the one that had stayed hooked to it.
            if (Interlocked.Exchange(ref _started, 1) == 1) return;

            _peerServer = peerServer;
            var token = _pipelineShutdownCts.Token;

            _onPeerServerConnected = (p) => ConnectionStage.OnPeerServerConnected(this);
            _onAcceptFailed = (e) => ConnectionStage.OnPeerServerAcceptFailed(this);
            _peerServer.OnPeerConnected += _onPeerServerConnected;
            _peerServer.OnAcceptFailed += _onAcceptFailed;

            // The accept token is deliberately NOT released here: an accept armed before
            // a listener exists is silently refused by the connector (the Try* contract —
            // synchronous state rejections carry no event), and a refused accept consumes
            // the token with no completion left to return it — the pump would sleep
            // forever. ArmAccept() hands out the token when DuneServer's listener opens.

            // No token at the Run level: a token cancelled before a task starts yields an
            // already-Canceled task that never runs, and the drain at the end of each loop
            // must always run to release queued segments. Each loop observes its own
            // token at its awaits.
            _pipelineTasks[ConnectionTaskIndex] =
                StartLoop(() => ConnectionStage.RunLoop(this, _peerServer, token), "ConnectionLoop");

            _pipelineTasks[InboundTaskIndex] =
                StartLoop(() => SerializationStage.InboundLoop(this, token), "InboundLoop");

            _pipelineTasks[OutboundTaskIndex] =
                StartLoop(() => SerializationStage.OutboundLoop(this, token), "OutboundLoop");

            _pipelineTasks[ProcessingTaskIndex] =
                StartLoop(() => ProcessingStage.RunLoop(this, token), "ProcessingLoop");
        }

        /// <summary>
        /// Starts one pipeline loop under a guard that turns anything escaping it into exactly one
        /// report through <see cref="ErrorSink"/>, on a task that then ends COMPLETED.
        /// </summary>
        /// <remarks>
        /// A faulted loop task is not a silent failure, it is a failure delivered sideways: whoever
        /// owns the task has to observe it, and the teardown paths that never wait for the loops —
        /// <see cref="Dispose"/> alone never does — would hand the exception to the host process from
        /// a finalizer as an unobserved task exception, where no code of theirs can catch it and no
        /// report of ours ever mentions it. Reporting here is the only way a fault that happens
        /// outside the caller's frame reaches the caller at all. Nothing is lost by not faulting the
        /// task: each loop releases what it holds in its own <c>finally</c>, which the exception
        /// unwinds through on its way to this guard, and <see cref="StopAsync"/> still waits for
        /// every loop either way.
        /// </remarks>
        private Task StartLoop(Func<Task> body, string stage)
        {
            return Task.Run(async () =>
            {
                try
                {
                    await body().ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    // Cancelling the shared token is how Stop works, so a loop caught mid-await by
                    // it ends this way. An ending, not a fault.
                }
                catch (Exception ex)
                {
                    LogPipelineError(stage, Guid.Empty, ex);
                }
            });
        }


        /// <summary>
        /// Comes down: cancels the loops' token, detaches from the listener, and closes the
        /// queues so each loop drains and exits. Idempotent.
        /// </summary>
        /// <remarks>
        /// Only requests the stop; <see cref="StopAsync"/> waits for the loops. The queues are
        /// closed rather than abandoned so each loop's drain releases the buffers still queued in
        /// it — a caller that does not wait still cannot strand pooled memory.
        /// </remarks>
        public void Stop()
        {
            if (Interlocked.Exchange(ref _stopRequested, 1) != 0) return;

            _pipelineShutdownCts.Cancel();

            if (_peerServer != null)
            {
                // No null guards needed: detaching a delegate that was never assigned is a no-op,
                // and both fields are only ever written in Start.
                _peerServer.OnPeerConnected -= _onPeerServerConnected;
                _peerServer.OnAcceptFailed -= _onAcceptFailed;
            }

            // TryComplete, not Complete: the no-argument Complete THROWS on a queue that is already
            // closed, which would abandon the two queues after it — their loops would never see the
            // close, and a caller waiting in StopAsync would wait forever on a pipeline that had
            // asked them to stop. Trying each one makes the stop independent of how many of these
            // queues were already finished, exactly as the client pipeline's CompleteChannel does.
            _serializeChannel.Writer.TryComplete();
            _processChannel.Writer.TryComplete();
            _deserializeChannel.Writer.TryComplete();
        }

        /// <summary>
        /// <see cref="Stop"/>, then waits for all four loops, so that on return nothing of this
        /// pipeline is still running and its buffers are back in the pool.
        /// </summary>
        public async Task StopAsync()
        {
            Stop();

            try
            {
                // Only the loops that exist: a pipeline stopped before Start has none, and
                // WhenAll takes an exception from a null entry rather than waiting for nothing.
                var activeTasks = new List<Task>(4);
                foreach (var t in _pipelineTasks)
                {
                    if (t != null) activeTasks.Add(t);
                }
                await Task.WhenAll(activeTasks).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }
        }

        /// <summary>Stops the pipeline and marks it dead.</summary>
        /// <remarks>
        /// The shutdown source is cancelled, never disposed: the synchronous Dispose does not
        /// wait for the four loops, and a disposed source under a loop still observing its token
        /// throws where a cancelled one only stops it. Nothing here forces that source's wait
        /// handle into existence, so leaving it undisposed costs its own memory and nothing else.
        /// </remarks>
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
            Stop();
        }

        /// <summary>
        /// Gives the accept pump permission to issue its next accept.
        /// </summary>
        /// <remarks>
        /// Called once the listener is actually open, and ordering is the whole point: an
        /// accept armed against a listener that does not exist yet is refused silently by
        /// the connector (a synchronous state rejection carries no event under the Try*
        /// contract), and a refused accept spends the token with no completion left to
        /// return it — the pump would then sleep forever and the server would stop
        /// answering the phone with no error anywhere. Idempotent: one pump, one token.
        /// </remarks>
        public void ArmAccept()
        {
            if (_acceptSemaphore.CurrentCount != 0) return;

            // The line above skips the common case — a permission already out of the semaphore and
            // in the pump's hands — without touching it. The grant below can still race: two
            // listeners opened close enough together can both read an empty semaphore, and on a
            // one-permit semaphore the second Release() throws SemaphoreFullException at its caller,
            // which on the server's path is the accept-completion thread. A permission already
            // granted needs no second grant, so the already-permitted race resolves as the no-op the
            // contract promises, and the semaphore stays the one source of truth for who holds the
            // token.
            try { _acceptSemaphore.Release(); }
            catch (SemaphoreFullException) { }
        }

        /// <summary>
        /// Hands a peer the pipeline's shutdown token. The token is what lets the peer's own
        /// send loop notice that the pipeline is going away and drain its queue — the same
        /// rule the client pipeline follows for a generation — so a stop never leaves leased
        /// segments parked behind a queue nobody will read again.
        /// </summary>
        public void WirePeer(IManagedPeer managed) => managed.ConfigurePipeline(_pipelineShutdownCts.Token);

        /// <summary>
        /// Where exceptions the stages caught are announced: the stage that caught it, the peer it
        /// belonged to, and the exception. An observer that throws is contained.
        /// </summary>
        public Action<string, Guid, Exception>? ErrorSink { get; set; }

        private void LogPipelineError(string stage, Guid peerId, Exception ex) => PipelineReports.Log(ErrorSink, stage, peerId, ex);
    }
}