using System;
using System.Collections.Generic;
using System.Linq;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneApplication.RequestResponse;
using DuneApplication.RequestResponse.Interfaces;
using DuneApplication.Session.Interfaces;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer;
using DunePresentation.Peer.Interfaces;
using DuneTransport.BufferManager;

using DuneTransport.Transport;
using DuneTransport.Transport.Interface;

namespace DuneServer
{
    /// <summary>
    /// Server pipeline with callback-chained send/receive and a wake-on-demand supervisor.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Stages:
    /// <list type="bullet">
    ///   <item><b>Thread 0 (Connection):</b> semaphore-gated accept loop (unchanged).</item>
    ///   <item><b>Receive (no dedicated thread):</b> SAEA callback-chained per peer. The
    ///   transport's <c>OnPacketReceived</c> handler enqueues the segment to the Deserialize
    ///   channel and re-arms receive immediately. A recoverable failure stops the loop; the
    ///   supervisor re-arms the peer on demand.</item>
    ///   <item><b>Thread 1 (Serialization):</b> inbound decrypt/deserialize → Process channel;
    ///   outbound serialize/encrypt → per-peer send queue (<c>DuneManagedPeer.EnqueueSend</c>).</item>
    ///   <item><b>Thread 2 (Processing):</b> business logic + correlator dispatch + timeout sweeps.</item>
    ///   <item><b>Send (no dedicated thread):</b> per-peer self-rearming loop on
    ///   <c>DuneManagedPeer</c>, started/stopped by the supervisor only when needed.</item>
    ///   <item><b>Supervisor (single, wake-on-demand):</b> arms receives and starts send loops
    ///   for peers whose loops are idle/stopped. Never polls.</item>
    /// </list>
    /// </para>
    /// <para>
    /// This eliminates the prior 50 ms receive polling, the per-peer/per-send <c>Task.Run</c>
    /// churn, and the global send thread's busy re-queue spin — while preserving per-peer send
    /// and receive ordering and the transport's single-flight contract.
    /// </para>
    /// </remarks>
    public partial class DuneServerPipeline : IDisposable
    {
        // ── Inter-stage channels ───────────────────────────────────────────

        private readonly Channel<ValueTuple<Guid, Segment>> _deserializeChannel;
        private readonly Channel<ValueTuple<Guid, IPacket, Action<IPacket>>> _processChannel;
        private readonly Channel<ValueTuple<Guid, IPacket>> _serializeChannel;

        // Supervisor work queue — wake-on-demand (never polls)
        private readonly Channel<SupervisorWork> _supervisorChannel;

        // ── Pipeline state ─────────────────────────────────────────────────

        private readonly IPeerManager _peerManager;
        private readonly ISessionManager _sessionManager;
        private readonly ISession _defaultSession;
        private readonly CancellationTokenSource _shutdownCts = new CancellationTokenSource();
        private readonly Task[] _pipelineTasks = new Task[4];
        private int _disposed;
        private int _stopRequested;

        // ── Per-peer request correlators ───────────────────────────────────

        private readonly DuneCorrelatorManager _correlatorManager;

        // ── Extension point for derived server classes ─────────────────────

        private readonly Func<Guid, IPacket, bool>? _packetHandler;

        // ── Connection thread accept coordination ──────────────────────────

        private readonly SemaphoreSlim _acceptSemaphore = new SemaphoreSlim(0, 1);
        private PeerServer? _peerServer;

        // ── Task slots ─────────────────────────────────────────────────────

        private const int ConnectionTaskIndex = 0;
        private const int SerializationTaskIndex = 1;
        private const int ProcessingTaskIndex = 2;
        private const int SupervisorTaskIndex = 3;

        // ── Shared types ───────────────────────────────────────────────────

        /// <summary>Work item posted to the supervisor channel.</summary>
        private readonly struct SupervisorWork
        {
            public SupervisorWork(Guid peerId, SupervisorWorkKind kind)
            {
                PeerId = peerId;
                Kind = kind;
            }

            public Guid PeerId { get; }
            public SupervisorWorkKind Kind { get; }
        }

        private enum SupervisorWorkKind
        {
            /// <summary>Arm (re-arm) a peer's receive loop.</summary>
            ReArmReceive
        }

        // ── Constructor ────────────────────────────────────────────────────

        /// <summary>
        /// Creates a new pipeline for the given server components.
        /// </summary>
        /// <param name="peerManager">Peer manager for tracking connected peers.</param>
        /// <param name="sessionManager">Session manager for session CRUD.</param>
        /// <param name="defaultSession">Default session for new connections.</param>
        /// <param name="packetHandler">Optional handler for derived server classes to intercept deserialized packets.</param>
        /// <param name="deserializeCapacity">Capacity of the inbound deserialize channel (default 1024).</param>
        /// <param name="processCapacity">Capacity of the process channel (default 1024).</param>
        /// <param name="serializeCapacity">Capacity of the outbound serialize channel (default 1024).</param>
        /// <param name="supervisorCapacity">Capacity of the supervisor channel (default 256).</param>
        public DuneServerPipeline(
            IPeerManager peerManager,
            ISessionManager sessionManager,
            ISession defaultSession,
            Func<Guid, IPacket, bool>? packetHandler = null,
            int deserializeCapacity = 1024,
            int processCapacity = 1024,
            int serializeCapacity = 1024,
            int supervisorCapacity = 256)
        {
            if (deserializeCapacity < 1) throw new ArgumentOutOfRangeException(nameof(deserializeCapacity));
            if (processCapacity < 1) throw new ArgumentOutOfRangeException(nameof(processCapacity));
            if (serializeCapacity < 1) throw new ArgumentOutOfRangeException(nameof(serializeCapacity));
            if (supervisorCapacity < 1) throw new ArgumentOutOfRangeException(nameof(supervisorCapacity));

            _peerManager = peerManager ?? throw new ArgumentNullException(nameof(peerManager));
            _sessionManager = sessionManager ?? throw new ArgumentNullException(nameof(sessionManager));
            _defaultSession = defaultSession ?? throw new ArgumentNullException(nameof(defaultSession));
            _packetHandler = packetHandler;

            _deserializeChannel = Channel.CreateBounded<ValueTuple<Guid, Segment>>(new BoundedChannelOptions(deserializeCapacity)
            { SingleReader = true, SingleWriter = false, FullMode = BoundedChannelFullMode.Wait });
            _processChannel = Channel.CreateBounded<ValueTuple<Guid, IPacket, Action<IPacket>>>(new BoundedChannelOptions(processCapacity)
            { SingleReader = true, SingleWriter = false, FullMode = BoundedChannelFullMode.Wait });
            _serializeChannel = Channel.CreateBounded<ValueTuple<Guid, IPacket>>(new BoundedChannelOptions(serializeCapacity)
            { SingleReader = true, SingleWriter = false, FullMode = BoundedChannelFullMode.Wait });

            _supervisorChannel = Channel.CreateBounded<SupervisorWork>(new BoundedChannelOptions(supervisorCapacity)
            { SingleReader = true, SingleWriter = false, FullMode = BoundedChannelFullMode.Wait });

            _correlatorManager = new DuneCorrelatorManager(
                _shutdownCts,
                _peerManager,
                EnqueueSerialize);
        }

        // ── Public enqueue API ─────────────────────────────────────────────

        /// <summary>
        /// Enqueues a received segment for deserialization. Called directly from the SAEA callback
        /// (wired in <c>DuneServer.WirePeerCallbacks</c>).
        /// </summary>
        public void EnqueueDeserialize(Guid peerId, Segment segment)
        {
            if (!_deserializeChannel.Writer.TryWrite(new ValueTuple<Guid, Segment>(peerId, segment)))
                segment.Release();  // Channel completed — release pooled segment
        }

        /// <summary>
        /// Enqueues a packet for serialization and sending. Called from processing thread or
        /// application logic. The Serialization stage serializes and routes the result into the
        /// per-peer send queue.
        /// </summary>
        public void EnqueueSerialize(Guid peerId, IPacket packet)
        {
            _serializeChannel.Writer.TryWrite(new ValueTuple<Guid, IPacket>(peerId, packet));
        }

        /// <summary>
        /// Signals the supervisor to (re)arm receive for a peer — used by <c>DuneServer</c> on
        /// connect (initial arm) and on recoverable receive failure.
        /// </summary>
        public void RequestReceiveArm(Guid peerId)
        {
            _supervisorChannel.Writer.TryWrite(new SupervisorWork(peerId, SupervisorWorkKind.ReArmReceive));
        }

        // ── Lifecycle ──────────────────────────────────────────────────────

        /// <summary>
        /// Starts the pipeline: connection accept loop, serialization, processing, and the
        /// wake-on-demand supervisor.
        /// </summary>
        /// <param name="peerServer">The PeerServer to accept connections from.</param>
        public void Start(PeerServer peerServer)
        {
            _peerServer = peerServer ?? throw new ArgumentNullException(nameof(peerServer));
            var token = _shutdownCts.Token;

            // Subscribe to accept events — callbacks signal the Connection thread via semaphore
            _peerServer.OnPeerConnected += (p) => ConnectionStage.OnPeerServerConnected(this);
            _peerServer.OnAcceptFailed += (e) => ConnectionStage.OnPeerServerAcceptFailed(this);

            // Prime the accept semaphore so the Connection thread's first iteration proceeds
            _acceptSemaphore.Release();

            // Task 0: Connection — semaphore-gated active accept loop
            _pipelineTasks[ConnectionTaskIndex] = Task.Run(
                async () => await ConnectionStage.RunLoop(this, _peerServer, token).ConfigureAwait(false), token);

            // Task 1: Serialization & Cryptography — decrypt/deserialize inbound, serialize/encrypt outbound
            _pipelineTasks[SerializationTaskIndex] = Task.Run(
                async () => await SerializationStage.RunLoop(this, token).ConfigureAwait(false), token);

            // Task 2: Processing — business logic, dispatches packets
            _pipelineTasks[ProcessingTaskIndex] = Task.Run(
                async () => await ProcessingStage.RunLoop(this, token).ConfigureAwait(false), token);

            // Task 3: Supervisor — wake-on-demand receiver arming + send-loop starting
            _pipelineTasks[SupervisorTaskIndex] = Task.Run(
                async () => await SupervisorStage.RunLoop(this, token).ConfigureAwait(false), token);
        }

        /// <summary>
        /// Performs all synchronous shutdown work: cancels the pipeline token, unwires event
        /// handlers, cleans up correlators, and completes channels. Pipeline tasks exit on their
        /// own when channels are completed and the token is cancelled. Idempotent.
        /// </summary>
        public void Stop()
        {
            if (Interlocked.Exchange(ref _stopRequested, 1) != 0) return;

            // Signal shutdown
            _shutdownCts.Cancel();

            // Unsubscribe from PeerServer events
            if (_peerServer != null)
            {
                _peerServer.OnPeerConnected -= (p) => ConnectionStage.OnPeerServerConnected(this);
                _peerServer.OnAcceptFailed -= (e) => ConnectionStage.OnPeerServerAcceptFailed(this);
            }

            // Clean up correlators — fail pending requests and dispose
            _correlatorManager.CleanupAll();

            // Complete producer channels so consumers drain and exit.
            _serializeChannel.Writer.Complete();
            _processChannel.Writer.Complete();
            _deserializeChannel.Writer.Complete();
            _supervisorChannel.Writer.Complete();
        }

        /// <summary>Stops the pipeline and waits for all pipeline tasks to finish draining.</summary>
        public async Task StopAsync()
        {
            Stop();

            // Wait for all tasks to finish draining
            try
            {
                var activeTasks = new System.Collections.Generic.List<Task>();
                foreach (var t in _pipelineTasks) if (t != null) activeTasks.Add(t);
                await Task.WhenAll(activeTasks).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // Expected on cancellation
            }
        }

        /// <inheritdoc />
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
            _shutdownCts.Cancel();
            _shutdownCts.Dispose();
        }

        // ── Correlator management (delegated to DuneCorrelatorManager) ────────

        /// <inheritdoc cref="DuneCorrelatorManager.WirePeer"/>
        public void WirePeer(IManagedPeer managed) =>
            _correlatorManager.WirePeer(managed);

        /// <inheritdoc cref="DuneCorrelatorManager.GetOrCreateCorrelator"/>
        public IRequestCorrelator? GetOrCreateCorrelator(Guid peerId) =>
            _correlatorManager.GetOrCreateCorrelator(peerId);

        /// <inheritdoc cref="DuneCorrelatorManager.RemoveCorrelator"/>
        public void RemoveCorrelator(Guid peerId) =>
            _correlatorManager.RemoveCorrelator(peerId);

        // ── Helpers ────────────────────────────────────────────────────────

        private void LogPipelineError(string method, Guid peerId, Exception ex)
        {
            // No-op: diagnostic writer removed
        }
    }
}