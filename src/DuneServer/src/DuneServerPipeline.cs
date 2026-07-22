using System;
using System.Diagnostics;
using System.Collections.Concurrent;
using System.Collections.Generic;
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
    public sealed class DuneServerPipeline : IDisposable
    {
        // Inter-stage channels
        private readonly Channel<ValueTuple<Guid, Segment>> _deserializeChannel;
        private readonly Channel<ValueTuple<Guid, IPacket, Action<IPacket>>> _processChannel;
        private readonly Channel<ValueTuple<Guid, IPacket>> _serializeChannel;

        // Supervisor work queue — wake-on-demand (never polls)
        private readonly Channel<SupervisorWork> _supervisorChannel;

        // Pipeline state
        private readonly DunePeerManager _peerManager;
        private readonly DuneSessionManager _sessionManager;
        private readonly ISession _defaultSession;
        private readonly CancellationTokenSource _shutdownCts = new CancellationTokenSource();
        private readonly Task[] _pipelineTasks = new Task[4];
        private int _disposed;

        // Per-peer request correlators
        private readonly ConcurrentDictionary<Guid, IRequestCorrelator> _correlators = new ConcurrentDictionary<Guid, IRequestCorrelator>();

        // Extension point for derived server classes
        private readonly Func<Guid, IPacket, bool>? _packetHandler;

        // Connection thread accept coordination — semaphore-gated active loop
        private readonly SemaphoreSlim _acceptSemaphore = new SemaphoreSlim(0, 1);
        private PeerServer? _peerServer;

        private void LogPipelineError(string method, Guid peerId, Exception ex)
        {
            Debug.WriteLine($"Pipeline error in {method}: peer {peerId}: {ex.Message}", "DuneServerPipeline");
        }

        // Task slots (no longer 5 — receive and send moved to per-peer callback-chained loops)
        private const int ConnectionTaskIndex = 0;
        private const int SerializationTaskIndex = 1;
        private const int ProcessingTaskIndex = 2;
        private const int SupervisorTaskIndex = 3;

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
            ReArmReceive,
            /// <summary>Start the peer's send loop if it's idle.</summary>
            StartSendLoop
        }

        /// <summary>
        /// Creates a new pipeline for the given server components.
        /// </summary>
        /// <param name="peerManager">Peer manager for tracking connected peers.</param>
        /// <param name="sessionManager">Session manager for session CRUD.</param>
        /// <param name="defaultSession">Default session for new connections.</param>
        /// <param name="packetHandler">Optional handler for derived server classes to intercept deserialized packets.</param>
        public DuneServerPipeline(
            DunePeerManager peerManager,
            DuneSessionManager sessionManager,
            ISession defaultSession,
            Func<Guid, IPacket, bool>? packetHandler = null)
        {
            _peerManager = peerManager ?? throw new ArgumentNullException(nameof(peerManager));
            _sessionManager = sessionManager ?? throw new ArgumentNullException(nameof(sessionManager));
            _defaultSession = defaultSession ?? throw new ArgumentNullException(nameof(defaultSession));
            _packetHandler = packetHandler;

            _deserializeChannel = Channel.CreateUnbounded<ValueTuple<Guid, Segment>>(new UnboundedChannelOptions() { SingleReader = true });
            _processChannel = Channel.CreateUnbounded<ValueTuple<Guid, IPacket, Action<IPacket>>>(new UnboundedChannelOptions() { SingleReader = true });
            _serializeChannel = Channel.CreateUnbounded<ValueTuple<Guid, IPacket>>(new UnboundedChannelOptions() { SingleReader = true });

            _supervisorChannel = Channel.CreateUnbounded<SupervisorWork>(new UnboundedChannelOptions() { SingleReader = true });
        }

        /// <summary>
        /// Enqueues a received segment for deserialization. Called directly from the SAEA callback
        /// (wired in <c>DuneServer.WirePeerCallbacks</c>).
        /// </summary>
        public void EnqueueDeserialize(Guid peerId, Segment segment)
        {
            _deserializeChannel.Writer.TryWrite(new ValueTuple<Guid, Segment>(peerId, segment));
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
            _peerServer.OnPeerConnected += OnPeerServerConnected;
            _peerServer.OnAcceptFailed += OnPeerServerAcceptFailed;

            // Prime the accept semaphore so the Connection thread's first iteration proceeds
            _acceptSemaphore.Release();

            // Task 0: Connection — semaphore-gated active accept loop
            _pipelineTasks[ConnectionTaskIndex] = Task.Run(() => ConnectionThreadLoop(_peerServer, token), token);

            // Task 1: Serialization & Cryptography — decrypt/deserialize inbound, serialize/encrypt outbound
            _pipelineTasks[SerializationTaskIndex] = Task.Run(() => SerializationThreadLoop(token), token);

            // Task 2: Processing — business logic, dispatches packets
            _pipelineTasks[ProcessingTaskIndex] = Task.Run(() => ProcessingThreadLoop(token), token);

            // Task 3: Supervisor — wake-on-demand receiver arming + send-loop starting
            _pipelineTasks[SupervisorTaskIndex] = Task.Run(() => SupervisorLoop(token), token);
        }

        /// <summary>Stops the pipeline gracefully.</summary>
        public async Task StopAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;

            // Signal shutdown
            _shutdownCts.Cancel();

            // Unsubscribe from PeerServer events
            if (_peerServer != null)
            {
                _peerServer.OnPeerConnected -= OnPeerServerConnected;
                _peerServer.OnAcceptFailed -= OnPeerServerAcceptFailed;
            }

            // Complete producer channels so consumers drain and exit.
            _serializeChannel.Writer.Complete();      // Processing stops producing outbound
            _processChannel.Writer.Complete();        // Serialization inbound stops
            _deserializeChannel.Writer.Complete();    // (receive callbacks may still enqueue during teardown)
            _supervisorChannel.Writer.Complete();     // Supervisor drain

            // Wait for all tasks to finish draining (filter out null tasks)
            var tasks = new List<Task>(_pipelineTasks.Length);
            foreach (var task in _pipelineTasks)
                if (task != null) tasks.Add(task);

            try
            {
                await Task.WhenAll(tasks);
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

        // ============================================================
        // Task 0: Connection
        // ============================================================
        /// <summary>
        /// Connection thread: semaphore-gated active accept loop.
        /// The thread owns the accept lifecycle — callbacks only signal via semaphore.
        /// </summary>
        private async Task ConnectionThreadLoop(PeerServer peerServer, CancellationToken token)
        {
            try
            {
                while (!token.IsCancellationRequested)
                {
                    // Wait for signal that it's safe to accept (initial prime or post-accept)
                    await _acceptSemaphore.WaitAsync(token);

                    try
                    {
                        peerServer.AcceptConnection();
                    }
                    catch
                    {
                        // Accept threw — release semaphore so we retry after a brief delay
                        _acceptSemaphore.Release();
                        await Task.Delay(10, token);
                    }
                }
            }
            catch (OperationCanceledException) { }
        }

        private void OnPeerServerConnected(IPeer peer) => _acceptSemaphore.Release();
        private void OnPeerServerAcceptFailed(SocketError error) => _acceptSemaphore.Release();

        // ============================================================
        // Task 1: Serialization & Cryptography
        // ============================================================
        /// <summary>
        /// Serialization thread: handles both inbound (decrypt/deserialize) and outbound
        /// (serialize/encrypt). Inbound → ProcessChannel. Outbound → per-peer send queue via
        /// <see cref="DuneManagedPeer.EnqueueSend"/>, which wakes the supervisor to start the
        /// peer's send loop.
        /// </summary>
        private void SerializationThreadLoop(CancellationToken token)
        {
            var deserializeReader = _deserializeChannel.Reader;
            var serializeReader = _serializeChannel.Reader;

            while (!token.IsCancellationRequested)
            {
                try
                {
                    // Wait for data on either channel
                    var inboundTask = deserializeReader.WaitToReadAsync(token).AsTask();
                    var outboundTask = serializeReader.WaitToReadAsync(token).AsTask();

                    Task.WhenAny(inboundTask, outboundTask).GetAwaiter().GetResult();

                    // Drain both channels — TryRead is non-blocking and returns false if empty.
                    bool gotInbound = false;
                    bool gotOutbound = false;

                    while (deserializeReader.TryRead(out var inItem))
                    {
                        gotInbound = true;
                        ProcessInbound(inItem.Item1, inItem.Item2);
                    }

                    while (serializeReader.TryRead(out var outItem))
                    {
                        gotOutbound = true;
                        ProcessOutbound(outItem.Item1, outItem.Item2);
                    }

                    // If both returned nothing, channels are likely completed — avoid a tight spin.
                    if (!gotInbound && !gotOutbound)
                        break;
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (Exception ex)
                {
                    LogPipelineError("SerializationLoop", Guid.Empty, ex);
                }
            }

            // Drain remaining items
            DrainInbound();
            DrainOutbound();
        }

        private void ProcessInbound(Guid peerId, Segment segment)
        {
            var peer = _peerManager.GetPeer(peerId);
            if (peer == null || !peer.IsConnected)
            {
                segment.Release();
                return;
            }

            try
            {
                var result = peer.Peer.DecryptAndDeserialize(segment);
                if (result.HasValue)
                {
                    var packet = result.Value.Packet;
                    var handler = result.Value.Handler;
                    _processChannel.Writer.TryWrite(new ValueTuple<Guid, IPacket, Action<IPacket>>(peerId, packet, handler));
                }
            }
            catch (Exception ex)
            {
                segment.Release();
                LogPipelineError("ProcessInbound", peerId, ex);
            }
        }

        private void ProcessOutbound(Guid peerId, IPacket packet)
        {
            var peer = _peerManager.GetPeer(peerId);
            if (peer == null || !peer.IsConnected)
                return;

            try
            {
                var segment = peer.Peer.SerializeAndEncrypt(packet);
                if (segment.SegmentIndex != 0)
                {
                    // Route into the peer's per-peer send queue. EnqueueSend wakes the supervisor
                    // (via the injected notify callback) to start the send loop if it's idle.
                    ((DuneManagedPeer)peer).EnqueueSend(packet, segment, packet.PacketSize);
                }
                // On serialize failure, Peer.OnSerializeFailed fires; segment already released.
            }
            catch (Exception ex)
            {
                LogPipelineError("ProcessOutbound", peerId, ex);
            }
        }

        private void DrainInbound()
        {
            while (_deserializeChannel.Reader.TryRead(out var item))
                item.Item2.Release();
        }

        private void DrainOutbound()
        {
            // Outbound packets have no segment yet (serialization was never attempted); nothing to release.
            while (_serializeChannel.Reader.TryRead(out var _)) { }
        }

        // ============================================================
        // Task 2: Processing
        // ============================================================
        /// <summary>
        /// Processing thread: dequeues deserialized packets, executes business logic, enqueues
        /// responses to the serialize channel. Also sweeps correlator timeouts periodically.
        /// </summary>
        private void ProcessingThreadLoop(CancellationToken token)
        {
            var reader = _processChannel.Reader;
            var timeoutCheckInterval = TimeSpan.FromMilliseconds(100);
            var lastTimeoutCheck = DateTime.UtcNow;

            while (!token.IsCancellationRequested)
            {
                try
                {
                    if (reader.WaitToReadAsync(token).GetAwaiter().GetResult())
                    {
                        while (reader.TryRead(out var item))
                        {
                            var peerId = item.Item1;
                            var packet = item.Item2;
                            var handler = item.Item3;
                            ProcessPacket(peerId, packet, handler);
                        }
                    }

                    // Periodic timeout processing for all correlators
                    var now = DateTime.UtcNow;
                    if (now - lastTimeoutCheck >= timeoutCheckInterval)
                    {
                        lastTimeoutCheck = now;
                        var nowOffset = new DateTimeOffset(now);
                        foreach (var correlator in _correlators.Values)
                            correlator.ProcessTimeouts(nowOffset);
                    }
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (Exception ex)
                {
                    LogPipelineError("ProcessingLoop", Guid.Empty, ex);
                }
            }

            // Drain remaining
            while (reader.TryRead(out var item)) { /* packet dropped */ }
        }

        private void ProcessPacket(Guid peerId, IPacket packet, Action<IPacket> handler)
        {
            // Extension point: derived server classes can intercept packets before
            // correlator lookup and handler invocation
            if (_packetHandler != null && _packetHandler(peerId, packet))
                return;

            if (packet is ICorrelatedPacket correlatedPacket)
            {
                var correlator = _correlators.GetValueOrDefault(peerId);
                if (correlator != null)
                {
                    correlator.OnResponse(correlatedPacket);
                    return; // consumed by correlator — skip the normal handler
                }
            }

            try
            {
                handler?.Invoke(packet);
            }
            catch (Exception ex)
            {
                LogPipelineError("ProcessPacket", peerId, ex);
            }
        }

        // ============================================================
        // Task 3: Supervisor (wake-on-demand receive-arm + send-loop-start)
        // ============================================================
        /// <summary>
        /// Supervisor loop: waits on the supervisor channel and, when signaled, arms a peer's
        /// receive or starts its send loop. Never polls — only acts on demand.
        /// </summary>
        private async Task SupervisorLoop(CancellationToken token)
        {
            var reader = _supervisorChannel.Reader;
            try
            {
                while (await reader.WaitToReadAsync(token))
                {
                    while (reader.TryRead(out var work))
                    {
                        try
                        {
                            var peer = _peerManager.GetPeer(work.PeerId);
                            if (!(peer is DuneManagedPeer managed) || !managed.IsConnected)
                                continue;

                            switch (work.Kind)
                            {
                                case SupervisorWorkKind.ReArmReceive:
                                    managed.ArmReceive();
                                    break;
                                case SupervisorWorkKind.StartSendLoop:
                                    managed.StartSendLoop();
                                    break;
                            }
                        }
                        catch (Exception ex)
                        {
                            LogPipelineError("Supervisor", work.PeerId, ex);
                        }
                    }
                }
            }
            catch (OperationCanceledException) { }
            catch (ChannelClosedException) { }
        }

        // ============================================================
        // Correlator management
        // ============================================================
        /// <summary>
        /// Wires a newly-connected peer into the supervisor: injects the pipeline cancellation
        /// token and the send-work-available callback so the peer's <c>EnqueueSend</c> can wake
        /// the supervisor to start its send loop. Call from <c>DuneServer.OnServerPeerConnected</c>
        /// when the peer is added, before any send.
        /// </summary>
        public void WirePeer(DuneManagedPeer managed)
        {
            managed.ConfigurePipeline(_shutdownCts.Token, p =>
                _supervisorChannel.Writer.TryWrite(new SupervisorWork(p.PeerId, SupervisorWorkKind.StartSendLoop)));
        }

        /// <summary>
        /// Gets or creates a RequestCorrelator for the specified peer. The correlator's
        /// <c>ExternalSendCallback</c> routes outbound requests through the serialize stage so
        /// they use the same per-peer send queue (ordered, single-flight). NOTE: the peer must
        /// already be wired via <see cref="WirePeer"/>.
        /// </summary>
        public IRequestCorrelator? GetOrCreateCorrelator(Guid peerId)
        {
            return _correlators.GetOrAdd(peerId, id =>
            {
                var peer = _peerManager.GetPeer(id);
                if (peer == null || !peer.IsConnected)
                    return null!;

                var correlator = new RequestCorrelator(peer.Peer);
                // Route outbound requests through the serialize stage (serialize + per-peer send queue).
                correlator.ExternalSendCallback = packet => EnqueueSerialize(peerId, packet);
                return correlator;
            });
        }

        /// <summary>Removes and disposes the correlator for a peer (call on disconnect).</summary>
        public void RemoveCorrelator(Guid peerId)
        {
            if (_correlators.TryRemove(peerId, out var correlator))
                correlator.Dispose();
        }
    }
}