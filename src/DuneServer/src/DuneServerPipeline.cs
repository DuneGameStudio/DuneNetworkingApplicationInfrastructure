using System;
using System.Diagnostics;
using System.Buffers;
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
    /// Five-thread pipeline implementation for the DuneServer.
    /// Implements the architecture specified in Spec.md sections 4-13.
    /// </summary>
    public sealed class DuneServerPipeline : IDisposable
    {
        // Channel definitions per Spec.md section 10
        private readonly Channel<ValueTuple<Guid, Segment>> _deserializeChannel;
        private readonly Channel<ValueTuple<Guid, IPacket, Action<IPacket>>> _processChannel;
        private readonly Channel<ValueTuple<Guid, IPacket>> _serializeChannel;
        private readonly Channel<ValueTuple<Guid, Segment, int>> _sendChannel;

        // Pipeline state
        private readonly DunePeerManager _peerManager;
        private readonly DuneSessionManager _sessionManager;
        private readonly ISession _defaultSession;
        private readonly CancellationTokenSource _shutdownCts = new CancellationTokenSource();
        private readonly Task[] _pipelineTasks = new Task[5];
        private int _disposed;

        // Per-peer request correlators
        private readonly ConcurrentDictionary<Guid, IRequestCorrelator> _correlators = new ConcurrentDictionary<Guid, IRequestCorrelator>();

        // Extension point for derived server classes
        private readonly Func<Guid, IPacket, bool>? _packetHandler;

        // Connection thread accept coordination — semaphore-gated active loop
        private readonly SemaphoreSlim _acceptSemaphore = new SemaphoreSlim(0, 1);
        private PeerServer? _peerServer;

        // Diagnostic: capture thread IDs to validate enqueue path (SPEC R3)
        private volatile int _lastEnqueueThread;
        private volatile int _receivingThread;
        private volatile int _errorCount;

        /// <summary>Thread ID that last called EnqueueDeserialize (SAEA callback or Receiving thread).</summary>
        public int LastEnqueueThread => _lastEnqueueThread;

        /// <summary>Thread ID of the Receiving thread.</summary>
        public int ReceivingThread => _receivingThread;

        /// <summary>Total number of pipeline errors encountered (swallowed exceptions).</summary>
        public int ErrorCount => _errorCount;

        private void LogPipelineError(string method, Guid peerId, Exception ex)
        {
            Debug.WriteLine($"Pipeline error in {method}: peer {peerId}: {ex.Message}", "DuneServerPipeline");
            Interlocked.Increment(ref _errorCount);
        }

        // Thread indices
        private const int ConnectionThreadIndex = 0;
        private const int ReceiveThreadIndex = 1;
        private const int SerializeThreadIndex = 2;
        private const int ProcessThreadIndex = 3;
        private const int SendThreadIndex = 4;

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

            // Unbounded channels per Spec.md section 10
            _deserializeChannel = Channel.CreateUnbounded<ValueTuple<Guid, Segment>>(new UnboundedChannelOptions() { SingleReader = true, SingleWriter = true });
            _processChannel = Channel.CreateUnbounded<ValueTuple<Guid, IPacket, Action<IPacket>>>(new UnboundedChannelOptions() { SingleReader = true, SingleWriter = true });
            _serializeChannel = Channel.CreateUnbounded<ValueTuple<Guid, IPacket>>(new UnboundedChannelOptions() { SingleReader = true, SingleWriter = true });
            _sendChannel = Channel.CreateUnbounded<ValueTuple<Guid, Segment, int>>(new UnboundedChannelOptions() { SingleReader = true, SingleWriter = true });
        }

        /// <summary>
        /// Enqueues a received segment for deserialization. Called directly from the SAEA callback.
        /// </summary>
        public void EnqueueDeserialize(Guid peerId, Segment segment)
        {
            _lastEnqueueThread = Thread.CurrentThread.ManagedThreadId; // Diagnostic: capture enqueue thread
            _deserializeChannel.Writer.TryWrite(new ValueTuple<Guid, Segment>(peerId, segment));
        }

        /// <summary>
        /// Enqueues a packet for serialization and sending. Called from processing thread or application logic.
        /// </summary>
        public void EnqueueSerialize(Guid peerId, IPacket packet)
        {
            _serializeChannel.Writer.TryWrite(new ValueTuple<Guid, IPacket>(peerId, packet));
        }

        /// <summary>
        /// Starts all five pipeline threads.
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

            // Thread 0: Connection — semaphore-gated active accept loop
            _pipelineTasks[ConnectionThreadIndex] = Task.Run(() => ConnectionThreadLoop(_peerServer, token), token);

            // Thread 1: Receiving — polls peers, re-arms ReceiveAsync
            _pipelineTasks[ReceiveThreadIndex] = Task.Run(() => ReceiveThreadLoop(token), token);

            // Thread 2: Serialization & Cryptography — decrypt/deserialize inbound, serialize/encrypt outbound
            _pipelineTasks[SerializeThreadIndex] = Task.Run(() => SerializationThreadLoop(token), token);

            // Thread 3: Processing — business logic, dispatches packets
            _pipelineTasks[ProcessThreadIndex] = Task.Run(() => ProcessingThreadLoop(token), token);

            // Thread 4: Send — transmits serialized packets, releases on callback
            _pipelineTasks[SendThreadIndex] = Task.Run(() => SendThreadLoop(token), token);
        }

        /// <summary>
        /// Stops the pipeline gracefully per Spec.md section 13.
        /// </summary>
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

            // Complete channels in REVERSE pipeline order (Spec.md section 13)
            // This ensures producers stop before consumers check for more items
            _serializeChannel.Writer.Complete();   // Processing stops producing
            _sendChannel.Writer.Complete();        // Serialization stops producing
            _processChannel.Writer.Complete();     // Serialization inbound stops
            _deserializeChannel.Writer.Complete(); // Receive callback stops producing

            // Wait for all threads to finish draining (filter out null tasks)
            var tasks = new List<Task>(5);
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
        // Thread 0: Connection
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

        /// <summary>
        /// Called when PeerServer accepts a new connection. Signals the Connection thread
        /// to arm the next accept. DuneServer.OnServerPeerConnected handles peer wrapping.
        /// </summary>
        private void OnPeerServerConnected(IPeer peer)
        {
            // Signal the Connection thread to proceed with the next accept
            _acceptSemaphore.Release();
        }

        /// <summary>
        /// Called when PeerServer accept fails. Signals the Connection thread to retry.
        /// </summary>
        private void OnPeerServerAcceptFailed(SocketError error)
        {
            // Signal even on failure — thread will retry
            _acceptSemaphore.Release();
        }

        // ============================================================
        // Thread 1: Receiving
        // ============================================================
        /// <summary>
        /// Receiving thread: polls connected peers, arms ReceiveAsync on unarmed peers.
        /// Uses Transport.ReceiveArmed as the single source of truth for armed state.
        /// </summary>
        private void ReceiveThreadLoop(CancellationToken token)
        {
            _receivingThread = Thread.CurrentThread.ManagedThreadId; // Diagnostic: capture Receiving thread ID
            const int PollIntervalMs = 50; // Per spec: fixed interval polling

            while (!token.IsCancellationRequested)
            {
                try
                {
                    foreach (var peer in _peerManager.Peers)
                    {
                        try
                        {
                            var managedPeer = (DuneManagedPeer)peer;
                            if (!managedPeer.IsConnected)
                                continue;

                            // Single-flight check: use Transport.ReceiveArmed (single source of truth)
                            if (!managedPeer.Peer.Connection.Transport.ReceiveArmed)
                            {
                                // Transport.ReceiveAsync sets _receiveInFlight internally — no manual flag
                                Task.Run(() =>
                                {
                                    try
                                    {
                                        managedPeer.Peer.Connection.Transport.ReceiveAsync();
                                    }
                                    catch (Exception ex)
                                    {
                                        LogPipelineError("ReceiveTask", managedPeer.PeerId, ex);
                                    }
                                }, token);
                            }
                        }
                        catch (Exception ex)
                        {
                            LogPipelineError("ReceiveLoop", Guid.Empty, ex);
                        }
                    }
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (Exception ex)
                {
                    LogPipelineError("ReceiveLoopOuter", Guid.Empty, ex);
                }

                // Fixed interval polling per spec
                try { token.WaitHandle.WaitOne(PollIntervalMs); }
                catch (OperationCanceledException) { break; }
            }
        }

        // ============================================================
        // Thread 2: Serialization & Cryptography
        // ============================================================
        /// <summary>
        /// Serialization thread: handles both inbound (decrypt/deserialize) and outbound (serialize/encrypt).
        /// Inbound: DeserializeChannel -> DecryptAndDeserialize -> ProcessChannel
        /// Outbound: SerializeChannel -> SerializeAndEncrypt -> SendChannel
        /// </summary>
        private void SerializationThreadLoop(CancellationToken token)
        {
            var deserializeReader = _deserializeChannel.Reader;
            var serializeReader = _serializeChannel.Reader;

            while (!token.IsCancellationRequested)
            {
                try
                {
                    // Process inbound: wait for either channel
                    var inboundTask = deserializeReader.WaitToReadAsync(token).AsTask();
                    var outboundTask = serializeReader.WaitToReadAsync(token).AsTask();

                    var completed = Task.WhenAny(inboundTask, outboundTask).GetAwaiter().GetResult();

                    if (completed == inboundTask && inboundTask.Result)
                    {
                        // Inbound path: decrypt & deserialize
                        while (deserializeReader.TryRead(out var item))
                        {
                            var peerId = item.Item1;
                            var segment = item.Item2;
                            ProcessInbound(peerId, segment);
                        }
                    }

                    if (completed == outboundTask && outboundTask.Result)
                    {
                        // Outbound path: serialize & encrypt
                        while (serializeReader.TryRead(out var item))
                        {
                            var peerId = item.Item1;
                            var packet = item.Item2;
                            ProcessOutbound(peerId, packet);
                        }
                    }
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
            var peer = _peerManager.FindByPredicate(p => p.PeerId == peerId);
            if (peer == null || !peer.IsConnected)
            {
                // Peer gone - release segment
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
                    // Segment is released inside DecryptAndDeserialize on all paths
                    _processChannel.Writer.TryWrite(new ValueTuple<Guid, IPacket, Action<IPacket>>(peerId, packet, handler));
                }
                else
                {
                    // Deserialize failed - segment already released by DecryptAndDeserialize
                    // Peer's OnDeserializeFailed event will fire
                }
            }
            catch (Exception ex)
            {
                // Ensure segment released on unexpected exception
                segment.Release();
                LogPipelineError("ProcessInbound", peerId, ex);
            }
        }

        private void ProcessOutbound(Guid peerId, IPacket packet)
        {
            var peer = _peerManager.FindByPredicate(p => p.PeerId == peerId);
            if (peer == null || !peer.IsConnected)
            {
                return; // Peer gone - packet dropped
            }

            try
            {
                var segment = peer.Peer.SerializeAndEncrypt(packet);
                if (segment.SegmentIndex != 0)
                {
                    _sendChannel.Writer.TryWrite(new ValueTuple<Guid, Segment, int>(peerId, segment, packet.PacketSize));
                }
                else
                {
                    // Serialize failed - peer's OnSerializeFailed fires
                    // Segment released inside SerializeAndEncrypt
                }
            }
            catch (Exception ex)
            {
                // Error during serialization - packet dropped
                LogPipelineError("ProcessOutbound", peerId, ex);
            }
        }

        private void DrainInbound()
        {
            while (_deserializeChannel.Reader.TryRead(out var item))
            {
                item.Item2.Release();
            }
        }

        private void DrainOutbound()
        {
            while (_serializeChannel.Reader.TryRead(out var item))
            {
                // Packet dropped, no segment to release
            }
        }

        // ============================================================
        // Thread 3: Processing
        // ============================================================
        /// <summary>
        /// Processing thread: dequeues deserialized packets, executes business logic,
        /// enqueues responses to serialize channel.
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
                        {
                            correlator.ProcessTimeouts(nowOffset);
                        }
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
            while (reader.TryRead(out var item))
            {
                // Packet dropped
            }
        }

        private void ProcessPacket(Guid peerId, IPacket packet, Action<IPacket> handler)
        {
            // Extension point: derived server classes can intercept packets before
            // correlator lookup and handler invocation
            if (_packetHandler != null && _packetHandler(peerId, packet))
                return;

            // First check if this is a response for a pending request
            if (packet is ICorrelatedPacket correlatedPacket)
            {
                var correlator = _correlators.GetValueOrDefault(peerId);
                if (correlator != null)
                {
                    correlator.OnResponse(correlatedPacket);
                    // If OnResponse consumed the packet (matched a pending request),
                    // don't also invoke the normal handler
                    return;
                }
            }

            // Delegate to packet handler - this is where application logic lives
            // The handler was returned from DecryptAndDeserialize in the serialization thread
            try
            {
                handler?.Invoke(packet);
            }
            catch (Exception ex)
            {
                // Log error but don't crash the processing thread
                LogPipelineError("ProcessPacket", peerId, ex);
            }
        }

        /// <summary>
        /// Gets or creates a RequestCorrelator for the specified peer.
        /// </summary>
        public IRequestCorrelator? GetOrCreateCorrelator(Guid peerId)
        {
            return _correlators.GetOrAdd(peerId, id =>
            {
                var peer = _peerManager.FindByPredicate(p => p.PeerId == id);
                if (peer == null || !peer.IsConnected)
                    return null!;
                var correlator = new RequestCorrelator(peer.Peer);
                // Set up external send callback to route through pipeline
                correlator.ExternalSendCallback = packet => EnqueueSerialize(peerId, packet);
                return correlator;
            });
        }

        /// <summary>
        /// Removes and disposes the correlator for a peer (call on disconnect).
        /// </summary>
        public void RemoveCorrelator(Guid peerId)
        {
            if (_correlators.TryRemove(peerId, out var correlator))
            {
                correlator.Dispose();
            }
        }

        // ============================================================
        // Thread 4: Send
        // ============================================================
        /// <summary>
        /// Send thread: dequeues serialized packets, calls Send, OnPacketSent callback releases segment.
        /// </summary>
        private void SendThreadLoop(CancellationToken token)
        {
            var reader = _sendChannel.Reader;

            while (!token.IsCancellationRequested)
            {
                try
                {
                    if (reader.WaitToReadAsync(token).GetAwaiter().GetResult())
                    {
                        while (reader.TryRead(out var item))
                        {
                            var peerId = item.Item1;
                            var segment = item.Item2;
                            var packetSize = item.Item3;
                            ProcessSend(peerId, segment, packetSize);
                        }
                    }
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (Exception ex)
                {
                    LogPipelineError("SendLoop", Guid.Empty, ex);
                }
            }

            // Drain remaining - release segments
            while (reader.TryRead(out var item))
            {
                item.Item2.Release();
            }
        }

        private void ProcessSend(Guid peerId, Segment segment, int packetSize)
        {
            try
            {
                var peer = _peerManager.FindByPredicate(p => p.PeerId == peerId);
                if (peer == null || !peer.IsConnected)
                {
                    segment.Release();
                    return;
                }

                var managedPeer = (DuneManagedPeer)peer;
                var transport = managedPeer.Peer.Connection.Transport;

                // Single-flight check: use Transport.SendArmed (single source of truth)
                if (transport.SendArmed)
                {
                    // Send already in-flight — re-queue to try again later
                    _sendChannel.Writer.TryWrite((peerId, segment, packetSize));
                    return;
                }

                // SPEC: "in a new task calling send async on the socket passing in the packet"
                Task.Run(() =>
                {
                    try
                    {
                        // Use local functions for callbacks to capture peerId and transport
                        Action<ITransport> onSent = null!;
                        Action<ITransport, Segment, TransportError> onSendFailed = null!;

                        onSent = (t) =>
                        {
                            // Transport.SendArmed cleared by ProcessSend clearing _sendInFlight
                            transport.OnPacketSent -= onSent;
                            transport.OnPacketSendFailed -= onSendFailed;
                        };

                        onSendFailed = (t, seg, error) =>
                        {
                            transport.OnPacketSent -= onSent;
                            transport.OnPacketSendFailed -= onSendFailed;
                            seg.Release();
                        };

                        transport.OnPacketSent += onSent;
                        transport.OnPacketSendFailed += onSendFailed;

                        managedPeer.Peer.Send(segment, packetSize);
                    }
                    catch (Exception ex)
                    {
                        segment.Release();
                        LogPipelineError("ProcessSendTask", peerId, ex);
                    }
                }, _shutdownCts.Token);
            }
            catch (Exception ex)
            {
                segment.Release();
                LogPipelineError("ProcessSend", peerId, ex);
            }
        }
    }
}