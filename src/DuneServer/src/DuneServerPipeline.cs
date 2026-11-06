using System;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using DuneApplication.Peer.Interfaces;
using DuneApplication.Pipeline;
using DuneApplication.RequestResponse;
using DuneApplication.RequestResponse.Interfaces;
using DuneApplication.Session.Interfaces;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer;
using DunePresentation.Peer.Interfaces;
using DuneTransport.BufferManager;

namespace DuneServer
{
    public partial class DuneServerPipeline : IDisposable
    {

        private readonly Channel<ValueTuple<Guid, Segment>> _deserializeChannel;
        private readonly Channel<ValueTuple<Guid, IPacket, Action<IPacket>>> _processChannel;
        private readonly Channel<ValueTuple<Guid, IPacket>> _serializeChannel;


        private readonly IPeerManager _peerManager;
        private readonly ISessionManager _sessionManager;
        private readonly ISession _defaultSession;
        private readonly CancellationTokenSource _pipelineShutdownCts = new CancellationTokenSource();
        private readonly Task[] _pipelineTasks = new Task[4];
        private int _disposed;
        private int _stopRequested;
        private int _started;


        private readonly DuneCorrelatorManager _correlatorManager;


        private readonly Func<Guid, IPacket, bool>? _packetHandler;


        public event Action<PacketDropInfo>? PacketDropped;

        private void RaisePacketDropped(PacketDropInfo info)
        {
            var handler = PacketDropped;
            if (handler == null) return;
            try
            {
                handler(info);
            }
            catch
            {
            }
        }


        private readonly SemaphoreSlim _acceptSemaphore = new SemaphoreSlim(0, 1);
        private PeerServer? _peerServer;
        private Action<IPeer>? _onPeerServerConnected;
        private Action<SocketError>? _onAcceptFailed;


        private const int ConnectionTaskIndex = 0;
        private const int InboundTaskIndex = 1;
        private const int OutboundTaskIndex = 2;
        private const int ProcessingTaskIndex = 3;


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

            _deserializeChannel = Channel.CreateBounded<ValueTuple<Guid, Segment>>(new BoundedChannelOptions(deserializeCapacity)
            { SingleReader = true, SingleWriter = false, FullMode = BoundedChannelFullMode.Wait });
            _processChannel = Channel.CreateBounded<ValueTuple<Guid, IPacket, Action<IPacket>>>(new BoundedChannelOptions(processCapacity)
            { SingleReader = true, SingleWriter = false, FullMode = BoundedChannelFullMode.Wait });
            _serializeChannel = Channel.CreateBounded<ValueTuple<Guid, IPacket>>(new BoundedChannelOptions(serializeCapacity)
            { SingleReader = true, SingleWriter = false, FullMode = BoundedChannelFullMode.Wait });

            _correlatorManager = new DuneCorrelatorManager(
                _pipelineShutdownCts,
                _peerManager,
                EnqueueSerialize);
        }


        public void EnqueueDeserialize(Guid peerId, Segment segment)
        {
            if (!_deserializeChannel.Writer.TryWrite(new ValueTuple<Guid, Segment>(peerId, segment)))
            {
                segment.Release();  
                RaisePacketDropped(new PacketDropInfo(peerId, null, PacketDropDirection.Inbound,
                    Volatile.Read(ref _stopRequested) != 0 || Volatile.Read(ref _disposed) != 0
                        ? PacketDropReason.PipelineStopped
                        : PacketDropReason.QueueFull));
            }
        }

        public CorrelationFailureReason? EnqueueSerialize(Guid peerId, IPacket packet)
        {
            // Non-blocking by contract: callers may be pipeline threads (the processing task
            // sends correlated responses; drop/error callbacks run on the outbound task), and a
            // blocking write there would stall — or deadlock — the pipeline. Full channel =
            // observable drop, mirroring EnqueueDeserialize.
            if (!_serializeChannel.Writer.TryWrite(new ValueTuple<Guid, IPacket>(peerId, packet)))
            {
                RaisePacketDropped(new PacketDropInfo(peerId, packet, PacketDropDirection.Outbound,
                    Volatile.Read(ref _stopRequested) != 0 || Volatile.Read(ref _disposed) != 0
                        ? PacketDropReason.PipelineStopped
                        : PacketDropReason.QueueFull));
                return CorrelationFailureReason.SendDropped;
            }
            return null;
        }


        public void Start(PeerServer peerServer)
        {
            _peerServer = peerServer ?? throw new ArgumentNullException(nameof(peerServer));

            // Once-only: the channels and the CTS are created in the constructor and are
            // shared by everything this pipeline runs. Calling Start again would spawn a
            // second set of four loops reading the same SingleReader channels — a contract
            // violation. A restarted server is a new instance (same policy as
            // DuneServer.StartPipeline).
            if (Interlocked.Exchange(ref _started, 1) == 1) return;

            var token = _pipelineShutdownCts.Token;

            _onPeerServerConnected = (p) => ConnectionStage.OnPeerServerConnected(this);
            _onAcceptFailed = (e) => ConnectionStage.OnPeerServerAcceptFailed(this);
            _peerServer.OnPeerConnected += _onPeerServerConnected;
            _peerServer.OnAcceptFailed += _onAcceptFailed;

            _acceptSemaphore.Release();

            // No token at the Run level: a token cancelled before a task starts yields an
            // already-Canceled task that never runs, and the drain at the end of each loop
            // must always run to release queued segments. Each loop observes its own
            // token at its awaits.
            _pipelineTasks[ConnectionTaskIndex] = Task.Run(
                async () => await ConnectionStage.RunLoop(this, _peerServer, token).ConfigureAwait(false));

            _pipelineTasks[InboundTaskIndex] = Task.Run(
                async () => await SerializationStage.InboundLoop(this, token).ConfigureAwait(false));

            _pipelineTasks[OutboundTaskIndex] = Task.Run(
                async () => await SerializationStage.OutboundLoop(this, token).ConfigureAwait(false));

            _pipelineTasks[ProcessingTaskIndex] = Task.Run(
                async () => await ProcessingStage.RunLoop(this, token).ConfigureAwait(false));
        }

        public void Stop()
        {
            if (Interlocked.Exchange(ref _stopRequested, 1) != 0) return;

            _pipelineShutdownCts.Cancel();

            if (_peerServer != null)
            {
                if (_onPeerServerConnected != null) _peerServer.OnPeerConnected -= _onPeerServerConnected;
                if (_onAcceptFailed != null) _peerServer.OnAcceptFailed -= _onAcceptFailed;
            }

            _correlatorManager.CleanupAll();

            _serializeChannel.Writer.Complete();
            _processChannel.Writer.Complete();
            _deserializeChannel.Writer.Complete();
        }

        public async Task StopAsync()
        {
            Stop();

            try
            {
                var activeTasks = new System.Collections.Generic.List<Task>();
                foreach (var t in _pipelineTasks) if (t != null) activeTasks.Add(t);
                await Task.WhenAll(activeTasks).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
            // Stop() cancels the CTS but must not Dispose it: the four loops may still be
            // running (the sync Dispose does not wait for them), and a disposed CTS under
            // a live consumer risks ObjectDisposedException on token registration. The
            // CTS holds no native resources (no WaitHandle was created), so it is safe to
            // leave for the GC.
            Stop();
        }


        public void WirePeer(IManagedPeer managed) =>
            _correlatorManager.WirePeer(managed);

        public IRequestCorrelator? GetOrCreateCorrelator(Guid peerId) =>
            _correlatorManager.GetOrCreateCorrelator(peerId);

        public void RemoveCorrelator(Guid peerId) =>
            _correlatorManager.RemoveCorrelator(peerId);


        public Action<string, Guid, Exception>? ErrorSink { get; set; }

        private void LogPipelineError(string method, Guid peerId, Exception ex)
        {
            var sink = ErrorSink;
            if (sink == null) return;
            try
            {
                sink(method, peerId, ex);
            }
            catch
            {
            }
        }
    }
}