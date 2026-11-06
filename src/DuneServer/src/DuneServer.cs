using System;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using System.Net.Sockets;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneApplication.Session.Interfaces;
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
    public class DuneServer : IAsyncDisposable
    {
        private readonly PeerServer _peerServer;
        private readonly DunePeerManager _peerManager;
        private readonly DuneSessionManager _sessionManager;
        private readonly ISession _defaultSession;
        private readonly DuneServerPipeline _pipeline;
        private readonly CancellationTokenSource _shutdownCts = new CancellationTokenSource();
        private int _stopped;
        private int _disposed;

        private readonly int _maxPeers;


        private readonly Channel<IManagedPeer> _setupChannel;
        private readonly CancellationTokenSource _setupCts = new CancellationTokenSource();
        private Task? _setupTask;

        public int MaxPeers => _maxPeers;

        public PeerServer PeerServer { get; }

        public IPeerManager PeerManager { get; }

        public ISessionManager SessionManager { get; }

        public ISession DefaultSession { get; }

        public DuneServerPipeline Pipeline => _pipeline;

        /// <summary>
        /// Raised when an inbound connection accept fails — a faithful relay of the
        /// connector's report (PeerServer.OnAcceptFailed). The pipeline's accept pump
        /// already consumes the same event to re-arm; this subscription surfaces it.
        /// </summary>
        public event Action<SocketError>? AcceptFailed;

        public DuneServer()
            : this(new PacketRegistry())
        {
        }

        protected DuneServer(PacketRegistry packetRegistry, Func<IPacketEncryptor>? encryptorFactory = null, int maxPeers = int.MaxValue)
        {
            if (maxPeers < 1) throw new ArgumentOutOfRangeException(nameof(maxPeers));
            _maxPeers = maxPeers;

            _setupChannel = Channel.CreateBounded<IManagedPeer>(new BoundedChannelOptions(1024)
            { SingleReader = true, SingleWriter = false, FullMode = BoundedChannelFullMode.Wait });

            _peerServer = new PeerServer(packetRegistry, encryptorFactory);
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

        protected virtual void OnServerPeerConnected(IPeer peer)
        {
            int queued = _setupTask != null ? _setupChannel.Reader.Count : 0;
            if (_peerManager.PeerCount + queued >= _peerManager.MaxPeers)
            {
                peer.Connection.Dispose();
                return;
            }

            var managedPeer = new DuneManagedPeer(peer);
            if (_setupTask != null)
            {
                if (!_setupChannel.Writer.TryWrite(managedPeer))
                {
                    managedPeer.Dispose();
                    return;
                }
            }
            else
            {
                SetupPeer(managedPeer);
            }
        }

        private async Task SetupRunLoop(CancellationToken token)
        {
            var reader = _setupChannel.Reader;
            while (!token.IsCancellationRequested)
            {
                try
                {
                    if (await reader.WaitToReadAsync(token).ConfigureAwait(false))
                    {
                        while (reader.TryRead(out var managedPeer))
                            SetupPeer(managedPeer);
                    }
                    else
                        break;
                }
                catch (OperationCanceledException) { break; }
            }
        }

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

            _pipeline.GetOrCreateCorrelator(managedPeer.PeerId);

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
            _pipeline.RemoveCorrelator(managedPeer.PeerId);
        }


        protected virtual bool HandlePacket(Guid peerId, IPacket packet)
        {
            return false;
        }

        protected void EnqueueResponse(Guid peerId, IPacket packet)
        {
            _pipeline.EnqueueSerialize(peerId, packet);
        }

        public void Stop(DisconnectReason reason = DisconnectReason.None)
        {
            if (Interlocked.Exchange(ref _stopped, 1) == 1) return;

            _peerServer.OnPeerConnected -= OnServerPeerConnected;
            _peerServer.OnAcceptFailed -= OnServerAcceptFailed;

            _peerManager.DisconnectAll(reason);

            _setupChannel.Writer.Complete();

            _setupCts.Cancel();

            _shutdownCts.Cancel();

            _pipeline.Stop();
        }

        protected WaitHandle ShutdownWaitHandle => _shutdownCts.Token.WaitHandle;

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

            // The transport's receive-failed report is what tells us the peer is gone:
            // the transient reasons (no buffer / read already in flight) restart the
            // read, and a dead socket (graceful close or socket reset) tears the peer
            // down. The declaration is separate from the assignment (and pre-initialized):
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

                if (error != TransportError.SocketDisconnected && error != TransportError.SocketError)
                    return;

                transport.OnPacketReceived -= onPacketReceived;
                transport.OnPacketReceiveFailed -= onReceiveFailed;

                _peerManager.RemovePeer(managedPeer, DisconnectReason.RemoteDisconnect);
            };
            transport.OnPacketReceiveFailed += onReceiveFailed;
        }

        public void StartListening(string address, int port) => _peerServer.StartListening(address, port);

        public void StopListening() => _peerServer.StopListening();

        public void StartPipeline()
        {
            // Once-only: a second call would spawn a second setup loop reading the same
            // SingleReader channel. A restarted server is a new instance.
            if (_setupTask != null) return;

            _pipeline.Start(_peerServer);
            // No token at the Run level: the sync Dispose waits on this task with
            // _setupTask.Wait(), and a token cancelled before the task starts would make
            // Wait throw TaskCanceledException mid-teardown. The loop observes its own
            // token (cancelled by Stop) and always terminates.
            _setupTask = Task.Run(() => SetupRunLoop(_setupCts.Token));
        }

        public void DisconnectPeer(Guid peerId, DisconnectReason reason) => _peerManager.DisconnectPeer(peerId, reason);

        public ISession Create(string name) => _sessionManager.Create(name);

        public void Destroy(Guid sessionId) => _sessionManager.Destroy(sessionId);

        public void AddPeerToSession(Guid peerId, Guid sessionId) => _sessionManager.AddPeerToSession(peerId, sessionId);

        public void RemovePeerFromSession(Guid peerId) => _sessionManager.RemovePeerFromSession(peerId);

        public void MovePeer(Guid peerId, Guid newSessionId) => _sessionManager.MovePeer(peerId, newSessionId);

        public ISession? GetSessionForPeer(Guid peerId) => _sessionManager.GetSessionForPeer(peerId);

        public ISession? GetSession(Guid sessionId) => _sessionManager.GetSession(sessionId);

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;

            Stop();

            if (_setupTask != null)
                _setupTask.Wait();

            _peerServer.Dispose();
            _peerManager.Dispose();
            _sessionManager.Dispose();
            _pipeline.Dispose();
            _shutdownCts.Dispose();
            _setupCts.Dispose();
        }

        public async System.Threading.Tasks.ValueTask DisposeAsync(DisconnectReason reason = DisconnectReason.None)
        {
            await DisposeAllAsync(reason).ConfigureAwait(false);
        }

        async System.Threading.Tasks.ValueTask System.IAsyncDisposable.DisposeAsync()
        {
            await DisposeAllAsync(DisconnectReason.None).ConfigureAwait(false);
        }

        async System.Threading.Tasks.ValueTask DisposeAllAsync(DisconnectReason reason)
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;

            Stop(reason);

            try
            {
                await _pipeline.StopAsync().ConfigureAwait(false);
            }
            catch { }

            if (_setupTask != null)
            {
                try { await _setupTask.ConfigureAwait(false); } catch { }
            }

            try { _peerServer.Dispose(); } catch { }
            try { _peerManager.Dispose(); } catch { }
            try { _sessionManager.Dispose(); } catch { }
            try { _pipeline.Dispose(); } catch { }
            try { _shutdownCts.Dispose(); } catch { }
            try { _setupCts.Dispose(); } catch { }
        }
    }
}