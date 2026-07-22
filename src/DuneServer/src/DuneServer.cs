using System;
using System.Collections.Generic;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneApplication.RequestResponse.Interfaces;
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
    /// <summary>
    /// Server facade combining peer management, session management, and connection handling.
    /// Uses a 5-thread pipeline architecture per Spec.md sections 4-13.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Composes <see cref="PeerServer"/>, <see cref="DunePeerManager"/>, <see cref="DuneSessionManager"/>,
    /// and <see cref="DuneServerPipeline"/> into a single cohesive server API.
    /// </para>
    /// <para>
    /// Automatically creates a default session for all new connections.
    /// </para>
    /// </remarks>
    public class DuneServer : IDisposable
    {
        private readonly PeerServer _peerServer;
        private readonly DunePeerManager _peerManager;
        private readonly DuneSessionManager _sessionManager;
        private readonly ISession _defaultSession;
        private readonly DuneServerPipeline _pipeline;
        private readonly CancellationTokenSource _shutdownCts = new CancellationTokenSource();
        private int _disposed;

        /// <summary>Gets the underlying peer server for direct access.</summary>
        public PeerServer PeerServer { get; }

        /// <summary>Gets the peer manager for direct access.</summary>
        public IPeerManager PeerManager { get; }

        /// <summary>Gets the session manager for direct access.</summary>
        public ISessionManager SessionManager { get; }

        /// <summary>Gets the default session for all new connections.</summary>
        public ISession DefaultSession { get; }

        /// <summary>Gets the pipeline for diagnostics and external enqueue.</summary>
        public DuneServerPipeline Pipeline => _pipeline;

        /// <summary>Creates a new server instance with a default session and pipeline.</summary>
        public DuneServer()
            : this(new PacketRegistry())
        {
        }

        /// <summary>Creates a server with a custom packet registry and optional encryption (for derived classes).</summary>
        /// <param name="packetRegistry">Registry with registered packet handlers.</param>
        /// <param name="encryptorFactory">Optional factory invoked per-connection to create encryptors.</param>
        protected DuneServer(PacketRegistry packetRegistry, Func<IPacketEncryptor>? encryptorFactory = null)
        {
            _peerServer = new PeerServer(packetRegistry, encryptorFactory);
            _peerManager = new DunePeerManager();
            _sessionManager = new DuneSessionManager(_peerManager);

            _defaultSession = _sessionManager.Create("default");
            ((DuneSession)_defaultSession).Activate();

            // Create the 5-thread pipeline with HandlePacket extension point
            _pipeline = new DuneServerPipeline(_peerManager, _sessionManager, _defaultSession, HandlePacket);

            // Wire up: when PeerServer accepts a connection
            _peerServer.OnPeerConnected += OnServerPeerConnected;

            // Expose managers directly
            PeerServer = _peerServer;
            PeerManager = _peerManager;
            SessionManager = _sessionManager;
            DefaultSession = _defaultSession;
        }

        private void OnServerPeerConnected(IPeer peer)
        {
            var managedPeer = new DuneManagedPeer(peer);
            _peerManager.AddPeer(managedPeer);
            _sessionManager.AddPeerToSession(managedPeer.PeerId, _defaultSession.SessionId);

            // Wire the peer into the supervisor (pipeline token + send-work notification) before
            // any send and before creating the correlator so EnqueueSend can wake the supervisor.
            _pipeline.WirePeer(managedPeer);

            // Create a RequestCorrelator for this peer
            _pipeline.GetOrCreateCorrelator(managedPeer.PeerId);

            // Wire peer callbacks to feed the pipeline
            WirePeerCallbacks(managedPeer);

            // Arm the initial receive via the supervisor (deterministic, no polling delay).
            _pipeline.RequestReceiveArm(managedPeer.PeerId);

            // Hook for derived classes to perform per-peer initialization
            OnPeerConnected?.Invoke(managedPeer);
        }

        // ═══════════════════════════════════════════════════════════════
        //  EXTENSION POINTS FOR DERIVED CLASSES
        // ═══════════════════════════════════════════════════════════════

        /// <summary>
        /// Called on the Processing thread after a packet is deserialized.
        /// Derived classes can override to route packets to custom processing pipelines.
        /// If the override returns <c>true</c>, the registered handler is NOT invoked.
        /// </summary>
        /// <param name="peerId">The peer that sent the packet.</param>
        /// <param name="packet">The deserialized packet.</param>
        /// <returns><c>true</c> if the packet was handled and the registered handler should be skipped; otherwise <c>false</c>.</returns>
        protected virtual bool HandlePacket(Guid peerId, IPacket packet)
        {
            return false; // Base: always invoke registered handler
        }

        /// <summary>
        /// Enqueues a response packet for serialization and sending through the pipeline.
        /// Protected for use by derived classes.
        /// </summary>
        protected void EnqueueResponse(Guid peerId, IPacket packet)
        {
            _pipeline.EnqueueSerialize(peerId, packet);
        }

        /// <summary>
        /// Signals the server to shut down gracefully. Idempotent.
        /// </summary>
        public void Stop()
        {
            _shutdownCts.Cancel();
        }

        /// <summary>
        /// Gets the wait handle that is signaled when <see cref="Stop"/> is called.
        /// Used by derived classes for blocking Run() loops.
        /// </summary>
        protected WaitHandle ShutdownWaitHandle => _shutdownCts.Token.WaitHandle;

        /// <summary>
        /// Fired when a new peer is connected and wired up. Derived classes can subscribe
        /// via <see cref="OnPeerConnected"/> or override <see cref="OnServerPeerConnected"/>.
        /// </summary>
        protected event Action<DuneManagedPeer>? OnPeerConnected;

        private void WirePeerCallbacks(DuneManagedPeer managedPeer)
        {
            var peer = managedPeer.Peer;
            var transport = peer.Connection.Transport;

            // OnPacketReceived: the transport clears _receiveInFlight internally before invoking
            // this callback, so we can safely re-arm the next receive here (callback-chained receive).
            Action<ITransport, Segment> onPacketReceived = (t, segment) =>
            {
                if (managedPeer.IsConnected)
                {
                    _pipeline.EnqueueDeserialize(managedPeer.PeerId, segment);
                    // Re-arm the next receive — offloaded so SAEA can't complete synchronously here.
                    managedPeer.ArmReceive();
                }
                else
                {
                    segment.Release();
                }
            };
            transport.OnPacketReceived += onPacketReceived;

            // OnPacketReceiveFailed: the receive loop has stopped. Ask the supervisor to re-arm the
            // peer only for recoverable failures; terminal failures imply the peer is going away
            // (handled by the disconnect path below).
            Action<ITransport, TransportError> onReceiveFailed = (t, error) =>
            {
                if (!IsRecoverableReceiveError(error)) return;
                if (managedPeer.IsConnected)
                    _pipeline.RequestReceiveArm(managedPeer.PeerId);
            };
            transport.OnPacketReceiveFailed += onReceiveFailed;

            // OnPacketSendFailed: the per-peer send loop on DuneManagedPeer owns retry/release
            // policy based on the error type. This peer-wired handler is left in place for any
            // transport that fires the event outside the loop's own subscription (defense in depth):
            // it releases the segment. Idempotent.
            Action<ITransport, Segment, TransportError> onSendFailed = (t, seg, error) => seg.Release();
            transport.OnPacketSendFailed += onSendFailed;

            // OnDisconnected: cleanup — unwire all transport handlers
            peer.Connection.OnDisconnected += () =>
            {
                transport.OnPacketReceived -= onPacketReceived;
                transport.OnPacketReceiveFailed -= onReceiveFailed;
                transport.OnPacketSendFailed -= onSendFailed;

                _peerManager.RemovePeer(managedPeer);
                // Remove and dispose the correlator for this peer
                _pipeline.RemoveCorrelator(managedPeer.PeerId);
                // DisconnectReason is stored in metadata by DisconnectAsync
                var reason = managedPeer.Metadata.TryGetValue("DisconnectReason", out var r) && r is DisconnectReason dr ? dr : DisconnectReason.None;
                // Fire the event through the manager's internal method
                _peerManager.NotifyPeerDisconnected(managedPeer, reason);
            };
        }

        /// <summary>
        /// Determines whether a transport receive failure is recoverable — i.e. the peer is still
        /// connected and the receive loop can be safely re-armed. Terminal errors (socket errors,
        /// disconnect, dispose) are handled by the disconnect path, not re-armed here.
        /// </summary>
        private static bool IsRecoverableReceiveError(TransportError error) =>
            error == TransportError.PoolExhausted || error == TransportError.ReceiveAlreadyPending;

        /// <summary>Starts listening for incoming connections.</summary>
        public void StartListening(string address, int port) => _peerServer.StartListening(address, port);

        /// <summary>Stops listening for incoming connections.</summary>
        public void StopListening() => _peerServer.StopListening();

        /// <summary>Accepts an incoming connection.</summary>
        public void AcceptConnection() => _peerServer.AcceptConnection();

        /// <summary>Starts the server pipeline (accept loop + 4 worker threads).</summary>
        public void StartPipeline() => _pipeline.Start(_peerServer);

        /// <summary>Disconnects a peer with the specified reason.</summary>
        public void DisconnectPeer(Guid peerId, DisconnectReason reason) => _peerManager.DisconnectPeer(peerId, reason);

        /// <summary>Creates a new session.</summary>
        public ISession Create(string name, IDictionary<string, object?>? metadata = null) => _sessionManager.Create(name, metadata);

        /// <summary>Destroys a session.</summary>
        public void Destroy(Guid sessionId) => _sessionManager.Destroy(sessionId);

        /// <summary>Adds a peer to a session.</summary>
        public void AddPeerToSession(Guid peerId, Guid sessionId) => _sessionManager.AddPeerToSession(peerId, sessionId);

        /// <summary>Removes a peer from its session.</summary>
        public void RemovePeerFromSession(Guid peerId) => _sessionManager.RemovePeerFromSession(peerId);

        /// <summary>Moves a peer to a different session.</summary>
        public void MovePeer(Guid peerId, Guid newSessionId) => _sessionManager.MovePeer(peerId, newSessionId);

        /// <summary>Gets the session for a peer.</summary>
        public ISession? GetSessionForPeer(Guid peerId) => _sessionManager.GetSessionForPeer(peerId);

        /// <summary>Gets a session by ID.</summary>
        public ISession? GetSession(Guid sessionId) => _sessionManager.GetSession(sessionId);

        /// <summary>
        /// Releases all resources: stops pipeline, stops listening, disconnects peers, destroys sessions. Idempotent.
        /// </summary>
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;

            // Cancel shutdown to unblock any waiting Run() loop
            _shutdownCts.Cancel();

            // Stop pipeline first (graceful shutdown with channel completion)
            _pipeline.StopAsync().GetAwaiter().GetResult();

            _peerServer.OnPeerConnected -= OnServerPeerConnected;
            _peerServer.Dispose();
            _peerManager.Dispose();
            _sessionManager.Dispose();
            _pipeline.Dispose();
            _shutdownCts.Dispose();
        }
    }
}