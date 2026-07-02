using System;
using System.Collections.Generic;
using System.Net.Sockets;
using System.Threading;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneApplication.Session.Interfaces;
using DunePresentation.Packet;
using DunePresentation.Peer;
using DunePresentation.Peer.Interfaces;

namespace DuneServer
{
    /// <summary>
    /// Server facade combining peer management, session management, and connection handling.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Composes <see cref="PeerServer"/>, <see cref="DunePeerManager"/>, and
    /// <see cref="DuneSessionManager"/> into a single cohesive server API.
    /// </para>
    /// <para>
    /// Automatically creates a default session for all new connections.
    /// </para>
    /// </remarks>
    public sealed class DuneServer : IPeerServer, IPeerManager, ISessionManager, IDisposable
    {
        private readonly PeerServer _peerServer;
        private readonly DunePeerManager _peerManager;
        private readonly DuneSessionManager _sessionManager;
        private readonly ISession _defaultSession;
        private int _disposed;

        // IPeerServer passthrough
        /// <inheritdoc />
        public bool IsListening => _peerServer.IsListening;
        public event Action<IPeer>? OnPeerConnected
        {
            add => _peerServer.OnPeerConnected += value;
            remove => _peerServer.OnPeerConnected -= value;
        }
        public event Action<SocketError>? OnAcceptFailed
        {
            add => _peerServer.OnAcceptFailed += value;
            remove => _peerServer.OnAcceptFailed -= value;
        }

        // IPeerManager passthrough
        public IReadOnlyCollection<IManagedPeer> Peers => _peerManager.Peers;
        public int PeerCount => _peerManager.PeerCount;
        public event Action<IManagedPeer>? PeerConnected
        {
            add => _peerManager.PeerConnected += value;
            remove => _peerManager.PeerConnected -= value;
        }
        public event Action<IManagedPeer, DisconnectReason>? PeerDisconnected
        {
            add => _peerManager.PeerDisconnected += value;
            remove => _peerManager.PeerDisconnected -= value;
        }

        // ISessionManager passthrough
        public IReadOnlyCollection<ISession> Sessions => _sessionManager.Sessions;
        public int SessionCount => _sessionManager.SessionCount;
        public event Action<ISession>? SessionCreated
        {
            add => _sessionManager.SessionCreated += value;
            remove => _sessionManager.SessionCreated -= value;
        }
        public event Action<ISession>? SessionDestroyed
        {
            add => _sessionManager.SessionDestroyed += value;
            remove => _sessionManager.SessionDestroyed -= value;
        }
        public event Action<IManagedPeer, ISession, ISession>? PeerMoved
        {
            add => _sessionManager.PeerMoved += value;
            remove => _sessionManager.PeerMoved -= value;
        }

        /// <summary>Creates a new server instance with a default session.</summary>
        public DuneServer()
        {
            _peerServer = new PeerServer(new PacketRegistry());
            _peerManager = new DunePeerManager();
            _sessionManager = new DuneSessionManager(_peerManager);

            // Create default session for all new connections
            _defaultSession = _sessionManager.Create("default");
            ((DuneSession)_defaultSession).Activate();

            // Wire up: when PeerServer accepts a connection
            _peerServer.OnPeerConnected += OnServerPeerConnected;
            _peerServer.OnAcceptFailed += OnServerAcceptFailed;
        }

        private void OnServerPeerConnected(IPeer peer)
        {
            var managedPeer = new DuneManagedPeer(peer);
            _peerManager.AddPeer(managedPeer);
            _sessionManager.AddPeerToSession(managedPeer.PeerId, _defaultSession.SessionId);
        }

        private void OnServerAcceptFailed(SocketError error)
        {
            // OnAcceptFailed is a passthrough event (add/remove only) —
            // fire through the underlying PeerServer event directly
        }

        // IPeerServer
        public void StartListening(string address, int port)
            => _peerServer.StartListening(address, port);

        public void StopListening()
            => _peerServer.StopListening();

        public void AcceptConnection()
            => _peerServer.AcceptConnection();

        // IPeerManager
        public void DisconnectPeer(Guid peerId, DisconnectReason reason)
            => _peerManager.DisconnectPeer(peerId, reason);

        public IManagedPeer? FindByPredicate(Predicate<IManagedPeer> predicate)
            => _peerManager.FindByPredicate(predicate);

        public IReadOnlyCollection<IManagedPeer> FindByPredicateAll(Predicate<IManagedPeer> predicate)
            => _peerManager.FindByPredicateAll(predicate);

        // ISessionManager
        public ISession Create(string name, IDictionary<string, object?>? metadata = null)
            => _sessionManager.Create(name, metadata);

        public void Destroy(Guid sessionId)
            => _sessionManager.Destroy(sessionId);

        public void AddPeerToSession(Guid peerId, Guid sessionId)
            => _sessionManager.AddPeerToSession(peerId, sessionId);

        public void RemovePeerFromSession(Guid peerId)
            => _sessionManager.RemovePeerFromSession(peerId);

        public void MovePeer(Guid peerId, Guid newSessionId)
            => _sessionManager.MovePeer(peerId, newSessionId);

        public ISession? GetSessionForPeer(Guid peerId)
            => _sessionManager.GetSessionForPeer(peerId);

        public ISession? GetSession(Guid sessionId)
            => _sessionManager.GetSession(sessionId);

        /// <summary>
        /// Releases all resources: stops listening, disconnects peers, destroys sessions. Idempotent.
        /// </summary>
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;

            _peerServer.OnPeerConnected -= OnServerPeerConnected;
            _peerServer.OnAcceptFailed -= OnServerAcceptFailed;
            _peerServer.Dispose();
            _peerManager.Dispose();
            _sessionManager.Dispose();
        }
    }
}