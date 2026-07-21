using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using DuneApplication.Peer.Interfaces;
using DuneApplication.Session.Interfaces;

namespace DuneServer
{
    /// <summary>
    /// Session manager that orchestrates session CRUD and peer-to-session mappings.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Uses ConcurrentDictionary for thread-safe, allocation-free access to sessions and peers.
    /// Each DuneSession tracks its own peers internally.
    /// </para>
    /// </remarks>
    public sealed class DuneSessionManager : ISessionManager, IDisposable
    {
        private readonly DunePeerManager _peerManager;
        private readonly ConcurrentDictionary<Guid, DuneSession> _sessions = new ConcurrentDictionary<Guid, DuneSession>();

        /// <summary>Reverse index: peerId → sessionId for O(1) GetSessionForPeer.</summary>
        private readonly ConcurrentDictionary<Guid, Guid> _peerToSession = new ConcurrentDictionary<Guid, Guid>();

        /// <inheritdoc />
        public IReadOnlyCollection<ISession> Sessions => (IReadOnlyCollection<ISession>)_sessions.Values;

        /// <inheritdoc />
        public int SessionCount => _sessions.Count;

        /// <inheritdoc />
        public event Action<ISession>? SessionCreated;

        /// <inheritdoc />
        public event Action<ISession>? SessionDestroyed;

        /// <inheritdoc />
        public event Action<IManagedPeer, ISession, ISession>? PeerMoved;

        /// <summary>
        /// Creates a new session manager backed by the specified peer manager.
        /// </summary>
        /// <param name="peerManager">The peer manager used to resolve peer references during add/move operations.</param>
        public DuneSessionManager(DunePeerManager peerManager)
        {
            _peerManager = peerManager ?? throw new ArgumentNullException(nameof(peerManager));
        }

        /// <inheritdoc />
        public ISession Create(string name, IDictionary<string, object?>? metadata = null)
        {
            var session = new DuneSession(name, metadata);
            if (_sessions.TryAdd(session.SessionId, session))
            {
                session.SessionDestroyed += OnSessionDestroyed;
                SessionCreated?.Invoke(session);
            }
            return session;
        }

        /// <inheritdoc />
        public void Destroy(Guid sessionId)
        {
            if (_sessions.TryRemove(sessionId, out var session))
            {
                session.SessionDestroyed -= OnSessionDestroyed;
                // Remove all peer→session mappings for this session
                foreach (var peer in session.Peers)
                    _peerToSession.TryRemove(peer.PeerId, out _);
                session.Dispose();
                SessionDestroyed?.Invoke(session);
            }
        }

        /// <inheritdoc />
        public void AddPeerToSession(Guid peerId, Guid sessionId)
        {
            if (!_sessions.TryGetValue(sessionId, out var session)) return;
            var peer = _peerManager.GetPeer(peerId);
            if (peer == null) return;

            // Remove from old session if any (DuneSession tracks its own peers)
            var oldSession = GetSessionForPeer(peerId);
            if (oldSession != null && oldSession != session)
            {
                ((DuneSession)oldSession).RemovePeer(peer);
                _peerToSession.TryRemove(peerId, out _);
                session.AddPeer(peer);
                _peerToSession[peerId] = sessionId;
                PeerMoved?.Invoke(peer, oldSession, session);
            }
            else
            {
                session.AddPeer(peer);
                _peerToSession[peerId] = sessionId;
            }
        }

        /// <inheritdoc />
        public void RemovePeerFromSession(Guid peerId)
        {
            var session = GetSessionForPeer(peerId);
            if (session != null)
            {
                var peer = _peerManager.GetPeer(peerId);
                if (peer != null) ((DuneSession)session).RemovePeer(peer);
                _peerToSession.TryRemove(peerId, out _);
            }
        }

        /// <inheritdoc />
        public void MovePeer(Guid peerId, Guid newSessionId)
        {
            if (!_sessions.TryGetValue(newSessionId, out var newSession)) return;
            var peer = _peerManager.GetPeer(peerId);
            if (peer == null) return;

            var oldSession = GetSessionForPeer(peerId);
            if (oldSession != null && oldSession != newSession)
            {
                ((DuneSession)oldSession).RemovePeer(peer);
                _peerToSession.TryRemove(peerId, out _);
            }
            newSession.AddPeer(peer);
            _peerToSession[peerId] = newSessionId;
            PeerMoved?.Invoke(peer, oldSession!, newSession);
        }

        /// <inheritdoc />
        public ISession? GetSessionForPeer(Guid peerId)
        {
            if (_peerToSession.TryGetValue(peerId, out var sessionId)
                && _sessions.TryGetValue(sessionId, out var session))
                return session;
            return null;
        }

        /// <inheritdoc />
        public ISession? GetSession(Guid sessionId)
            => _sessions.TryGetValue(sessionId, out var session) ? session : null;

        /// <inheritdoc />
        public ISession? GetSessionByName(string name)
        {
            foreach (var session in _sessions.Values)
                if (session.Name == name) return session;
            return null;
        }

        private void OnSessionDestroyed(ISession session)
        {
            // SessionDestroyed event is on DuneSession, not ISession
            if (session is DuneSession duneSession)
                duneSession.SessionDestroyed -= OnSessionDestroyed;
        }

        /// <summary>
        /// Disposes all sessions and clears all mappings. Idempotent.
        /// </summary>
        public void Dispose()
        {
            foreach (var session in _sessions.Values)
                session.Dispose();
            _sessions.Clear();
            _peerToSession.Clear();
        }
    }
}