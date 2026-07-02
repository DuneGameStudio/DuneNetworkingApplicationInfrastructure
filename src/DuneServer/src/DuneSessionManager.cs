using System;
using System.Collections.Generic;
using DuneApplication.Peer.Interfaces;
using DuneApplication.Session.Interfaces;

namespace DuneServer
{
    /// <summary>
    /// Session manager that orchestrates session CRUD and peer-to-session mappings.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Maintains two dictionaries: sessions keyed by <c>Guid</c> and a peer-to-session mapping.
    /// All mutations are protected by a single lock.
    /// </para>
    /// <para>
    /// <see cref="AddPeerToSession"/> and <see cref="MovePeer"/> handle the common case of
    /// moving a peer that already belongs to a session — they remove the peer from the old session
    /// and fire <see cref="PeerMoved"/> with both old and new session references.
    /// </para>
    /// </remarks>
    public sealed class DuneSessionManager : ISessionManager, IDisposable
    {
        private readonly Dictionary<Guid, DuneSession> _sessions = new Dictionary<Guid, DuneSession>();
        private readonly Dictionary<Guid, Guid> _peerToSession = new Dictionary<Guid, Guid>();
        private readonly object _lock = new object();
        private readonly DunePeerManager _peerManager;

        /// <inheritdoc />
        public IReadOnlyCollection<ISession> Sessions
        {
            get
            {
                lock (_lock)
                {
                    return new List<ISession>(_sessions.Values);
                }
            }
        }

        /// <inheritdoc />
        public int SessionCount
        {
            get
            {
                lock (_lock) return _sessions.Count;
            }
        }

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
            _peerManager = peerManager;
        }

        /// <inheritdoc />
        public ISession Create(string name, IDictionary<string, object?>? metadata = null)
        {
            var session = new DuneSession(name, metadata);
            lock (_lock)
            {
                _sessions[session.SessionId] = session;
            }
            session.SessionDestroyed += OnSessionDestroyed;
            SessionCreated?.Invoke(session);
            return session;
        }

        /// <inheritdoc />
        public void Destroy(Guid sessionId)
        {
            DuneSession? session;
            lock (_lock)
            {
                if (!_sessions.Remove(sessionId, out session))
                    return;
            }
            session!.Dispose();
        }

        /// <inheritdoc />
        public void AddPeerToSession(Guid peerId, Guid sessionId)
        {
            // Resolve peer outside lock to avoid nested lock acquisition (SM → PM ordering risk)
            var peer = _peerManager.FindByPredicate(p => p.PeerId == peerId);
            if (peer == null)
                return;

            DuneSession? oldSession;
            DuneSession? newSession;
            Guid? oldSessionId = null;
            bool isMove = false;

            lock (_lock)
            {
                if (!_sessions.TryGetValue(sessionId, out newSession))
                    return;

                if (_peerToSession.TryGetValue(peerId, out var currentSessionId))
                {
                    oldSessionId = currentSessionId;
                    isMove = true;
                }
                _peerToSession[peerId] = sessionId;

                if (isMove)
                {
                    _sessions.TryGetValue(oldSessionId!.Value, out oldSession);
                    oldSession!.RemovePeer(peer);
                }

                newSession.AddPeer(peer);
            }

            if (isMove)
            {
                lock (_lock)
                {
                    _sessions.TryGetValue(oldSessionId!.Value, out oldSession);
                }
                PeerMoved?.Invoke(peer, oldSession!, newSession);
            }
        }

        /// <inheritdoc />
        public void RemovePeerFromSession(Guid peerId)
        {
            // Resolve peer outside lock to avoid nested lock acquisition
            var peer = _peerManager.FindByPredicate(p => p.PeerId == peerId);

            Guid sessionId = Guid.Empty;
            lock (_lock)
            {
                if (!_peerToSession.TryGetValue(peerId, out sessionId))
                    return;
                _peerToSession.Remove(peerId);
                if (peer != null)
                {
                    _sessions.TryGetValue(sessionId, out var session);
                    session?.RemovePeer(peer);
                }
            }
        }

        /// <inheritdoc />
        public void MovePeer(Guid peerId, Guid newSessionId)
        {
            // Resolve peer outside lock to avoid nested lock acquisition
            var peer = _peerManager.FindByPredicate(p => p.PeerId == peerId);
            if (peer == null)
                return;

            DuneSession? oldSession;
            DuneSession? newSession;
            Guid oldSessionId = Guid.Empty;
            bool isMove = false;

            lock (_lock)
            {
                if (!_sessions.TryGetValue(newSessionId, out newSession))
                    return;

                if (_peerToSession.TryGetValue(peerId, out oldSessionId))
                {
                    _sessions.TryGetValue(oldSessionId, out oldSession);
                    isMove = true;
                    _peerToSession[peerId] = newSessionId;
                    oldSession.RemovePeer(peer);
                }
                else
                {
                    _peerToSession[peerId] = newSessionId;
                }

                newSession.AddPeer(peer);
            }

            if (isMove)
            {
                lock (_lock)
                {
                    _sessions.TryGetValue(oldSessionId, out oldSession);
                }
                PeerMoved?.Invoke(peer, oldSession!, newSession);
            }
        }

        /// <inheritdoc />
        public ISession? GetSessionForPeer(Guid peerId)
        {
            Guid sessionId = Guid.Empty;
            lock (_lock)
            {
                if (!_peerToSession.TryGetValue(peerId, out sessionId))
                    return null;
                _sessions.TryGetValue(sessionId, out var session);
                return session;
            }
        }

        /// <inheritdoc />
        public ISession? GetSession(Guid sessionId)
        {
            DuneSession? session;
            lock (_lock)
            {
                _sessions.TryGetValue(sessionId, out session);
            }
            return session;
        }

        /// <summary>
        /// Handler invoked when a session is destroyed: removes the session from the collection,
        /// clears all peer-to-session mappings pointing to it, and fires <see cref="SessionDestroyed"/>.
        /// </summary>
        /// <param name="session">The session that was destroyed.</param>
        private void OnSessionDestroyed(ISession session)
        {
            Guid sessionId = session.SessionId;
            lock (_lock)
            {
                _sessions.Remove(sessionId);
                var peersToRemove = new List<Guid>();
                foreach (var kvp in _peerToSession)
                {
                    if (kvp.Value == sessionId)
                        peersToRemove.Add(kvp.Key);
                }
                foreach (var peerId in peersToRemove)
                    _peerToSession.Remove(peerId);
            }
            SessionDestroyed?.Invoke(session);
        }

        /// <summary>
        /// Disposes all sessions and clears all mappings. Idempotent.
        /// </summary>
        public void Dispose()
        {
            lock (_lock)
            {
                foreach (var session in _sessions.Values)
                    session.Dispose();
                _sessions.Clear();
                _peerToSession.Clear();
            }
        }
    }
}