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
        private readonly object _lock = new object();
        private readonly IPeerManager _peerManager;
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
        public DuneSessionManager(IPeerManager peerManager)
        {
            _peerManager = peerManager ?? throw new ArgumentNullException(nameof(peerManager));
        }

        /// <inheritdoc />
        public ISession Create(string name)
        {
            var session = new DuneSession(name);
            if (_sessions.TryAdd(session.SessionId, session))
            {
                session.SessionDestroyed += OnSessionDestroyed;
                SessionCreated?.Invoke(session);
                return session;
            }
            // Defensive: Guid collision is virtually impossible (1 in 2^128)
            throw new InvalidOperationException(
                $"Cannot create session \"{name}\": session ID collision (GUID: {session.SessionId})");
        }

        /// <inheritdoc />
        public void Destroy(Guid sessionId)
        {
            DuneSession? session = null;

            lock (_lock)
            {
                if (!_sessions.TryRemove(sessionId, out session)) return;
                session.SessionDestroyed -= OnSessionDestroyed;
                // Remove all peer→session mappings for this session
                foreach (var peer in session.Peers)
                    _peerToSession.TryRemove(peer.PeerId, out _);
                session.End();
                session.Dispose();
            }

            // Fire manager event outside lock
            if (session != null)
                SessionDestroyed?.Invoke(session);
        }

        /// <inheritdoc />
        public void AddPeerToSession(Guid peerId, Guid sessionId)
        {
            DuneSession? session = null;
            IManagedPeer? peer = null;
            DuneSession? oldSession = null;

            lock (_lock)
            {
                if (!_sessions.TryGetValue(sessionId, out session)) return;
                peer = _peerManager.GetPeer(peerId);
                if (peer == null) return;

                // Remove from old session if any (DuneSession tracks its own peers)
                oldSession = GetSessionForPeer(peerId) as DuneSession;
                if (oldSession != null && oldSession != session)
                {
                    oldSession.RemovePeer(peer);
                    _peerToSession.TryRemove(peerId, out _);
                }
                session.AddPeer(peer);
                _peerToSession[peerId] = sessionId;
            }

            // Fire events outside lock to prevent deadlock if subscriber calls back.
            // Verify the peer is still in the session — another thread may have
            // removed or moved it between our lock release and this point.
            if (oldSession != null && oldSession != session
                && session.ContainsPeer(peerId))
                PeerMoved?.Invoke(peer!, oldSession, session);
        }

        /// <inheritdoc />
        public void RemovePeerFromSession(Guid peerId)
        {
            lock (_lock)
            {
                var session = GetSessionForPeer(peerId) as DuneSession;
                if (session != null)
                {
                    // Resolve peer from the session's own membership — not the peer manager.
                    // The peer may already be removed from the peer manager.
                    var member = session.Peers.FirstOrDefault(p => p.PeerId == peerId);
                    if (member != null) session.RemovePeer(member);
                    _peerToSession.TryRemove(peerId, out _);
                }
            }
        }

        /// <inheritdoc />
        public void MovePeer(Guid peerId, Guid newSessionId)
        {
            DuneSession? newSession = null;
            IManagedPeer? peer = null;
            DuneSession? oldSession = null;

            lock (_lock)
            {
                if (!_sessions.TryGetValue(newSessionId, out newSession)) return;
                peer = _peerManager.GetPeer(peerId);
                if (peer == null) return;

                oldSession = GetSessionForPeer(peerId) as DuneSession;
                if (oldSession != null && oldSession != newSession)
                {
                    oldSession.RemovePeer(peer);
                    _peerToSession.TryRemove(peerId, out _);
                }
                newSession.AddPeer(peer);
                _peerToSession[peerId] = newSessionId;
            }

            // Fire events outside lock to prevent deadlock if subscriber calls back.
            // Verify the peer is still in the session — another thread may have
            // removed or moved it between our lock release and this point.
            if (oldSession != null && oldSession != newSession
                && newSession.ContainsPeer(peerId))
                PeerMoved?.Invoke(peer!, oldSession, newSession);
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
            session.SessionDestroyed -= OnSessionDestroyed;
        }

        /// <summary>
        /// Disposes all sessions and clears all mappings. Idempotent.
        /// </summary>
        public void Dispose()
        {
            foreach (var session in _sessions.Values)
            {
                session.End();
                session.Dispose();
            }
            _sessions.Clear();
            _peerToSession.Clear();
        }
    }
}