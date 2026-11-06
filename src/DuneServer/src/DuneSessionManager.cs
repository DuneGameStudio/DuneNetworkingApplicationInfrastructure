using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using DuneApplication.Peer.Interfaces;
using DuneApplication.Session.Interfaces;

namespace DuneServer
{
    public sealed class DuneSessionManager : ISessionManager, IDisposable
    {
        private readonly object _lock = new object();
        private readonly IPeerManager _peerManager;
        private readonly ConcurrentDictionary<Guid, DuneSession> _sessions = new ConcurrentDictionary<Guid, DuneSession>();

        private readonly ConcurrentDictionary<Guid, Guid> _peerToSession = new ConcurrentDictionary<Guid, Guid>();

        public IReadOnlyCollection<ISession> Sessions => (IReadOnlyCollection<ISession>)_sessions.Values;

        public int SessionCount => _sessions.Count;

        public event Action<ISession>? SessionCreated;

        public event Action<ISession>? SessionDestroyed;

        public event Action<IManagedPeer, ISession, ISession>? PeerMoved;

        public DuneSessionManager(IPeerManager peerManager)
        {
            _peerManager = peerManager ?? throw new ArgumentNullException(nameof(peerManager));
        }

        public ISession Create(string name)
        {
            var session = new DuneSession(name);
            if (_sessions.TryAdd(session.SessionId, session))
            {
                session.SessionDestroyed += OnSessionDestroyed;
                SessionCreated?.Invoke(session);
                return session;
            }
            throw new InvalidOperationException(
                $"Cannot create session \"{name}\": session ID collision (GUID: {session.SessionId})");
        }

        public void Destroy(Guid sessionId)
        {
            DuneSession? session = null;

            lock (_lock)
            {
                if (!_sessions.TryRemove(sessionId, out session)) return;
                session.SessionDestroyed -= OnSessionDestroyed;
                foreach (var peer in session.Peers)
                    _peerToSession.TryRemove(peer.PeerId, out _);
                session.Dispose();
            }

            if (session != null)
                SessionDestroyed?.Invoke(session);
        }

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

                oldSession = GetSessionForPeer(peerId) as DuneSession;
                if (oldSession != null && oldSession != session)
                {
                    oldSession.RemovePeer(peer);
                    _peerToSession.TryRemove(peerId, out _);
                }
                session.AddPeer(peer);
                _peerToSession[peerId] = sessionId;
            }

            if (oldSession != null && oldSession != session
                && session.ContainsPeer(peerId))
                PeerMoved?.Invoke(peer!, oldSession, session);
        }

        public void RemovePeerFromSession(Guid peerId)
        {
            lock (_lock)
            {
                var session = GetSessionForPeer(peerId) as DuneSession;
                if (session != null)
                {
                    var member = session.Peers.FirstOrDefault(p => p.PeerId == peerId);
                    if (member != null) session.RemovePeer(member);
                    _peerToSession.TryRemove(peerId, out _);
                }
            }
        }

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

            if (oldSession != null && oldSession != newSession
                && newSession.ContainsPeer(peerId))
                PeerMoved?.Invoke(peer!, oldSession, newSession);
        }

        public ISession? GetSessionForPeer(Guid peerId)
        {
            if (_peerToSession.TryGetValue(peerId, out var sessionId)
                && _sessions.TryGetValue(sessionId, out var session))
                return session;
            return null;
        }

        public ISession? GetSession(Guid sessionId)
            => _sessions.TryGetValue(sessionId, out var session) ? session : null;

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

        public void Dispose()
        {
            foreach (var session in _sessions.Values)
            {
                session.Dispose();
            }
            _sessions.Clear();
            _peerToSession.Clear();
        }
    }
}