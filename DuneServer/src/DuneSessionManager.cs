using System;
using System.Collections.Generic;
using DuneApplication.Peer.Interfaces;
using DuneApplication.Session.Interfaces;

namespace DuneServer
{
    public sealed class DuneSessionManager : ISessionManager, IDisposable
    {
        private readonly Dictionary<Guid, DuneSession> _sessions = new Dictionary<Guid, DuneSession>();
        private readonly Dictionary<Guid, Guid> _peerToSession = new Dictionary<Guid, Guid>();
        private readonly object _lock = new object();
        private readonly DunePeerManager _peerManager;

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
        public int SessionCount => _sessions.Count;

        public event Action<ISession>? SessionCreated;
        public event Action<ISession>? SessionDestroyed;
        public event Action<IManagedPeer, ISession, ISession>? PeerMoved;

        public DuneSessionManager(DunePeerManager peerManager)
        {
            _peerManager = peerManager;
        }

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

        public void AddPeerToSession(Guid peerId, Guid sessionId)
        {
            IManagedPeer? peer;
            DuneSession? oldSession;
            DuneSession? newSession;
            Guid? oldSessionId = null;
            bool isMove = false;

            lock (_lock)
            {
                if (!_sessions.TryGetValue(sessionId, out newSession))
                    return;
                peer = _peerManager.FindByPredicate(p => p.PeerId == peerId);
                if (peer == null)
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

        public void RemovePeerFromSession(Guid peerId)
        {
            Guid sessionId = Guid.Empty;
            IManagedPeer? peer;
            lock (_lock)
            {
                if (!_peerToSession.TryGetValue(peerId, out sessionId))
                    return;
                _peerToSession.Remove(peerId);
                peer = _peerManager.FindByPredicate(p => p.PeerId == peerId);
                if (peer != null)
                {
                    _sessions.TryGetValue(sessionId, out var session);
                    session?.RemovePeer(peer);
                }
            }
        }

        public void MovePeer(Guid peerId, Guid newSessionId)
        {
            IManagedPeer? peer;
            DuneSession? oldSession;
            DuneSession? newSession;
            Guid oldSessionId = Guid.Empty;
            bool isMove = false;

            lock (_lock)
            {
                if (!_sessions.TryGetValue(newSessionId, out newSession))
                    return;
                peer = _peerManager.FindByPredicate(p => p.PeerId == peerId);
                if (peer == null)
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

        public ISession? GetSession(Guid sessionId)
        {
            DuneSession? session;
            lock (_lock)
            {
                _sessions.TryGetValue(sessionId, out session);
            }
            return session;
        }

        private void OnSessionDestroyed(DuneSession session)
        {
            Guid sessionId = session.SessionId;
            lock (_lock)
            {
                _sessions.Remove(sessionId);
            }
            SessionDestroyed?.Invoke(session);

            lock (_lock)
            {
                var peersToRemove = new List<Guid>();
                foreach (var kvp in _peerToSession)
                {
                    if (kvp.Value == session.SessionId)
                        peersToRemove.Add(kvp.Key);
                }
                foreach (var peerId in peersToRemove)
                    _peerToSession.Remove(peerId);
            }
        }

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