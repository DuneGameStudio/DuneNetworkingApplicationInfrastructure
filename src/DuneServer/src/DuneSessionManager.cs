using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using DuneApplication.Peer.Interfaces;
using DuneApplication.Session.Interfaces;

namespace DuneServer
{
    /// <summary>
    /// The registry of sessions and the peer→session map over them: create, destroy, place, move,
    /// remove, look up — and the announcements that keep an application's view of all that in step.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>Two tables, kept true together.</b> The sessions and the peer map are separate, and every
    /// operation that could pull them apart is closed by a subscription rather than by a rule: the
    /// manager listens for <see cref="ISession.PeerLeft"/> on every session it registers, so a peer
    /// removed straight through <see cref="ISession"/> — bypassing the manager entirely — still leaves
    /// the map corrected instead of pointing at a group that no longer holds it. A map that fixes
    /// itself survives an application's reasonable mistakes; a map that relies on being the only door
    /// does not.
    /// </para>
    /// <para>
    /// <b>Placement is one operation.</b> Adding to a session and moving are the same six steps behind
    /// both names, both firing <see cref="PeerMoved"/> only when the peer really is in the target
    /// afterwards. Two copies of those steps would drift the first time a rule was added to one of
    /// them, and a peer left in two sessions is a peer that receives its packets twice.
    /// </para>
    /// <para>
    /// <b>Locking and events.</b> One lock for both tables; announcements fire OUTSIDE it, because an
    /// application handler on <see cref="PeerMoved"/> is exactly the code that calls back into the
    /// manager, and a handler that deadlocks against its own event is a bug no test would have found
    /// until a server hung in production.
    /// </para>
    /// <para>
    /// <b>Who owns it.</b> The server, which also owns the <see cref="IPeerManager"/> it was built
    /// over. Destroying a peer ends its membership here (the server listens for the peer manager's
    /// disconnect), and destroying the manager destroys the sessions it registered.
    /// </para>
    /// </remarks>
    public sealed class DuneSessionManager : ISessionManager
    {
        private readonly object _lock = new object();
        private readonly IPeerManager _peerManager;
        private readonly ConcurrentDictionary<Guid, DuneSession> _sessions = new ConcurrentDictionary<Guid, DuneSession>();

        private readonly ConcurrentDictionary<Guid, Guid> _peerToSession = new ConcurrentDictionary<Guid, Guid>();

        // Per-session PeerLeft handlers, kept so they can be unsubscribed on destroy.
        // Subscribing is what keeps the mapping table honest even when the app
        // mutates a session DIRECTLY (ISession.RemovePeer bypasses the manager).
        private readonly ConcurrentDictionary<Guid, Action<IManagedPeer>> _peerLeftHandlers = new ConcurrentDictionary<Guid, Action<IManagedPeer>>();

        /// <inheritdoc/>
        public IReadOnlyCollection<ISession> Sessions => (IReadOnlyCollection<ISession>)_sessions.Values;

        /// <inheritdoc/>
        public int SessionCount => _sessions.Count;

        /// <inheritdoc/>
        public event Action<ISession>? SessionCreated;

        /// <inheritdoc/>
        public event Action<ISession>? SessionDestroyed;

        /// <inheritdoc/>
        public event Action<IManagedPeer, ISession, ISession>? PeerMoved;

        /// <summary>
        /// Makes a manager over the peer set a server is currently serving.
        /// </summary>
        /// <param name="peerManager">
        /// Where a peer identity is checked before it is placed anywhere: a mapping to a peer the
        /// server has already ended would be a session holding a ghost.
        /// </param>
        public DuneSessionManager(IPeerManager peerManager)
        {
            _peerManager = peerManager ?? throw new ArgumentNullException(nameof(peerManager));
        }

        /// <inheritdoc/>
        public ISession Create(string name)
        {
            var session = new DuneSession(name);
            if (_sessions.TryAdd(session.SessionId, session))
            {
                var sessionId = session.SessionId;
                Action<IManagedPeer> onPeerLeft = peer => UnmapPeerIfMapped(sessionId, peer.PeerId);
                _peerLeftHandlers[sessionId] = onPeerLeft;
                session.PeerLeft += onPeerLeft;
                session.SessionDestroyed += OnSessionDestroyed;
                SessionCreated?.Invoke(session);
                return session;
            }
            throw new InvalidOperationException(
                $"Cannot create session \"{name}\": session ID collision (GUID: {session.SessionId})");
        }

        // A peer left this session: clear the mapping, but only if it still points
        // HERE — a peer that already moved elsewhere keeps its new mapping. Safe to
        // call reentrantly from inside manager operations (the lock is reentrant and
        // the condition is the guard).
        private void UnmapPeerIfMapped(Guid sessionId, Guid peerId)
        {
            lock (_lock)
            {
                if (_peerToSession.TryGetValue(peerId, out var mapped) && mapped == sessionId)
                    _peerToSession.TryRemove(peerId, out _);
            }
        }

        private void ClearMappings(DuneSession session)
        {
            foreach (var peer in session.Peers)
            {
                if (_peerToSession.TryGetValue(peer.PeerId, out var mapped) && mapped == session.SessionId)
                    _peerToSession.TryRemove(peer.PeerId, out _);
            }
        }

        /// <inheritdoc/>
        public void Destroy(Guid sessionId)
        {
            DuneSession? session = null;

            lock (_lock)
            {
                if (!_sessions.TryRemove(sessionId, out session)) return;
                DetachHandlers(session);
                ClearMappings(session);
                session.Dispose();
            }

            if (session != null)
                SessionDestroyed?.Invoke(session);
        }

        private void DetachHandlers(DuneSession session)
        {
            session.SessionDestroyed -= OnSessionDestroyed;
            if (_peerLeftHandlers.TryRemove(session.SessionId, out var onPeerLeft))
                session.PeerLeft -= onPeerLeft;
        }

        /// <inheritdoc/>
        public void AddPeerToSession(Guid peerId, Guid sessionId) => MovePeerTo(peerId, sessionId);

        /// <inheritdoc/>
        public void MovePeer(Guid peerId, Guid newSessionId) => MovePeerTo(peerId, newSessionId);

        // Placing a peer has always meant taking it out of whichever session held it, which is why
        // adding and moving are this one method: two copies of the same six steps would drift the
        // moment a rule is added to one of them, and a peer left in two sessions is a peer that
        // gets its packets twice.
        //
        // The move is announced outside the lock, because an application handler on PeerMoved may
        // call back into the manager, and only after checking that the peer is actually in the
        // target now: a session destroyed between the two looks has already taken the peer out of
        // itself, and announcing an arrival that did not happen would send the handler chasing a
        // peer that is in neither session.
        private void MovePeerTo(Guid peerId, Guid sessionId)
        {
            DuneSession? target;
            IManagedPeer? peer;
            DuneSession? origin;

            lock (_lock)
            {
                if (!_sessions.TryGetValue(sessionId, out target)) return;
                peer = _peerManager.GetPeer(peerId);
                if (peer == null) return;

                origin = GetSessionForPeer(peerId) as DuneSession;
                if (origin != null && origin != target)
                {
                    origin.RemovePeer(peer);
                    _peerToSession.TryRemove(peerId, out _);
                }
                target.AddPeer(peer);
                _peerToSession[peerId] = sessionId;
            }

            if (origin != null && origin != target
                && target.ContainsPeer(peerId))
                PeerMoved?.Invoke(peer!, origin, target);
        }

        /// <inheritdoc/>
        public void RemovePeerFromSession(Guid peerId)
        {
            lock (_lock)
            {
                var session = GetSessionForPeer(peerId) as DuneSession;
                if (session != null)
                {
                    // The member instance is what RemovePeer takes, so the collection has to be
                    // searched. Searched by hand rather than with FirstOrDefault+lambda on purpose:
                    // the lambda captures peerId, so every call built a closure, a LINQ iterator and
                    // the enumerator the dictionary hands out anyway, to scan a list that is usually
                    // empty and always short. Same element, same order, nothing allocated.
                    foreach (var member in session.Peers)
                    {
                        if (member.PeerId == peerId)
                        {
                            session.RemovePeer(member);
                            break;
                        }
                    }
                    _peerToSession.TryRemove(peerId, out _);
                }
            }
        }

        /// <inheritdoc/>
        public ISession? GetSessionForPeer(Guid peerId)
        {
            if (_peerToSession.TryGetValue(peerId, out var sessionId)
                && _sessions.TryGetValue(sessionId, out var session))
                return session;
            return null;
        }

        /// <inheritdoc/>
        public ISession? GetSession(Guid sessionId)
            => _sessions.TryGetValue(sessionId, out var session) ? session : null;

        /// <inheritdoc/>
        public ISession? GetSessionByName(string name)
        {
            foreach (var session in _sessions.Values)
                if (session.Name == name) return session;
            return null;
        }

        // A session destroyed DIRECTLY (session.Destroy()/Dispose() bypassing the
        // manager): heal the manager's records so no ghost entry or stale mapping
        // survives, and surface the destroy through the manager event like the
        // manager path does. Runs while membership is still observable (DuneSession
        // notifies before clearing).
        private void OnSessionDestroyed(ISession session)
        {
            DetachHandlers((DuneSession)session);
            lock (_lock)
            {
                _sessions.TryRemove(session.SessionId, out _);
                ClearMappings((DuneSession)session);
            }
            SessionDestroyed?.Invoke(session);
        }

        /// <summary>
        /// Takes every session down without announcing any of them, and forgets every mapping.
        /// </summary>
        public void Dispose()
        {
            foreach (var session in _sessions.Values)
            {
                // Detach first: manager disposal is teardown, not a per-session
                // destroy announcement.
                DetachHandlers(session);
                session.Dispose();
            }
            _sessions.Clear();
            _peerToSession.Clear();
        }
    }
}