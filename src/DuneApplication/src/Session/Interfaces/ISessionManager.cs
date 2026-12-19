using System;
using System.Collections.Generic;
using DuneApplication.Peer.Interfaces;

namespace DuneApplication.Session.Interfaces
{
    // The session interfaces live in DuneApplication next to IManagedPeer (the
    // session's content type); DuneServer supplies the implementations
    // (DuneSessionManager / DuneSession). DuneClient does not use sessions.
    /// <summary>
    /// The sessions that exist, and the only place peer membership may move between them.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The manager keeps a peer-to-session map beside the sessions themselves, so the two
    /// views can never disagree: they are written together under one lock, and a peer is in
    /// at most one session. That is also why membership changes are made here and not on
    /// <see cref="ISession"/> directly — moving a peer by hand would leave the map
    /// pointing at a session that no longer has it.
    /// </para>
    /// <para>
    /// Sessions are destroyed, never merely emptied: <see cref="Destroy"/> unmaps every
    /// member as well as ending the session, because a session with no members is the
    /// application's business, not a state the manager should be holding a map for.
    /// </para>
    /// </remarks>
    public interface ISessionManager : IDisposable
    {
        /// <summary>A snapshot of the sessions that exist now.</summary>
        IReadOnlyCollection<ISession> Sessions { get; }

        /// <summary>How many sessions exist now.</summary>
        int SessionCount { get; }

        /// <summary>Raised after the session is registered, so a handler can find it by id.</summary>
        event Action<ISession>? SessionCreated;

        /// <summary>Raised after the session is unregistered and its peer mappings cleared.</summary>
        event Action<ISession>? SessionDestroyed;

        /// <summary>
        /// Raised when a peer moved from one session to another, with the peer and both
        /// sessions. A peer joining for the first time is not a move and fires nothing here;
        /// that is <c>ISession.PeerJoined</c>.
        /// </summary>
        event Action<IManagedPeer, ISession, ISession>? PeerMoved;

        /// <summary>
        /// Creates and registers a session. Names need not be unique — the identity is the
        /// session's <see cref="ISession.SessionId"/>.
        /// </summary>
        ISession Create(string name);

        /// <summary>
        /// Ends a session: unmaps its peers first, then destroys it, so nothing is left
        /// mapped to a session that no longer exists. Not a member? Nothing happens.
        /// </summary>
        void Destroy(Guid sessionId);

        /// <summary>
        /// Puts a peer into a session, taking it out of whichever session held it — which makes
        /// this a move, and the one that <see cref="MovePeer"/> is. Both fire
        /// <see cref="PeerMoved"/>, and both fire it only when the peer really is in the target
        /// afterwards: a peer that is already there stays put and says nothing, and a peer or
        /// session that has stopped existing is a silent no-op, because either may have stopped
        /// existing a moment ago.
        /// </summary>
        void AddPeerToSession(Guid peerId, Guid sessionId);

        /// <summary>
        /// Takes a peer out of its session and forgets the mapping. Does not disconnect the
        /// peer: leaving a group is not leaving the server.
        /// </summary>
        void RemovePeerFromSession(Guid peerId);

        /// <summary>
        /// <see cref="AddPeerToSession"/> under the name that says what happens: one door, two
        /// handles, and a caller may use whichever reads better where it is written. Same rules,
        /// same <see cref="PeerMoved"/>, same silence when nothing moved.
        /// </summary>
        void MovePeer(Guid peerId, Guid newSessionId);

        /// <summary>The session a peer is in, or <c>null</c> if it is in none.</summary>
        ISession? GetSessionForPeer(Guid peerId);

        /// <summary>The session with this id, or <c>null</c>.</summary>
        ISession? GetSession(Guid sessionId);

        /// <summary>
        /// A session carrying this name. Names are not unique, so a hit is "one of them",
        /// not "the only one": code that needs a particular session keys on its id.
        /// </summary>
        ISession? GetSessionByName(string name);
    }
}