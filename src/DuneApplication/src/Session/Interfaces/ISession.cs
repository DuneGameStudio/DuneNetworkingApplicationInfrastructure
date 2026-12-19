using System;
using System.Collections.Generic;
using DuneApplication.Peer.Interfaces;

namespace DuneApplication.Session.Interfaces
{
    /// <summary>
    /// A named group of peers, owned by the application and held by a
    /// <see cref="ISessionManager"/>.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Membership only: a session never sends, never arms a receive, and never closes a
    /// peer. Adding a peer that is already in another session moves it, and that is done by
    /// the manager, which is where the "left one, joined the other" bookkeeping lives.
    /// </para>
    /// <para>
    /// Two teardowns, deliberately different in shape: <see cref="RemovePeer"/> reports one
    /// departure (<see cref="PeerLeft"/>), while <see cref="Destroy"/> reports the loss of
    /// the group (<see cref="SessionDestroyed"/>) and fires no per-peer event — the whole
    /// session is gone, and a handler told so once needs forty departure notices less.
    /// </para>
    /// </remarks>
    public interface ISession : IDisposable
    {
        /// <summary>Identity, assigned at creation. Names are not unique; this is.</summary>
        Guid SessionId { get; }

        /// <summary>The application's own label, used for lookups and nothing else.</summary>
        string Name { get; }

        /// <summary>
        /// The current members. Reading it builds a fresh collection object over the live
        /// membership — the contents are whatever membership is when you enumerate, but the
        /// wrapper is new each time, so take it once outside a loop rather than every turn.
        /// </summary>
        IReadOnlyCollection<IManagedPeer> Peers { get; }

        /// <summary>Current member count.</summary>
        int PeerCount { get; }

        /// <summary>Raised after a peer is a member, so a handler can see it in <see cref="Peers"/>.</summary>
        event Action<IManagedPeer>? PeerJoined;

        /// <summary>Raised after a peer stops being a member — including when the manager unmaps it.</summary>
        event Action<IManagedPeer>? PeerLeft;

        /// <summary>
        /// Raised once when the session is destroyed, while membership is still readable:
        /// a handler is expected to use that last look (the manager clears its peer
        /// mappings from it).
        /// </summary>
        event Action<ISession>? SessionDestroyed;

        /// <summary>Adds a peer. Adding a member twice is a no-op, not an error.</summary>
        void AddPeer(IManagedPeer peer);

        /// <summary>
        /// Removes a peer from this session. Does not disconnect it — leaving a group is
        /// not leaving the server.
        /// </summary>
        /// <returns><c>false</c> if the peer was not a member.</returns>
        bool RemovePeer(IManagedPeer peer);

        /// <summary>Membership test by id, without holding on to the peer.</summary>
        bool ContainsPeer(Guid peerId);

        /// <summary>
        /// Ends the session: fires <see cref="SessionDestroyed"/> once, then drops every
        /// member without disconnecting any of them. Idempotent, and <c>Dispose()</c> on an
        /// <see cref="ISession"/> is this same call.
        /// </summary>
        void Destroy();
    }
}