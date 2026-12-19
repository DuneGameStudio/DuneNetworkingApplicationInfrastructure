using System;
using System.Collections.Generic;

namespace DuneApplication.Peer.Interfaces
{
    /// <summary>
    /// The set of peers a server is currently holding, and the ways to end them.
    /// </summary>
    /// <remarks>
    /// Membership is what this owns; connections are owned by the peers themselves. A peer
    /// leaves the set when it is removed — by an application call or by the server's own
    /// teardown — and the removal is what fires <see cref="PeerDisconnected"/>, exactly
    /// once, before the peer is disposed.
    /// </remarks>
    public interface IPeerManager : IDisposable
    {
        /// <summary>A snapshot of the current members; mutating it does not change membership.</summary>
        IReadOnlyCollection<IManagedPeer> Peers { get; }

        /// <summary>Current member count.</summary>
        int PeerCount { get; }

        /// <summary>Raised once a peer has been added, after it is visible in <see cref="Peers"/>.</summary>
        event Action<IManagedPeer>? PeerConnected;

        /// <summary>
        /// Raised once when a peer leaves, with the reason, before that peer is disposed —
        /// which is what makes it safe for a handler to read the peer's state and then let
        /// it go.
        /// </summary>
        event Action<IManagedPeer, DisconnectReason>? PeerDisconnected;

        /// <summary>
        /// Removes one peer and disposes it. Silently does nothing when the id is not a
        /// member: the peer may already have died on its own, and an application acting on
        /// stale information is the normal case here, not an error.
        /// </summary>
        void DisconnectPeer(Guid peerId, DisconnectReason reason);

        /// <summary>
        /// Removes and disposes every member, reporting each one. Used by shutdown, where
        /// the whole server is going away at once.
        /// </summary>
        void DisconnectAll(DisconnectReason reason);

        /// <summary>The peer with this id, or <c>null</c> if it is not (or no longer) a member.</summary>
        IManagedPeer? GetPeer(Guid peerId);

        /// <summary>
        /// The first member matching <paramref name="predicate"/>, scanning in no defined
        /// order. The predicate runs on the caller's thread over peers that other threads
        /// may be tearing down, so it must not block and must not throw.
        /// </summary>
        IManagedPeer? FindByPredicate(Predicate<IManagedPeer> predicate);

        /// <summary>Every member matching <paramref name="predicate"/>, as a new list.</summary>
        IReadOnlyCollection<IManagedPeer> FindByPredicateAll(Predicate<IManagedPeer> predicate);
    }
}