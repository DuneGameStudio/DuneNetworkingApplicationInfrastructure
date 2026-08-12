using System;
using System.Collections.Generic;

namespace DuneApplication.Peer.Interfaces
{
    /// <summary>
    /// Server-side manager for multiple connected peers.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Maintains a collection of <see cref="IManagedPeer"/> instances,
    /// provides query methods, and fires events on peer lifecycle changes.
    /// </para>
    /// </remarks>
    public interface IPeerManager : IDisposable
    {
        /// <summary>Gets all currently connected peers.</summary>
        IReadOnlyCollection<IManagedPeer> Peers { get; }

        /// <summary>Gets the number of connected peers.</summary>
        int PeerCount { get; }

        /// <summary>Raised when a new peer connects.</summary>
        event Action<IManagedPeer>? PeerConnected;

        /// <summary>Raised when a peer disconnects.</summary>
        event Action<IManagedPeer, DisconnectReason>? PeerDisconnected;

        /// <summary>
        /// Disconnects a specific peer.
        /// </summary>
        /// <remarks>
        /// <para>
        /// Disconnects the peer, disposes it, removes it from the managed collection,
        /// and fires <see cref="PeerDisconnected"/>. Does nothing if the peer is not found.
        /// </para>
        /// </remarks>
        /// <param name="peerId">The ID of the peer to disconnect.</param>
        /// <param name="reason">The reason for disconnecting.</param>
        void DisconnectPeer(Guid peerId, DisconnectReason reason);

        /// <summary>
        /// Disconnects all currently connected peers. Fires <see cref="PeerDisconnected"/>
        /// for each before disposing. Idempotent.
        /// </summary>
        /// <param name="reason">The reason for disconnecting.</param>
        void DisconnectAll(DisconnectReason reason);

        /// <summary>
        /// Gets the managed peer with the specified ID.
        /// </summary>
        /// <param name="peerId">The ID of the peer to retrieve.</param>
        /// <returns>The matching peer, or null if not found.</returns>
        IManagedPeer? GetPeer(Guid peerId);

        /// <summary>
        /// Finds the first peer matching a predicate.
        /// </summary>
        /// <param name="predicate">The condition to match.</param>
        /// <returns>The matching peer, or null if none found.</returns>
        IManagedPeer? FindByPredicate(Predicate<IManagedPeer> predicate);

        /// <summary>
        /// Finds all peers matching a predicate.
        /// </summary>
        /// <param name="predicate">The condition to match.</param>
        /// <returns>A collection of matching peers.</returns>
        IReadOnlyCollection<IManagedPeer> FindByPredicateAll(Predicate<IManagedPeer> predicate);
    }
}