using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;

namespace DuneServer
{
    /// <summary>
    /// Server-side peer manager that tracks connected peers and supports predicate-based lookup.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Maintains a thread-safe set of <see cref="IManagedPeer"/> instances using ConcurrentDictionary.
    /// Fires <see cref="PeerConnected"/> and <see cref="PeerDisconnected"/> events
    /// when peers are added or removed.
    /// </para>
    /// <para>
    /// All operations are lock-free using ConcurrentDictionary.
    /// </para>
    /// </remarks>
    public sealed class DunePeerManager : IPeerManager
    {
        private readonly ConcurrentDictionary<Guid, IManagedPeer> _peers = new ConcurrentDictionary<Guid, IManagedPeer>();

        /// <inheritdoc />
        public IReadOnlyCollection<IManagedPeer> Peers => (IReadOnlyCollection<IManagedPeer>)_peers.Values;

        /// <inheritdoc />
        public int PeerCount => _peers.Count;

        /// <inheritdoc />
        public event Action<IManagedPeer>? PeerConnected;

        /// <inheritdoc />
        public event Action<IManagedPeer, DisconnectReason>? PeerDisconnected;

        /// <inheritdoc />
        public void DisconnectPeer(Guid peerId, DisconnectReason reason)
        {
            if (_peers.TryRemove(peerId, out var peerToRemove))
            {
                peerToRemove.DisconnectAsync(reason);
                // Dispose outside to avoid deadlock if dispose calls back
                peerToRemove.Dispose();
                NotifyPeerDisconnected(peerToRemove, reason);
            }
        }

        /// <inheritdoc />
        public IManagedPeer? GetPeer(Guid peerId)
        {
            _peers.TryGetValue(peerId, out var peer);
            return peer;
        }

        /// <inheritdoc />
        public IManagedPeer? FindByPredicate(Predicate<IManagedPeer> predicate)
        {
            foreach (var peer in _peers.Values)
                if (predicate(peer)) return peer;
            return null;
        }

        /// <inheritdoc />
        public IReadOnlyCollection<IManagedPeer> FindByPredicateAll(Predicate<IManagedPeer> predicate)
        {
            var list = new List<IManagedPeer>();
            foreach (var peer in _peers.Values)
                if (predicate(peer)) list.Add(peer);
            return list;
        }

        /// <summary>Adds a peer to the managed collection and fires <see cref="PeerConnected"/>.</summary>
        /// <param name="peer">The peer to add.</param>
        public void AddPeer(IManagedPeer peer)
        {
            if (_peers.TryAdd(peer.PeerId, peer))
                PeerConnected?.Invoke(peer);
        }

        /// <summary>Removes a peer from the managed collection and fires <see cref="PeerDisconnected"/>.</summary>
        /// <param name="peer">The peer to remove.</param>
        public void RemovePeer(IManagedPeer peer)
        {
            if (_peers.TryRemove(peer.PeerId, out var removed))
                PeerDisconnected?.Invoke(removed, DisconnectReason.None);
        }

        /// <summary>Notifies subscribers of peer disconnection with a specific reason.</summary>
        /// <param name="peer">The peer that disconnected.</param>
        /// <param name="reason">The disconnect reason.</param>
        internal void NotifyPeerDisconnected(IManagedPeer peer, DisconnectReason reason)
        {
            PeerDisconnected?.Invoke(peer, reason);
        }

        /// <summary>
        /// Disposes all managed peers and clears the collection. Idempotent.
        /// </summary>
        public void Dispose()
        {
            foreach (var peer in _peers.Values)
                peer.Dispose();
            _peers.Clear();
        }
    }
}