using System;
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
    /// Maintains a thread-safe set of <see cref="IManagedPeer"/> instances.
    /// Fires <see cref="PeerConnected"/> and <see cref="PeerDisconnected"/> events
    /// when peers are added or removed.
    /// </para>
    /// <para>
    /// <see cref="DisconnectPeer"/> disposes the peer outside the lock to avoid deadlocks
    /// if the peer's dispose path tries to acquire the same lock.
    /// </para>
    /// </remarks>
    public sealed class DunePeerManager : IPeerManager
    {
        private readonly HashSet<IManagedPeer> _peers = new HashSet<IManagedPeer>();
        private readonly object _lock = new object();

        /// <inheritdoc />
        public IReadOnlyCollection<IManagedPeer> Peers
        {
            get
            {
                lock (_lock)
                    return new List<IManagedPeer>(_peers);
            }
        }

        /// <inheritdoc />
        public int PeerCount
        {
            get
            {
                lock (_lock) return _peers.Count;
            }
        }

        /// <inheritdoc />
        public event Action<IManagedPeer>? PeerConnected;

        /// <inheritdoc />
        public event Action<IManagedPeer, DisconnectReason>? PeerDisconnected;

        /// <inheritdoc />
        public void DisconnectPeer(Guid peerId, DisconnectReason reason)
        {
            IManagedPeer? peerToRemove = null;
            lock (_lock)
            {
                peerToRemove = _peers.FirstOrDefault(p => p.PeerId == peerId);
                if (peerToRemove != null)
                    peerToRemove.DisconnectAsync(reason);
            }
            // Dispose outside lock to avoid deadlocks
            peerToRemove?.Dispose();
            RemovePeer(peerToRemove!);
        }

        /// <inheritdoc />
        public IManagedPeer? FindByPredicate(Predicate<IManagedPeer> predicate)
        {
            lock (_lock)
                return _peers.FirstOrDefault(p => predicate(p));
        }

        /// <inheritdoc />
        public IReadOnlyCollection<IManagedPeer> FindByPredicateAll(Predicate<IManagedPeer> predicate)
        {
            lock (_lock)
                return _peers.Where(p => predicate(p)).ToList();
        }

        /// <summary>Adds a peer to the managed collection and fires <see cref="PeerConnected"/>.</summary>
        /// <param name="peer">The peer to add.</param>
        public void AddPeer(IManagedPeer peer)
        {
            bool isNew = false;
            lock (_lock)
            {
                isNew = _peers.Add(peer);
            }
            if (isNew)
                PeerConnected?.Invoke(peer);
        }

        /// <summary>Removes a peer from the managed collection and fires <see cref="PeerDisconnected"/>.</summary>
        /// <param name="peer">The peer to remove.</param>
        public void RemovePeer(IManagedPeer peer)
        {
            bool removed = false;
            lock (_lock)
            {
                removed = _peers.Remove(peer);
            }
            if (removed)
                PeerDisconnected?.Invoke(peer, DisconnectReason.None);
        }

        /// <summary>
        /// Disposes all managed peers and clears the collection. Idempotent.
        /// </summary>
        public void Dispose()
        {
            lock (_lock)
            {
                foreach (var peer in _peers)
                    peer.Dispose();
                _peers.Clear();
            }
        }
    }
}