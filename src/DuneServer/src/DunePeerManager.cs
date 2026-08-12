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

        /// <summary>Maximum number of simultaneous connections. Defaults to <c>int.MaxValue</c>.</summary>
        public int MaxPeers { get; set; } = int.MaxValue;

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
                // Fire event BEFORE disconnect/dispose so subscribers can inspect a live peer.
                PeerDisconnected?.Invoke(peerToRemove, reason);
                // Dispose outside to avoid deadlock if dispose calls back
                peerToRemove.DisconnectAsync(reason);
                peerToRemove.Dispose();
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

        /// <summary>Adds a peer to the managed collection. Does not fire <see cref="PeerConnected"/>.
        /// The event is fired exclusively from <see cref="DuneServer.SetupPeer"/> after the peer
        /// is fully wired, so subscribers receive a ready-to-use peer.</summary>
        /// <param name="peer">The peer to add.</param>
        public void AddPeer(IManagedPeer peer)
        {
            _peers.TryAdd(peer.PeerId, peer);
        }

        /// <summary>
        /// Adds a peer to the managed collection without firing <see cref="PeerConnected"/>.
        /// Used when the event will be fired asynchronously after all wiring completes
        /// (IOCP offloading).
        /// </summary>
        public void AddPeerSilent(IManagedPeer peer)
        {
            _peers.TryAdd(peer.PeerId, peer);
        }

        /// <inheritdoc />
        public void DisconnectAll(DisconnectReason reason)
        {
            var snapshot = _peers.Values.ToArray();
            foreach (var peer in snapshot)
                DisconnectPeer(peer.PeerId, reason);
        }

        /// <summary>Removes a peer from the managed collection and fires <see cref="PeerDisconnected"/>.</summary>
        /// <param name="peer">The peer to remove.</param>
        /// <param name="reason">The reason for disconnection.</param>
        public void RemovePeer(IManagedPeer peer, DisconnectReason reason)
        {
            if (_peers.TryRemove(peer.PeerId, out var removed))
                PeerDisconnected?.Invoke(removed, reason);
        }

        /// <summary>
        /// Removes a peer from the managed collection by ID. Does not fire <see cref="PeerDisconnected"/>.
        /// Used during connection rejection when the peer was registered silently but cannot be set up.
        /// </summary>
        public bool TryRemove(Guid peerId, out IManagedPeer? peer)
        {
            return _peers.TryRemove(peerId, out peer);
        }

        /// <summary>Fires <see cref="PeerConnected"/> for the specified peer. Called from
        /// <see cref="DuneServer.SetupPeer"/> after all wiring completes.</summary>
        internal void FirePeerConnected(IManagedPeer peer)
        {
            PeerConnected?.Invoke(peer);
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