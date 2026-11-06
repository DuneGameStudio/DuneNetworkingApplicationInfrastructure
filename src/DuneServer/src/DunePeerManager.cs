using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;

namespace DuneServer
{
    public sealed class DunePeerManager : IPeerManager
    {
        private readonly ConcurrentDictionary<Guid, IManagedPeer> _peers = new ConcurrentDictionary<Guid, IManagedPeer>();

        public int MaxPeers { get; set; } = int.MaxValue;

        public IReadOnlyCollection<IManagedPeer> Peers => (IReadOnlyCollection<IManagedPeer>)_peers.Values;

        public int PeerCount => _peers.Count;

        public event Action<IManagedPeer>? PeerConnected;

        public event Action<IManagedPeer, DisconnectReason>? PeerDisconnected;

        public void DisconnectPeer(Guid peerId, DisconnectReason reason)
        {
            if (_peers.TryRemove(peerId, out var peerToRemove))
            {
                PeerDisconnected?.Invoke(peerToRemove, reason);
                peerToRemove.DisconnectAsync(reason);
                peerToRemove.Dispose();
            }
        }

        public IManagedPeer? GetPeer(Guid peerId)
        {
            _peers.TryGetValue(peerId, out var peer);
            return peer;
        }

        public IManagedPeer? FindByPredicate(Predicate<IManagedPeer> predicate)
        {
            foreach (var peer in _peers.Values)
                if (predicate(peer)) return peer;
            return null;
        }

        public IReadOnlyCollection<IManagedPeer> FindByPredicateAll(Predicate<IManagedPeer> predicate)
        {
            var list = new List<IManagedPeer>();
            foreach (var peer in _peers.Values)
                if (predicate(peer)) list.Add(peer);
            return list;
        }

        public void AddPeer(IManagedPeer peer)
        {
            _peers.TryAdd(peer.PeerId, peer);
        }

        public void DisconnectAll(DisconnectReason reason)
        {
            var snapshot = _peers.Values.ToArray();
            foreach (var peer in snapshot)
                DisconnectPeer(peer.PeerId, reason);
        }

        public void RemovePeer(IManagedPeer peer, DisconnectReason reason)
        {
            if (_peers.TryRemove(peer.PeerId, out var removed))
            {
                PeerDisconnected?.Invoke(removed, reason);
                removed.Dispose();
            }
        }

        public bool TryRemove(Guid peerId, out IManagedPeer? peer)
        {
            return _peers.TryRemove(peerId, out peer);
        }

        internal void FirePeerConnected(IManagedPeer peer)
        {
            PeerConnected?.Invoke(peer);
        }

        public void Dispose()
        {
            foreach (var peer in _peers.Values)
                peer.Dispose();
            _peers.Clear();
        }
    }
}