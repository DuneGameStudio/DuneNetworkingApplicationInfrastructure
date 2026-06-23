using System;
using System.Collections.Generic;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;

namespace DuneServer
{
    public sealed class DunePeerManager : IPeerManager
    {
        private readonly List<IManagedPeer> _peers = new List<IManagedPeer>();
        private readonly object _lock = new object();

        public IReadOnlyCollection<IManagedPeer> Peers
        {
            get
            {
                lock (_lock)
                    return new List<IManagedPeer>(_peers);
            }
        }
        public int PeerCount => _peers.Count;

        public event Action<IManagedPeer>? PeerConnected;
        public event Action<IManagedPeer, DisconnectReason>? PeerDisconnected;

        public void DisconnectPeer(Guid peerId, DisconnectReason reason)
        {
            IManagedPeer? peerToRemove = null;
            lock (_lock)
            {
                peerToRemove = _peers.Find(p => p.PeerId == peerId);
                if (peerToRemove != null)
                    peerToRemove.DisconnectAsync(reason);
            }
            // Dispose outside lock to avoid deadlocks
            peerToRemove?.Dispose();
            RemovePeer(peerToRemove!);
        }

        public IManagedPeer? FindByPredicate(Predicate<IManagedPeer> predicate)
        {
            lock (_lock)
                return _peers.Find(predicate);
        }

        public IReadOnlyCollection<IManagedPeer> FindByPredicateAll(Predicate<IManagedPeer> predicate)
        {
            lock (_lock)
                return new List<IManagedPeer>(_peers.FindAll(predicate));
        }

        public void AddPeer(IManagedPeer peer)
        {
            lock (_lock)
            {
                _peers.Add(peer);
            }
            PeerConnected?.Invoke(peer);
        }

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