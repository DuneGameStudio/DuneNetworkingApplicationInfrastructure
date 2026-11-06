using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using DuneApplication.Peer.Interfaces;
using DuneApplication.Session.Interfaces;

namespace DuneServer
{
    public sealed class DuneSession : ISession
    {
        private readonly ConcurrentDictionary<Guid, IManagedPeer> _peers = new ConcurrentDictionary<Guid, IManagedPeer>();
        private int _disposed;

        public Guid SessionId { get; }

        public string Name { get; }

        public IReadOnlyCollection<IManagedPeer> Peers => (IReadOnlyCollection<IManagedPeer>)_peers.Values;

        public int PeerCount => _peers.Count;

        public event Action<IManagedPeer> PeerJoined;

        public event Action<IManagedPeer> PeerLeft;

        public event Action<ISession> SessionDestroyed;

        public DuneSession(string name)
        {
            Name = name ?? throw new ArgumentNullException(nameof(name));
            SessionId = Guid.NewGuid();
        }

        public void AddPeer(IManagedPeer peer)
        {
            if (_peers.TryAdd(peer.PeerId, peer))
            {
                PeerJoined?.Invoke(peer);
            }
        }

        public bool RemovePeer(IManagedPeer peer)
        {
            if (_peers.TryRemove(peer.PeerId, out _))
            {
                PeerLeft?.Invoke(peer);
                return true;
            }
            return false;
        }

        public bool ContainsPeer(Guid peerId) => _peers.ContainsKey(peerId);

        public void Destroy()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
            _peers.Clear();
            SessionDestroyed?.Invoke(this);
        }

        public void Dispose() => Destroy();
    }
}
