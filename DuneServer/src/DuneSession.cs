using System;
using System.Collections.Generic;
using DuneApplication.Peer.Interfaces;
using DuneApplication.Session;
using DuneApplication.Session.Interfaces;

namespace DuneServer
{
    public sealed class DuneSession : ISession
    {
        private readonly HashSet<IManagedPeer> _peers = new HashSet<IManagedPeer>();
        private readonly object _lock = new object();
        private SessionState _state;

        public Guid SessionId { get; }
        public string Name { get; }
        public SessionState State
        {
            get => _state;
            private set
            {
                if (_state != value)
                {
                    _state = value;
                    StateChanged?.Invoke(_state);
                }
            }
        }
        public IReadOnlyCollection<IManagedPeer> Peers => _peers;
        public IDictionary<string, object?> Metadata { get; }

        public event Action<SessionState>? StateChanged;
        public event Action<IManagedPeer>? PeerJoined;
        public event Action<IManagedPeer>? PeerLeft;

        public DuneSession(string name, IDictionary<string, object?>? metadata = null)
        {
            SessionId = Guid.NewGuid();
            Name = name;
            Metadata = metadata ?? new Dictionary<string, object?>();
            _state = SessionState.Created;
        }

        public void Activate()
        {
            State = SessionState.Active;
        }

        public void End()
        {
            State = SessionState.Ending;
        }

        public void Destroy()
        {
            State = SessionState.Destroyed;
            SessionDestroyed?.Invoke(this);
        }

        public event Action<DuneSession>? SessionDestroyed;

        public void AddPeer(IManagedPeer peer)
        {
            bool isNew = false;
            lock (_lock)
            {
                isNew = _peers.Add(peer);
            }
            if (isNew)
                PeerJoined?.Invoke(peer);
        }

        public bool RemovePeer(IManagedPeer peer)
        {
            bool removed = false;
            lock (_lock)
            {
                removed = _peers.Remove(peer);
            }
            if (removed)
                PeerLeft?.Invoke(peer);
            return removed;
        }

        public void Dispose()
        {
            Destroy();
        }
    }
}