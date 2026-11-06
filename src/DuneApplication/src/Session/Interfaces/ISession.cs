using System;
using System.Collections.Generic;
using DuneApplication.Peer.Interfaces;

namespace DuneApplication.Session.Interfaces
{
    public interface ISession : IDisposable
    {
        Guid SessionId { get; }

        string Name { get; }

        IReadOnlyCollection<IManagedPeer> Peers { get; }

        int PeerCount { get; }

        event Action<IManagedPeer> PeerJoined;

        event Action<IManagedPeer> PeerLeft;

        event Action<ISession> SessionDestroyed;

        void AddPeer(IManagedPeer peer);

        bool RemovePeer(IManagedPeer peer);

        bool ContainsPeer(Guid peerId);

        void Destroy();
    }
}
