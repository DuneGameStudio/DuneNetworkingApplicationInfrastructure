using System;
using System.Collections.Generic;

namespace DuneApplication.Peer.Interfaces
{
    public interface IPeerManager : IDisposable
    {
        IReadOnlyCollection<IManagedPeer> Peers { get; }

        int PeerCount { get; }

        event Action<IManagedPeer>? PeerConnected;

        event Action<IManagedPeer, DisconnectReason>? PeerDisconnected;

        void DisconnectPeer(Guid peerId, DisconnectReason reason);

        void DisconnectAll(DisconnectReason reason);

        IManagedPeer? GetPeer(Guid peerId);

        IManagedPeer? FindByPredicate(Predicate<IManagedPeer> predicate);

        IReadOnlyCollection<IManagedPeer> FindByPredicateAll(Predicate<IManagedPeer> predicate);
    }
}