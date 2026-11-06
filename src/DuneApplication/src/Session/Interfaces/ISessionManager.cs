using System;
using System.Collections.Generic;
using DuneApplication.Peer.Interfaces;

namespace DuneApplication.Session.Interfaces
{
    public interface ISessionManager : IDisposable
    {
        IReadOnlyCollection<ISession> Sessions { get; }

        int SessionCount { get; }

        event Action<ISession>? SessionCreated;

        event Action<ISession>? SessionDestroyed;

        event Action<IManagedPeer, ISession, ISession>? PeerMoved;

        ISession Create(string name);

        void Destroy(Guid sessionId);

        void AddPeerToSession(Guid peerId, Guid sessionId);

        void RemovePeerFromSession(Guid peerId);

        void MovePeer(Guid peerId, Guid newSessionId);

        ISession? GetSessionForPeer(Guid peerId);

        ISession? GetSession(Guid sessionId);

        ISession? GetSessionByName(string name);
    }
}
