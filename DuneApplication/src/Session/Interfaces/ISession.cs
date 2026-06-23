using System;
using System.Collections.Generic;
using DuneApplication.Peer.Interfaces;

namespace DuneApplication.Session.Interfaces
{
    public interface ISession : IDisposable
    {
        Guid SessionId { get; }
        string Name { get; }
        SessionState State { get; }
        IReadOnlyCollection<IManagedPeer> Peers { get; }
        IDictionary<string, object?> Metadata { get; }
        event Action<SessionState>? StateChanged;
        event Action<IManagedPeer>? PeerJoined;
        event Action<IManagedPeer>? PeerLeft;
    }
}