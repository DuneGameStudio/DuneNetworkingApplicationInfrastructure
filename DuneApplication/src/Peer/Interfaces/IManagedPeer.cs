using System;
using System.Collections.Generic;
using DunePresentation.Peer.Interfaces;

namespace DuneApplication.Peer.Interfaces
{
    public interface IManagedPeer : IDisposable
    {
        Guid PeerId { get; }
        IPeer Peer { get; }
        bool IsConnected { get; }
        DateTime ConnectedAt { get; }
        TimeSpan Uptime { get; }
        IDictionary<string, object?> Metadata { get; }
        void DisconnectAsync(DisconnectReason reason);
    }
}