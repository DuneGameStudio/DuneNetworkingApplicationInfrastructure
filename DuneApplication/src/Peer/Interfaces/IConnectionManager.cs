using System;
using System.Net.Sockets;

namespace DuneApplication.Peer.Interfaces
{
    public interface IConnectionManager : IDisposable
    {
        ConnectionState State { get; }
        IManagedPeer? CurrentPeer { get; }
        ReconnectPolicy ReconnectPolicy { get; }
        event Action<ConnectionState>? StateChanged;
        event Action<IManagedPeer>? PeerConnected;
        event Action<SocketError>? PeerDisconnected;
        void Connect(string address, int port);
        void Disconnect();
    }
}