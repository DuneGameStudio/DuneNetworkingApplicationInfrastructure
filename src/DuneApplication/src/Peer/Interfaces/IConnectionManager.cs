using System;
using System.Net.Sockets;

namespace DuneApplication.Peer.Interfaces
{
    public interface IConnectionManager : IDisposable
    {
        ConnectionState State { get; }

        IManagedPeer? CurrentPeer { get; }

        ReconnectPolicy ReconnectPolicy { get; set; }

        event Action<ConnectionState>? StateChanged;

        event Action<IManagedPeer>? PeerConnected;

        event Action<DisconnectReason>? PeerDisconnected;

        event Action<SocketError>? ConnectFailed;

        bool Connect(string address, int port);

        void Disconnect(DisconnectReason reason = DisconnectReason.None);
    }
}