using System;

namespace DuneApplication.Peer.Interfaces
{
    /// <summary>
    /// Manages a single client connection with state tracking and optional reconnection.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Client-side abstraction that handles connect/disconnect lifecycle,
    /// state transitions, and exponential backoff reconnection.
    /// </para>
    /// </remarks>
    public interface IConnectionManager : IDisposable
    {
        /// <summary>Gets the current connection state.</summary>
        ConnectionState State { get; }

        /// <summary>Gets the currently connected peer, or null if disconnected.</summary>
        IManagedPeer? CurrentPeer { get; }

        /// <summary>Gets the reconnection configuration.</summary>
        ReconnectPolicy ReconnectPolicy { get; set; }

        /// <summary>Raised when the connection state changes.</summary>
        event Action<ConnectionState>? StateChanged;

        /// <summary>Raised when a peer connection is established.</summary>
        event Action<IManagedPeer>? PeerConnected;

        /// <summary>Raised when the peer disconnects.</summary>
        event Action<DisconnectReason>? PeerDisconnected;

        /// <summary>
        /// Initiates a connection to the specified endpoint.
        /// </summary>
        /// <param name="address">The target IP address.</param>
        /// <param name="port">The target port.</param>
        void Connect(string address, int port);

        /// <summary>Disconnects the current peer and stops reconnection attempts.</summary>
        /// <param name="reason">Reason for disconnect. Defaults to None.</param>
        void Disconnect(DisconnectReason reason = DisconnectReason.None);
    }
}