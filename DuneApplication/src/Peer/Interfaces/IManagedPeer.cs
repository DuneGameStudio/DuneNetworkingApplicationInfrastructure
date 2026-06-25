using System;
using System.Collections.Generic;
using DunePresentation.Peer.Interfaces;

namespace DuneApplication.Peer.Interfaces
{
    /// <summary>
    /// A managed peer with identity, metadata, and connection tracking.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Wraps an <see cref="IPeer"/> with a stable <see cref="PeerId"/>, connection timestamp,
    /// and extensible metadata dictionary. Consumers use this for peer identification
    /// and state tracking rather than the raw <see cref="IPeer"/>.
    /// </para>
    /// </remarks>
    public interface IManagedPeer : IDisposable
    {
        /// <summary>Gets a unique identifier for this peer instance.</summary>
        Guid PeerId { get; }

        /// <summary>Gets the underlying peer for packet operations.</summary>
        IPeer Peer { get; }

        /// <summary>Gets whether the underlying connection is active.</summary>
        bool IsConnected { get; }

        /// <summary>Gets the time at which this peer connected.</summary>
        DateTime ConnectedAt { get; }

        /// <summary>Gets the time elapsed since connection, or zero if disconnected.</summary>
        TimeSpan Uptime { get; }

        /// <summary>Gets a dictionary for attaching arbitrary per-peer state.</summary>
        IDictionary<string, object?> Metadata { get; }

        /// <summary>
        /// Initiates a graceful disconnect with an associated reason.
        /// </summary>
        /// <param name="reason">The reason for disconnecting.</param>
        void DisconnectAsync(DisconnectReason reason);
    }
}