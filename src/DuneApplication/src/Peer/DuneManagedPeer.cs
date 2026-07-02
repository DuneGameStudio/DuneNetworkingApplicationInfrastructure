using System;
using System.Collections.Generic;
using System.Threading;
using DuneApplication.Peer.Interfaces;
using DunePresentation.Peer.Interfaces;

namespace DuneApplication.Peer
{
    /// <summary>
    /// Managed peer implementation that wraps an <see cref="IPeer"/> with identity and metadata.
    /// </summary>
    public class DuneManagedPeer : IManagedPeer
    {
        private readonly IPeer _peer;
        private readonly Guid _peerId;
        private int _disposed;

        /// <inheritdoc />
        public Guid PeerId => _peerId;

        /// <inheritdoc />
        public IPeer Peer => _peer;

        /// <inheritdoc />
        public bool IsConnected => _peer.IsConnected;

        /// <inheritdoc />
        public DateTime ConnectedAt { get; }

        /// <inheritdoc />
        public TimeSpan Uptime => IsConnected ? DateTime.UtcNow - ConnectedAt : TimeSpan.Zero;

        /// <inheritdoc />
        public IDictionary<string, object?> Metadata { get; } = new System.Collections.Concurrent.ConcurrentDictionary<string, object?>();

        /// <summary>
        /// Creates a new managed peer wrapping the given peer.
        /// </summary>
        /// <param name="peer">The peer to wrap.</param>
        /// <exception cref="ArgumentNullException">Thrown when <paramref name="peer"/> is null.</exception>
        public DuneManagedPeer(IPeer peer)
        {
            _peer = peer ?? throw new ArgumentNullException(nameof(peer));
            _peerId = Guid.NewGuid();
            ConnectedAt = DateTime.UtcNow;
        }

        /// <inheritdoc />
        public void DisconnectAsync(DisconnectReason reason)
        {
            // Store reason in metadata for upper layers that might need it
            Metadata["DisconnectReason"] = reason;
            _peer.DisconnectAsync();
        }

        /// <summary>Releases the underlying peer. Idempotent.</summary>
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
            _peer.Dispose();
        }
    }
}