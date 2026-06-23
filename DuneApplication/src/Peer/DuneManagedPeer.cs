using System;
using System.Collections.Generic;
using System.Threading;
using DuneApplication.Peer.Interfaces;
using DunePresentation.Peer.Interfaces;

namespace DuneApplication.Peer
{
    public class DuneManagedPeer : IManagedPeer
    {
        private readonly IPeer _peer;
        private readonly Guid _peerId;
        private int _disposed;

        public Guid PeerId => _peerId;
        public IPeer Peer => _peer;
        public bool IsConnected => _peer.IsConnected;
        public DateTime ConnectedAt { get; }
        public TimeSpan Uptime => IsConnected ? DateTime.UtcNow - ConnectedAt : TimeSpan.Zero;
        public IDictionary<string, object?> Metadata { get; } = new Dictionary<string, object?>();

        public DuneManagedPeer(IPeer peer)
        {
            _peer = peer ?? throw new ArgumentNullException(nameof(peer));
            _peerId = Guid.NewGuid();
            ConnectedAt = DateTime.UtcNow;
        }

        public void DisconnectAsync(DisconnectReason reason)
            => _peer.DisconnectAsync();

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
            _peer.Dispose();
        }
    }
}