using System;
using System.Collections.Concurrent;
using System.Threading;
using DuneApplication.Peer.Interfaces;
using DuneApplication.RequestResponse;
using DuneApplication.RequestResponse.Interfaces;
using DunePresentation.Packet.Interfaces;


namespace DuneServer
{
    internal sealed class DuneCorrelatorManager
    {
        private readonly CancellationTokenSource _shutdownCts;
        private readonly IPeerManager _peerManager;
        private readonly Func<Guid, IPacket, CorrelationFailureReason?> _enqueueSerialize;
        private readonly ConcurrentDictionary<Guid, IRequestCorrelator?> _correlators = new ConcurrentDictionary<Guid, IRequestCorrelator?>();

        public DuneCorrelatorManager(
            CancellationTokenSource shutdownCts,
            IPeerManager peerManager,
            Func<Guid, IPacket, CorrelationFailureReason?> enqueueSerialize)
        {
            _shutdownCts = shutdownCts ?? throw new ArgumentNullException(nameof(shutdownCts));
            _peerManager = peerManager ?? throw new ArgumentNullException(nameof(peerManager));
            _enqueueSerialize = enqueueSerialize ?? throw new ArgumentNullException(nameof(enqueueSerialize));
        }

        public void WirePeer(IManagedPeer managed)
        {
            managed.ConfigurePipeline(_shutdownCts.Token);
        }

        public IRequestCorrelator? GetOrCreateCorrelator(Guid peerId)
        {
            if (_shutdownCts.IsCancellationRequested)
                return null;

            return _correlators.GetOrAdd(peerId, id =>
            {
                var peer = _peerManager.GetPeer(id);
                if (peer == null || !peer.IsConnected)
                    return null!;

                var correlator = new RequestCorrelator(peer.Peer);
                correlator.ExternalSendCallback = packet => _enqueueSerialize(id, packet);
                return correlator;
            });
        }

        internal IRequestCorrelator? TryGetCorrelator(Guid peerId)
        {
            _correlators.TryGetValue(peerId, out var correlator);
            return correlator;
        }

        internal void SweepTimeouts(DateTimeOffset now)
        {
            foreach (var correlator in _correlators.Values)
                correlator?.ProcessTimeouts(now);
        }

        internal void RemoveCorrelator(Guid peerId)
        {
            // The only caller is the peer-disconnect path (DuneServer.OnPeerDisconnectedWired),
            // so this is a connection-terminating teardown: fail in-flight requests with
            // the true reason (ConnectionLost) before disposing — the same order
            // CleanupAll uses for terminal teardown. The guard covers a throwing
            // response callback so the removal always completes.
            if (_correlators.TryRemove(peerId, out var correlator) && correlator != null)
            {
                try { correlator.OnConnectionLost(); } catch { }
                correlator.Dispose();
            }
        }

        internal void CleanupAll()
        {
            foreach (var correlator in _correlators.Values)
            {
                if (correlator != null)
                {
                    try
                    {
                        correlator.OnConnectionLost();
                    }
                    catch { }
                    correlator.Dispose();
                }
            }
            _correlators.Clear();
        }
    }
}
