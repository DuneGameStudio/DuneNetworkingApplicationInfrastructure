using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneApplication.RequestResponse;
using DuneApplication.RequestResponse.Interfaces;
using DunePresentation.Packet.Interfaces;


namespace DuneServer
{
    /// <summary>
    /// Manages per-peer request correlators: wiring, creation, response routing,
    /// timeout sweeps, and shutdown cleanup.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Takes explicit dependencies via constructor rather than reaching into pipeline internals.
    /// Owns the <see cref="ConcurrentDictionary{Guid, IRequestCorrelator}"/> that maps peer IDs
    /// to their correlators.
    /// </para>
    /// <para>
    /// Instantiated once per pipeline in <see cref="DuneServerPipeline"/> and accessed through
    /// delegation methods or directly by <see cref="ProcessingStage"/> for timeout sweeps
    /// and response routing.
    /// </para>
    /// </remarks>
    internal sealed class DuneCorrelatorManager
    {
        private readonly CancellationTokenSource _shutdownCts;
        private readonly IPeerManager _peerManager;
        private readonly Action<Guid, IPacket> _enqueueSerialize;
        private readonly ConcurrentDictionary<Guid, IRequestCorrelator?> _correlators = new ConcurrentDictionary<Guid, IRequestCorrelator?>();

        /// <summary>
        /// Creates a correlator manager with explicit dependencies.
        /// </summary>
        /// <param name="shutdownCts">Pipeline shutdown token source — guards creation and drives cleanup.</param>
        /// <param name="peerManager">Peer lookup for correlator creation.</param>
        /// <param name="enqueueSerialize">Callback to enqueue packets for serialization through the pipeline.</param>
        public DuneCorrelatorManager(
            CancellationTokenSource shutdownCts,
            IPeerManager peerManager,
            Action<Guid, IPacket> enqueueSerialize)
        {
            _shutdownCts = shutdownCts ?? throw new ArgumentNullException(nameof(shutdownCts));
            _peerManager = peerManager ?? throw new ArgumentNullException(nameof(peerManager));
            _enqueueSerialize = enqueueSerialize ?? throw new ArgumentNullException(nameof(enqueueSerialize));
        }

        /// <summary>
        /// Injects the pipeline cancellation token into a newly-connected managed peer.
        /// Call before any send operation on the peer.
        /// </summary>
        public void WirePeer(IManagedPeer managed)
        {
            managed.ConfigurePipeline(_shutdownCts.Token);
        }

        /// <summary>
        /// Gets or creates a <see cref="RequestCorrelator"/> for the specified peer.
        /// Routes outbound requests through <see cref="_enqueueSerialize"/> so they use the
        /// same per-peer send queue (ordered, single-flight).
        /// Returns <c>null</c> if shutdown has been requested or the peer is not available.
        /// </summary>
        public IRequestCorrelator? GetOrCreateCorrelator(Guid peerId)
        {
            // Reject creation after shutdown — prevents a correlator from being created
            // in the gap between Stop() and CleanupAll, which would be cleared
            // without OnConnectionLost being called.
            if (_shutdownCts.IsCancellationRequested)
                return null;

            return _correlators.GetOrAdd(peerId, id =>
            {
                var peer = _peerManager.GetPeer(id);
                if (peer == null || !peer.IsConnected)
                    return null!;

                var correlator = new RequestCorrelator(peer.Peer);
                // Route outbound requests through the serialize stage (serialize + per-peer send queue).
                correlator.ExternalSendCallback = packet => _enqueueSerialize(id, packet);
                return correlator;
            });
        }

        /// <summary>
        /// Looks up the correlator for a peer without creating one.
        /// Called by the processing stage to route incoming correlated responses.
        /// </summary>
        internal IRequestCorrelator? TryGetCorrelator(Guid peerId)
        {
            _correlators.TryGetValue(peerId, out var correlator);
            return correlator;
        }

        /// <summary>
        /// Iterates all active correlators and processes their timeouts.
        /// Called by the processing stage on a 100ms interval.
        /// </summary>
        internal void SweepTimeouts(DateTimeOffset now)
        {
            foreach (var correlator in _correlators.Values)
                correlator?.ProcessTimeouts(now);
        }

        /// <summary>
        /// Removes and disposes the correlator for a single peer.
        /// Called on peer disconnection.
        /// </summary>
        internal void RemoveCorrelator(Guid peerId)
        {
            if (_correlators.TryRemove(peerId, out var correlator) && correlator != null)
                correlator.Dispose();
        }

        /// <summary>
        /// Fails all pending requests with <c>ConnectionLost</c> and disposes every correlator.
        /// Called during pipeline shutdown. Idempotent — safe to call after the dictionary is cleared.
        /// </summary>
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
