using System;
using System.Collections.Generic;
using System.Threading;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer.Interfaces;
using DuneTransport.BufferManager;

namespace DuneApplication.Peer.Interfaces
{
    /// <summary>
    /// A managed peer with identity, disconnect tracking, and connection state.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Wraps an <see cref="IPeer"/> with a stable <see cref="PeerId"/>, connection timestamp,
    /// and typed <see cref="DisconnectReason"/>. Consumers use this for peer identification
    /// and state tracking rather than the raw <see cref="IPeer"/>.
    /// </para>
    /// <para>
    /// The <see cref="EnqueueSend"/> and <see cref="ArmReceive"/> members own the
    /// callback-chained send/receive loops. They are declared with default no-op
    /// implementations so lightweight test stubs that never perform I/O satisfy this
    /// interface unchanged. The concrete <see cref="DuneManagedPeer"/> overrides both
    /// with the real loop behavior.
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

        /// <summary>Gets the reason this peer disconnected, or <see cref="DisconnectReason.None"/> if still connected.</summary>
        DisconnectReason DisconnectReason { get; }

        /// <summary>
        /// Initiates a graceful disconnect with an associated reason.
        /// </summary>
        /// <param name="reason">The reason for disconnecting.</param>
        void DisconnectAsync(DisconnectReason reason);

        /// <summary>
        /// Queues an outbound packet on this peer's ordered, backpressured send loop.
        /// </summary>
        /// <remarks>
        /// <para>
        /// The caller (serialization stage / request correlator) transfers ownership of
        /// <paramref name="segment"/> to this peer. The peer's callback-chained send loop
        /// releases it on success (via the transport) or on a terminal send failure, and
        /// retries it for transient failures. The default implementation releases the
        /// segment immediately so non-pipeline stubs never leak a segment.
        /// </para>
        /// </remarks>
        /// <param name="packet">The packet being sent (kept for diagnostics / ownership).</param>
        /// <param name="segment">The serialized, ready-to-transmit segment.</param>
        /// <param name="packetSize">The total packet size including the presentation header.</param>
        void EnqueueSend(IPacket packet, Segment segment, int packetSize)
        {
            // Default no-op: release the segment so test stubs never leak.
            segment.Release();
        }

        /// <summary>
        /// Arms the first receive (or re-arms a stopped receive loop) on this peer.
        /// </summary>
        /// <remarks>
        /// <para>
        /// Pipelines call this on connect (initial arm) and from the supervisor when a
        /// peer's receive loop has stopped on a recoverable failure. The receive loop
        /// re-arms itself internally via the <c>Transport.OnPacketReceived</c> callback
        /// while data flows, so this method is only the entry/restart point.
        /// </para>
        /// <para>
        /// The default implementation does nothing, which is correct for test stubs.
        /// </para>
        /// </remarks>
        void ArmReceive()
        {
            // Default no-op.
        }

        /// <summary>
        /// Wires the peer with the owning pipeline's cancellation token.
        /// </summary>
        /// <remarks>
        /// <para>
        /// Called once when the peer is wired into a pipeline, before any
        /// <see cref="EnqueueSend"/> or <see cref="ArmReceive"/>. Used to inject
        /// the pipeline's shutdown token so send/retry loops can be cancelled.
        /// </para>
        /// <para>
        /// The default implementation does nothing, which is correct for test stubs.
        /// </para>
        /// </remarks>
        /// <param name="pipelineToken">Token cancelled on pipeline shutdown.</param>
        void ConfigurePipeline(CancellationToken pipelineToken)
        {
            // Default no-op.
        }
    }
}