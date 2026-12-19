using System;
using System.Threading;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer.Interfaces;
using DuneTransport.BufferManager;
using DuneTransport.Transport;

namespace DuneApplication.Peer.Interfaces
{
    /// <summary>
    /// One live connection plus the send queue and receive arming that keep it pumping.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The unit the pipelines talk to: a transport wrapped as an <see cref="IPeer"/>, an
    /// outbound queue with exactly one send in flight, and the receive pump that re-arms
    /// after each delivery. The connection itself dies on its own terms — a FIN, a reset,
    /// a protocol violation — and this is what reports that with a
    /// <see cref="DisconnectReason"/> rather than a bare socket error.
    /// </para>
    /// <para>
    /// Buffer ownership is the part worth reading twice, because it is not uniform:
    /// <see cref="EnqueueSend"/> takes the segment on <c>true</c> and gives it straight
    /// back to the pool on <c>false</c>, while the core transport's own send decline
    /// leaves the segment with its caller. A caller that "helpfully" releases after a
    /// <c>false</c> here double-releases.
    /// </para>
    /// </remarks>
    public interface IManagedPeer : IDisposable
    {
        /// <summary>Stable identity of this connection for its whole life.</summary>
        Guid PeerId { get; }

        /// <summary>The packet-level view of the same connection: serialize, encrypt, send.</summary>
        IPeer Peer { get; }

        /// <summary>
        /// False as soon as the connection is over, including a connection that ended
        /// cleanly and has not been torn down yet — the socket is closed by whoever owns
        /// it, not by the death being noticed.
        /// </summary>
        bool IsConnected { get; }

        /// <summary>When this peer became connected; the anchor <see cref="Uptime"/> is measured from.</summary>
        DateTime ConnectedAt { get; }

        /// <summary>
        /// How long this peer has been connected, and <see cref="TimeSpan.Zero"/> when it is not
        /// connected any more.
        /// </summary>
        /// <remarks>
        /// Zero rather than a growing number: the question this answers is "how long has THIS
        /// connection been up", and once the connection is gone there is nothing left to measure —
        /// a number that kept climbing would report the age of a socket nobody holds and would be
        /// indistinguishable, to anything reading it after the fact, from a connection that is
        /// alive and old. <see cref="IsConnected"/> is the live/dead answer and this is the
        /// duration; a caller that wants the moment the connection was made reads
        /// <see cref="ConnectedAt"/>, which does not change when the peer dies.
        /// </remarks>
        TimeSpan Uptime { get; }

        /// <summary>
        /// Why the connection ended, as the layer that noticed it said so. Meaningless while
        /// the peer is connected.
        /// </summary>
        DisconnectReason DisconnectReason { get; }

        /// <summary>
        /// Ends the connection and carries the application's reason to whoever hears about it.
        /// Safe to call more than once and safe to call on a connection already dead: the
        /// report is exactly-once either way.
        /// </summary>
        /// <param name="reason">Recorded on the peer and passed to the disconnect handlers.</param>
        void DisconnectAsync(DisconnectReason reason);

        // Plain interface members — deliberately NO default implementations: a
        // silent no-op default here would mean a sender that forgets to implement
        // EnqueueSend quietly DROPS EVERY PACKET instead of failing to compile.
        /// <summary>
        /// Queues an already-serialized (and already-encrypted) packet for sending.
        /// </summary>
        /// <param name="packet">The packet, kept alongside the segment for drop reporting.</param>
        /// <param name="segment">The segment holding the framed bytes, taken from the send pool.</param>
        /// <param name="packetSize">Payload length in bytes, excluding the transport's own length prefix.</param>
        /// <returns>
        /// <c>true</c> once the packet is queued — the peer owns the segment from here, and
        /// releases it when it goes out or is dropped. <c>false</c> means it was not queued
        /// (this peer is disposed or disconnected, or the queue is closed) and the segment
        /// has already been returned to the pool by this call: do not release it again.
        /// </returns>
        bool EnqueueSend(IPacket packet, Segment segment, int packetSize);

        /// <summary>
        /// Arms the next receive on this peer's transport.
        /// </summary>
        /// <returns>
        /// <see cref="TransportError.None"/> once the receive is armed, or the reason it
        /// was declined. A recoverable decline (no buffer free, or another arm holds the
        /// slot) is retried by the peer itself after a short backoff, so callers only have
        /// to read the value when they care why nothing was armed; a terminal one means
        /// the peer is gone and the disconnect path owns what follows.
        /// </returns>
        TransportError ArmReceive();

        /// <summary>
        /// Hands the peer the cancellation token its pipeline pumps on, and puts its send
        /// completions onto that pipeline. The owner (server or client) calls it before the
        /// pipeline starts; the peer does not decide its own lifetime.
        /// </summary>
        /// <remarks>
        /// Calling it twice is allowed and means "pump on this token from now on": the newest
        /// token wins, and the send completions are hooked ONCE. Double-hooking them would make a
        /// single send completion pump the peer's queue twice, which is two packets handed to the
        /// socket for one buffer.
        /// </remarks>
        void ConfigurePipeline(CancellationToken pipelineToken);
    }
}