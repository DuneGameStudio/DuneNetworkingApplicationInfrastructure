using System;
using DunePresentation.Packet;
using DunePresentation.Packet.Interfaces;

namespace DuneApplication.Pipeline
{
    /// <summary>
    /// Which way the packet was travelling when it was lost: towards the application
    /// (<see cref="Inbound"/>, arriving from a peer) or away from it
    /// (<see cref="Outbound"/>, on its way to a peer).
    /// </summary>
    /// <remarks>
    /// The two directions have different owners and different answers: a lost inbound packet is data
    /// the application will never see and must ask again for, while a lost outbound packet is a
    /// packet the application handed over and may choose to send again. A report that did not say
    /// which would make that decision impossible to make correctly.
    /// </remarks>
    public enum PacketDropDirection
    {
        /// <summary>Arriving from a peer and heading into the application's handler.</summary>
        Inbound,

        /// <summary>Handed to the engine by the application and heading for the socket.</summary>
        Outbound
    }

    /// <summary>
    /// Why a packet did not make it. Every value names the layer that decided, which is what makes
    /// the report actionable rather than merely a count: a full queue wants a different size or a
    /// slower producer, a stopped pipeline wants a start, and a refused frame wants the sender
    /// corrected.
    /// </summary>
    public enum PacketDropReason
    {
        /// <summary>The queue in front of a stage was full and the packet could not wait: this
        /// engine's queues are bounded on purpose, because an unbounded queue in front of a socket
        /// that is not keeping up is an out-of-memory crash with extra steps. Nothing is discarded to
        /// make room. Outbound: the packet is the application's, and the buffer behind it is released
        /// here. Inbound: the segment returns to the pool, and the peer's next read is unaffected.</summary>
        QueueFull,

        /// <summary>The pipeline had been stopped or disposed, so there was no stage left to hand
        /// this to — or the queue it was queued in was closed while it waited. Expected during a
        /// shutdown, and a packet is never lost to it silently: an application that sends while a
        /// connection is coming down is entitled to know which packets did not leave.</summary>
        PipelineStopped,

        /// <summary>There was no peer to carry the packet: none connected yet, the one there has
        /// gone, or it was disposed on the way. Distinct from <see cref="PipelineStopped"/> because
        /// the pipeline may be running perfectly well with no connection in it, and the two have
        /// different answers (wait for a connection, or send again after reconnecting).</summary>
        PeerUnavailable,

        /// <summary>The presentation layer could not turn this packet into bytes to send: the
        /// connection's send pool had no free slot, one of the packet's field writers reported a
        /// failure, or the encryptor refused the packet.
        /// <see cref="PacketDropInfo.LibraryError"/> says which one —
        /// <see cref="PacketError.PoolExhausted"/>, <see cref="PacketError.SerializationError"/> or
        /// <see cref="PacketError.EncryptionFailed"/> — and they want different answers: wait and
        /// retry, stop sending that packet type, or fix the key.</summary>
        SerializeFailed,

        /// <summary>An exception escaped the library's inbound decode call (user codec
        /// code broke its never-throw contract mid-decrypt/deserialize).
        /// </summary>
        DeserializeFailed,

        /// <summary>The library refused an inbound frame and released it: too short to carry a
        /// presentation header, not decryptable by this connection's encryptor, a packet ID with no
        /// registered handler, or fields that would not read.
        /// <see cref="PacketDropInfo.LibraryError"/> names which. A frame is never both refused and
        /// delivered, and never left un-released.</summary>
        Rejected,

        /// <summary>The transport refused the send attempt in the call, so it never became an
        /// operation: the peer is gone or disposed, the segment came from another pool, or —
        /// <see cref="DuneTransport.Transport.TransportError.PacketTooLarge"/> — the packet is bigger
        /// than that connection can frame at all. <see cref="PacketDropInfo.TransportFailure"/> says
        /// which. Nothing else reports this packet: a disconnect tells the application the connection
        /// ended, not what became of the packet it handed over.</summary>
        SendDeclined,

        /// <summary>The transport had accepted the send and then reported it failed; the buffer came
        /// back and was released. <see cref="PacketDropInfo.TransportFailure"/> says why.</summary>
        SendFailed
    }

    public readonly struct PacketDropInfo
    {
        /// <summary>
        /// Describes one lost packet, completely, at the moment it is known to be lost — which is
        /// the point of the type: a report a caller cannot act on is a counter with extra steps.
        /// </summary>
        /// <param name="peerId">The peer the packet belonged to, or was for. Always set: a drop with
        /// no peer attached is a report about the engine rather than about a connection, and an
        /// application that serves sixty thousand of them cannot afford to guess.</param>
        /// <param name="packet">The packet itself when the engine still holds it, which is every
        /// outbound loss and no inbound one (an inbound frame that never became a packet has no
        /// packet to show, and its bytes are already back in the pool).</param>
        /// <param name="direction">Which way it was travelling — see
        /// <see cref="PacketDropDirection"/>.</param>
        /// <param name="reason">Which layer let it go — see <see cref="PacketDropReason"/>.</param>
        /// <param name="libraryError">The presentation layer's own code, for the reasons that come
        /// from it. Null for every other reason.</param>
        /// <param name="transportFailure">The transport's code, for the reasons the socket decided.
        /// Null for every other reason.</param>
        public PacketDropInfo(Guid peerId, IPacket? packet, PacketDropDirection direction, PacketDropReason reason, PacketError? libraryError = null, DuneTransport.Transport.TransportError? transportFailure = null)
        {
            PeerId = peerId;
            Packet = packet;
            Direction = direction;
            Reason = reason;
            LibraryError = libraryError;
            TransportFailure = transportFailure;
        }

        /// <summary>The peer the packet belonged to, or was addressed to.</summary>
        public Guid PeerId { get; }

        /// <summary>The packet, when the engine still had it: every outbound loss, and no inbound
        /// one — a frame refused on the way in never became a packet, and its bytes are already back
        /// in the pool by the time this is reported.</summary>
        public IPacket? Packet { get; }

        /// <summary>Which way the packet was travelling when it was lost.</summary>
        public PacketDropDirection Direction { get; }

        /// <summary>Which layer decided, and therefore what the application can do about it.</summary>
        public PacketDropReason Reason { get; }

        /// <summary>The presentation layer's own code, for the two reasons that come from it
        /// (<see cref="PacketDropReason.Rejected"/> inbound,
        /// <see cref="PacketDropReason.SerializeFailed"/> outbound); null for every other reason.
        /// The library's contract is that a refusal arrives with this set and with the buffer
        /// already returned, so a report is never the only evidence a packet existed.</summary>
        public PacketError? LibraryError { get; }

        /// <summary>For a loss the transport caused (<see cref="PacketDropReason.SendDeclined"/>,
        /// <see cref="PacketDropReason.SendFailed"/>), the reason it gave; null for every other
        /// reason. Held apart from <see cref="LibraryError"/> because the two name different layers:
        /// one is the presentation layer refusing a packet, the other the socket layer refusing an
        /// operation.</summary>
        public DuneTransport.Transport.TransportError? TransportFailure { get; }
    }
}
