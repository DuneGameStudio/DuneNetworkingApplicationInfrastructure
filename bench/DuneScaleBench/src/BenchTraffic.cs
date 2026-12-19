using System;
using System.Threading;
using DuneApplication.Peer;
using DunePresentation.Packet;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer.Interfaces;
using DuneServerApp = global::DuneServer.DuneServer;
using DuneTransport.BufferManager;
using DuneTransport.Transport;

namespace DuneScaleBench
{
    /// <summary>
    /// A request whose payload is the sender's own clock, so a round trip needs no server-side
    /// bookkeeping at all: whatever the client put in the payload comes back in the answer, and the
    /// client subtracts.
    /// </summary>
    /// <remarks>
    /// The payload is a fixed 24 bytes: a connection index (so a lost answer names the connection), a
    /// round number (so a late answer from a previous round cannot be mistaken for this one), the
    /// send timestamp, and 6 bytes of padding. 24 was chosen to sit well inside a 256-byte segment:
    /// the measurement is about connection counts and latency, and a payload that spills into a
    /// second segment would measure the spilling.
    /// <para>
    /// It is a class, not a struct, because the pipeline hands the deserialized instance to a handler
    /// and the library owns its lifetime through a pooled segment; and it is one instance per send,
    /// because a packet whose segment is still referenced by the send queue must not be overwritten by
    /// the next send from the same connection.
    /// </remarks>
    internal sealed class PingPacket : IPacket
    {
        public const ushort Id = 0x0B01;
        public const int PayloadSize = 24;

        public long Index;
        public long Round;
        public long SendTimestamp;

        public Segment Segment { get; set; }
        public int PacketSize { get; set; }
        public ushort PacketId => Id;

        public void WriteFieldsToBuffer(Span<byte> buffer, out int bytesWritten)
        {
            System.Buffers.Binary.BinaryPrimitives.WriteInt64LittleEndian(buffer.Slice(0, 8), Index);
            System.Buffers.Binary.BinaryPrimitives.WriteInt64LittleEndian(buffer.Slice(8, 8), Round);
            System.Buffers.Binary.BinaryPrimitives.WriteInt64LittleEndian(buffer.Slice(16, 8), SendTimestamp);
            bytesWritten = PayloadSize;
        }

        public bool ReadFieldsFromBuffer(ReadOnlySpan<byte> buffer, int length)
        {
            if (length < PayloadSize) return false;
            Index = System.Buffers.Binary.BinaryPrimitives.ReadInt64LittleEndian(buffer.Slice(0, 8));
            Round = System.Buffers.Binary.BinaryPrimitives.ReadInt64LittleEndian(buffer.Slice(8, 8));
            SendTimestamp = System.Buffers.Binary.BinaryPrimitives.ReadInt64LittleEndian(buffer.Slice(16, 8));
            return true;
        }
    }

    /// <summary>The answer: the request's payload, unchanged.</summary>
    internal sealed class PongPacket : IPacket
    {
        public const ushort Id = 0x0B02;

        public long Index;
        public long Round;
        public long SendTimestamp;

        public Segment Segment { get; set; }
        public int PacketSize { get; set; }
        public ushort PacketId => Id;

        public void WriteFieldsToBuffer(Span<byte> buffer, out int bytesWritten)
        {
            System.Buffers.Binary.BinaryPrimitives.WriteInt64LittleEndian(buffer.Slice(0, 8), Index);
            System.Buffers.Binary.BinaryPrimitives.WriteInt64LittleEndian(buffer.Slice(8, 8), Round);
            System.Buffers.Binary.BinaryPrimitives.WriteInt64LittleEndian(buffer.Slice(16, 8), SendTimestamp);
            bytesWritten = PingPacket.PayloadSize;
        }

        public bool ReadFieldsFromBuffer(ReadOnlySpan<byte> buffer, int length)
        {
            if (length < PingPacket.PayloadSize) return false;
            Index = System.Buffers.Binary.BinaryPrimitives.ReadInt64LittleEndian(buffer.Slice(0, 8));
            Round = System.Buffers.Binary.BinaryPrimitives.ReadInt64LittleEndian(buffer.Slice(8, 8));
            SendTimestamp = System.Buffers.Binary.BinaryPrimitives.ReadInt64LittleEndian(buffer.Slice(16, 8));
            return true;
        }
    }

    /// <summary>
    /// The server under test, with nothing in it but the counters: it accepts, registers, and answers
    /// a ping by echoing the payload.
    /// </summary>
    /// <remarks>
    /// The whole point of the subclass is that it does as little as it is allowed to. Every
    /// application that reaches 100 000 connections has a <c>HandlePacket</c> that costs more than
    /// this one, so what this measures is the floor the runtime imposes, not a typical server — and
    /// the report says so rather than implying the number is typical.
    /// </remarks>
    internal sealed class EchoServer : DuneServerApp
    {
        private long _accepted;
        private long _closed;
        private long _pings;
        private long _echoed;
        private long _unknownPackets;

        public EchoServer(PacketRegistry registry, TransportOptions? options, int maxPeers, int listenBacklog)
            : base(registry, encryptorFactory: null, maxPeers, options, listenBacklog)
        {
        }

        public long Accepted => Interlocked.Read(ref _accepted);

        /// <summary>
        /// Notes a peer the peer manager has finished removing. Called by the harness from the peer
        /// manager's own event, because the server has no override for "a peer left" — the manager
        /// announces that, and a run that lost half its connections without saying so is the failure
        /// this counter exists to make impossible to miss.
        /// </summary>
        public void NotePeerClosed() => Interlocked.Increment(ref _closed);
        public long Closed => Interlocked.Read(ref _closed);
        public long Pings => Interlocked.Read(ref _pings);
        public long Echoed => Interlocked.Read(ref _echoed);
        public long UnknownPackets => Interlocked.Read(ref _unknownPackets);
        public int LivePeers => PeerManager.PeerCount;

        protected override void OnServerPeerConnected(IPeer peer)
        {
            Interlocked.Increment(ref _accepted);
            base.OnServerPeerConnected(peer);
        }

        protected override bool HandlePacket(Guid peerId, IPacket packet)
        {
            if (packet is PingPacket ping)
            {
                Interlocked.Increment(ref _pings);
                var answer = new PongPacket
                {
                    Index = ping.Index,
                    Round = ping.Round,
                    SendTimestamp = ping.SendTimestamp,
                };

                // EnqueueResponse is the documented server send: serialize happens at the front of
                // that peer's queue, not here, so a slow peer cannot make this handler hold the
                // processing loop. A false-equivalent here is a drop report on the pipeline's own
                // PacketDropped event, which is what the counters field of the run picks up.
                EnqueueResponse(peerId, answer);
                Interlocked.Increment(ref _echoed);
                return true;
            }

            Interlocked.Increment(ref _unknownPackets);
            return false;
        }

        public string CountersField() =>
            "\"accepted\":" + Accepted + ",\"live_peers\":" + LivePeers + ",\"closed\":" + Closed
            + ",\"pings\":" + Pings + ",\"echoed\":" + Echoed + ",\"unknown_packets\":" + UnknownPackets;
    }

    /// <summary>
    /// The registry both sides need: the packet ids must be registered on the RECEIVING side or the
    /// frame cannot be turned back into a packet, which is the first thing a bench gets wrong when it
    /// reports "packets sent, none arrived".
    /// </summary>
    internal static class BenchRegistry
    {
        public static PacketRegistry Create()
        {
            var registry = new PacketRegistry();
            registry.RegisterHandler<PingPacket>(PingPacket.Id, null!, _ => _ => { });
            registry.RegisterHandler<PongPacket>(PongPacket.Id, null!, _ => _ => { });
            return registry;
        }
    }
}
