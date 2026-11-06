using System;
using DunePresentation.Packet.Interfaces;

namespace DuneApplication.Pipeline
{
    public enum PacketDropDirection
    {
        Inbound,
        Outbound
    }

    public enum PacketDropReason
    {
        QueueFull,
        PipelineStopped,
        PeerUnavailable,
        SerializeFailed,
        DecryptFailed
    }

    public readonly struct PacketDropInfo
    {
        public PacketDropInfo(Guid peerId, IPacket? packet, PacketDropDirection direction, PacketDropReason reason)
        {
            PeerId = peerId;
            Packet = packet;
            Direction = direction;
            Reason = reason;
        }

        public Guid PeerId { get; }

        public IPacket? Packet { get; }

        public PacketDropDirection Direction { get; }

        public PacketDropReason Reason { get; }
    }
}
