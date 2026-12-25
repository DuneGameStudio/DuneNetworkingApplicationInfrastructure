using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using DuneNetworkingUDP;
using DuneNetworkingInfrastructure.Dispatch;
using DuneNetworkingInfrastructure.Packets;
using DuneNetworkingInfrastructure.Peers;
using DuneNetworkingInfrastructure.Security;

namespace DuneNetworkingInfrastructure;

internal static class InboundFrameProcessor
{
    internal static void Process<TApp>(
        UdpConnectionContext ctx,
        UdpFrameLease lease,
        PacketRegistry<TApp> registry,
        IPacketDispatcher<TApp> dispatcher,
        bool disconnectOnInvalidInbound)
    {
        DunePeer<TApp>? peer = Unsafe.As<DunePeer<TApp>>(ctx.Tag);
        if (peer is null)
        {
            lease.Dispose();
            return;
        }

        int plaintextLen = lease.Length;
        IPacketCipher? cipher = peer.InboundCipher;
        if (cipher is not null && !cipher.TryDecryptInPlace(lease.Payload, out plaintextLen))
        {
            lease.Dispose();
            peer.ReportDrop(PacketDirection.Inbound, PacketDropReason.DecryptFailed, 0);
            if (disconnectOnInvalidInbound)
            {
                peer.Disconnect(UdpDisconnectReason.ProtocolError);
            }

            return;
        }

        if (plaintextLen < 2)
        {
            lease.Dispose();
            peer.ReportDrop(PacketDirection.Inbound, PacketDropReason.MalformedEnvelope, 0);
            if (disconnectOnInvalidInbound)
            {
                peer.Disconnect(UdpDisconnectReason.ProtocolError);
            }

            return;
        }

        ushort packetId = BinaryPrimitives.ReadUInt16LittleEndian(lease.Payload);
        if (packetId == PacketBatchWriter.BatchPacketId)
        {
            if (plaintextLen < 4)
            {
                lease.Dispose();
                peer.ReportDrop(PacketDirection.Inbound, PacketDropReason.MalformedEnvelope, packetId);
                if (disconnectOnInvalidInbound)
                {
                    peer.Disconnect(UdpDisconnectReason.ProtocolError);
                }

                return;
            }

            ushort subCount = BinaryPrimitives.ReadUInt16LittleEndian(lease.Payload.Slice(2, 2));
            if (subCount == 0)
            {
                lease.Dispose();
                peer.ReportDrop(PacketDirection.Inbound, PacketDropReason.MalformedEnvelope, packetId);
                if (disconnectOnInvalidInbound)
                {
                    peer.Disconnect(UdpDisconnectReason.ProtocolError);
                }

                return;
            }

            NetworkWorkItem<TApp> batchItem = NetworkWorkItem<TApp>.CreatePacketBatch(
                peer,
                lease,
                registry,
                plaintextLen,
                subCount,
                disconnectOnInvalidInbound);

            if (!dispatcher.TryEnqueue(batchItem))
            {
                batchItem.Discard();
                peer.ReportDrop(PacketDirection.Inbound, PacketDropReason.DispatcherRejected, packetId);
            }

            return;
        }

        if (!registry.TryLookup(packetId, out PacketDispatchEntry<TApp> entry))
        {
            lease.Dispose();
            peer.ReportDrop(PacketDirection.Inbound, PacketDropReason.UnknownPacketId, packetId);
            return;
        }

        int wireCorrelationId = 0;
        if (entry.IsCorrelated)
        {
            if (plaintextLen < 6)
            {
                lease.Dispose();
                peer.ReportDrop(PacketDirection.Inbound, PacketDropReason.MalformedEnvelope, packetId);
                if (disconnectOnInvalidInbound)
                {
                    peer.Disconnect(UdpDisconnectReason.ProtocolError);
                }

                return;
            }

            wireCorrelationId = BinaryPrimitives.ReadInt32LittleEndian(lease.Payload.Slice(2, 4));
        }

        NetworkWorkItem<TApp> item = NetworkWorkItem<TApp>.CreatePacket(
            peer,
            lease,
            entry.Trampoline!,
            plaintextLen,
            packetId,
            wireCorrelationId,
            entry.IsCorrelated);

        if (!dispatcher.TryEnqueue(item))
        {
            item.Discard();
            peer.ReportDrop(PacketDirection.Inbound, PacketDropReason.DispatcherRejected, packetId);
        }
    }
}
