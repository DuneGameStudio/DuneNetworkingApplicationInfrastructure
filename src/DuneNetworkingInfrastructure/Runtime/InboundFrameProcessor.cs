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
    internal static UdpNetworkHostOptions BuildResolvedTransportOptions(
        UdpNetworkHostOptions source,
        Action<PacketDropInfo>? onPacketDropped)
    {
        if (onPacketDropped is null)
        {
            return source;
        }

        Action? existingPoolExhausted = source.OnDatagramPoolExhausted;
        return new UdpNetworkHostOptions
        {
            MaxConnections = source.MaxConnections,
            MaxDatagramBytes = source.MaxDatagramBytes,
            MaxDatagramSlots = source.MaxDatagramSlots,
            PreAllocatedDatagramSlots = source.PreAllocatedDatagramSlots,
            RequireHandshakeCookie = source.RequireHandshakeCookie,
            CookieRotationInterval = source.CookieRotationInterval,
            AllowAddressMigration = source.AllowAddressMigration,
            AllowHeartbeatMigration = source.AllowHeartbeatMigration,
            OnDatagramPoolExhausted = () =>
            {
                existingPoolExhausted?.Invoke();
                onPacketDropped(new PacketDropInfo(
                    UdpConnectionHandle.Invalid,
                    PacketDirection.Inbound,
                    PacketDropReason.TransportPoolExhausted,
                    0));
            },
            HandshakeRetryInterval = source.HandshakeRetryInterval,
            ReaperInterval = source.ReaperInterval,
            IdleTimeout = source.IdleTimeout,
            HeartbeatInterval = source.HeartbeatInterval,
            SocketReceiveBufferBytes = source.SocketReceiveBufferBytes,
            SocketSendBufferBytes = source.SocketSendBufferBytes,
            DontFragment = source.DontFragment,
        };
    }

    internal static bool TryAuthenticate<TApp>(
        UdpConnectionContext ctx,
        Span<byte> payload,
        UdpDeliveryMode mode,
        bool disconnectOnDecryptFailed,
        out int authenticatedLength)
    {
        DunePeer<TApp>? peer = Unsafe.As<DunePeer<TApp>>(ctx.Tag);
        if (peer is null)
        {
            authenticatedLength = 0;
            return false;
        }

        IPacketCipher? cipher = peer.InboundCipher;
        if (cipher is null)
        {
            authenticatedLength = payload.Length;
            return true;
        }

        if (!cipher.TryDecryptInPlace(payload, mode, out authenticatedLength) ||
            (uint)authenticatedLength > (uint)payload.Length)
        {
            authenticatedLength = 0;
            peer.ReportDrop(PacketDirection.Inbound, PacketDropReason.DecryptFailed, 0);
            if (disconnectOnDecryptFailed)
            {
                peer.Disconnect(UdpDisconnectReason.ProtocolError);
            }

            return false;
        }

        return true;
    }

    internal static void ProcessDecrypted<TApp>(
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
