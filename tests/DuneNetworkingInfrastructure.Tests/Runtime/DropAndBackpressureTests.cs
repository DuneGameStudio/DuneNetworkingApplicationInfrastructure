using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using DuneNetworkingUDP;
using DuneNetworkingInfrastructure.Dispatch;
using DuneNetworkingInfrastructure.Packets;
using DuneNetworkingInfrastructure.Peers;
using DuneNetworkingInfrastructure.Tests.Security;

namespace DuneNetworkingInfrastructure.Tests.Runtime;

public sealed class DropAndBackpressureTests
{
    private struct FailingReadPacket : IPacket<FailingReadPacket, EmptyApp>
    {
        public static ushort PacketId => 0x0050;
        public int GetMaxByteCount() => 4;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt32(1);
        public static bool TryRead(ref PacketReader reader, out FailingReadPacket packet)
        {
            packet = default;
            return false;
        }
        public void Execute(DunePeer<EmptyApp> peer) { }
    }

    private struct ThrowingPacket : IPacket<ThrowingPacket, EmptyApp>
    {
        public static ushort PacketId => 0x0051;
        public int GetMaxByteCount() => 1;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteByte(1);
        public static bool TryRead(ref PacketReader reader, out ThrowingPacket packet)
        {
            packet = default;
            return reader.TryReadByte(out _);
        }
        public void Execute(DunePeer<EmptyApp> peer) => throw new InvalidOperationException("handler-boom");
    }

    private sealed class RejectingPacketsDispatcher : IPacketDispatcher<EmptyApp>
    {
        public bool TryEnqueue(NetworkWorkItem<EmptyApp> item)
        {
            if (item.Kind == NetworkWorkKind.Packet)
            {
                return false;
            }

            item.Discard();
            return true;
        }
    }

    [Fact]
    public async Task UnknownPacketMalformedEnvelopeDeserializeFailAndHandlerException_AllReportedCleanly()
    {
        var drops = new ConcurrentQueue<PacketDropInfo>();
        var handlerExceptions = new ConcurrentQueue<(ushort PacketId, Exception Ex)>();
        var disconnected = new TaskCompletionSource<UdpDisconnectReason>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var disp = new ShardedWorkerDispatcher<EmptyApp>(
            workerCount: 1,
            onHandlerException: (_, pid, ex) => handlerExceptions.Enqueue((pid, ex)),
            exceptionPolicy: HandlerExceptionPolicy.DisconnectPeer);

        var reg = new PacketRegistry<EmptyApp>()
            .Register<FailingReadPacket>()
            .Register<ThrowingPacket>();

        await using var server = new DuneServer<EmptyApp>(
            EmptyApp.Instance,
            reg,
            disp,
            new DuneServerOptions<EmptyApp>
            {
                BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
                Transport = new UdpNetworkHostOptions { MaxConnections = 8, RequireHandshakeCookie = false },
                DisconnectOnInvalidInbound = false,
                OnPacketDropped = drops.Enqueue,
                OnPeerDisconnected = (_, r) => disconnected.TrySetResult(r),
            });
        server.Start();

        using var raw = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        raw.ReceiveTimeout = 2_000;
        raw.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        ulong sid = EncryptionUpgradeTests.PerformOneRttHandshake(raw, server.BoundEndPoint!);

        SendData(raw, server.BoundEndPoint!, sid, 1, [0xFF]);
        SendData(raw, server.BoundEndPoint!, sid, 2, [0x99, 0x99]);
        SendData(raw, server.BoundEndPoint!, sid, 3, [0x50, 0x00]);
        SendData(raw, server.BoundEndPoint!, sid, 4, [0x51, 0x00, 0x01]);

        UdpDisconnectReason reason = await disconnected.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        Assert.Equal(UdpDisconnectReason.ProtocolError, reason);

        Assert.Contains(drops, d => d.Reason == PacketDropReason.MalformedEnvelope);
        Assert.Contains(drops, d => d.Reason == PacketDropReason.UnknownPacketId && d.PacketId == 0x9999);
        Assert.Contains(drops, d => d.Reason == PacketDropReason.DeserializeFailed && d.PacketId == FailingReadPacket.PacketId);
        Assert.Contains(handlerExceptions, e => e.PacketId == ThrowingPacket.PacketId && e.Ex is InvalidOperationException);

        await server.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task DispatcherRejected_ReportsDropAndReleasesLease()
    {
        var rejectedDrop = new TaskCompletionSource<PacketDropInfo>(TaskCreationOptions.RunContinuationsAsynchronously);
        var dispatcher = new RejectingPacketsDispatcher();
        var reg = new PacketRegistry<EmptyApp>().Register<ThrowingPacket>();

        await using var server = new DuneServer<EmptyApp>(
            EmptyApp.Instance,
            reg,
            dispatcher,
            new DuneServerOptions<EmptyApp>
            {
                BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
                Transport = new UdpNetworkHostOptions { MaxConnections = 4, RequireHandshakeCookie = false },
                OnPacketDropped = info =>
                {
                    if (info.Reason == PacketDropReason.DispatcherRejected)
                    {
                        rejectedDrop.TrySetResult(info);
                    }
                },
            });
        server.Start();

        using var raw = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        raw.ReceiveTimeout = 2_000;
        raw.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        ulong sid = EncryptionUpgradeTests.PerformOneRttHandshake(raw, server.BoundEndPoint!);

        SendData(raw, server.BoundEndPoint!, sid, 1, [0x51, 0x00, 0x01]);

        PacketDropInfo drop = await rejectedDrop.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        Assert.Equal(PacketDropReason.DispatcherRejected, drop.Reason);
        Assert.Equal(ThrowingPacket.PacketId, drop.PacketId);

        await server.StopAsync(TestContext.Current.CancellationToken);
    }

    private static void SendData(Socket raw, EndPoint target, ulong sessionId, uint seq, ReadOnlySpan<byte> payload)
    {
        Span<byte> dgram = stackalloc byte[13 + payload.Length];
        dgram[0] = 0x06; // DataSequenced
        BinaryPrimitives.WriteUInt64LittleEndian(dgram[1..], sessionId);
        BinaryPrimitives.WriteUInt32LittleEndian(dgram[9..], seq);
        payload.CopyTo(dgram[13..]);
        raw.SendTo(dgram, SocketFlags.None, target);
    }
}
