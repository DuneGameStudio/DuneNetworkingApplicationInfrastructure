using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using DuneNetworking;
using DuneNetworkingInfrastructure.Dispatch;
using DuneNetworkingInfrastructure.Packets;
using DuneNetworkingInfrastructure.Peers;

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

    private struct LargeBlobPacket : IPacketData<LargeBlobPacket>
    {
        public static ushort PacketId => 0x0052;
        public byte[] Data;
        public int GetMaxByteCount() => 2 + Data.Length;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteBytes(Data);
        public static bool TryRead(ref PacketReader reader, out LargeBlobPacket packet)
        {
            packet = default;
            return reader.TryReadBytesSpan(out _);
        }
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
        var disconnected = new TaskCompletionSource<DisconnectReason>(TaskCreationOptions.RunContinuationsAsynchronously);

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
                Transport = new NetworkHostOptions { MaxConnections = 8 },
                DisconnectOnInvalidInbound = false,
                OnPacketDropped = drops.Enqueue,
                OnPeerDisconnected = (_, r) => disconnected.TrySetResult(r),
            });
        server.Start();

        using var sock = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        await sock.ConnectAsync(server.BoundEndPoint!, TestContext.Current.CancellationToken);

        // 1. 1-byte malformed envelope ([len=1][0xFF]).
        await sock.SendAsync(new byte[] { 1, 0, 0xFF }, SocketFlags.None, TestContext.Current.CancellationToken);
        // 2. Unknown PacketId 0x9999 ([len=2][0x99, 0x99]).
        await sock.SendAsync(new byte[] { 2, 0, 0x99, 0x99 }, SocketFlags.None, TestContext.Current.CancellationToken);
        // 3. FailingReadPacket 0x0050 ([len=2][0x50, 0x00]).
        await sock.SendAsync(new byte[] { 2, 0, 0x50, 0x00 }, SocketFlags.None, TestContext.Current.CancellationToken);
        // 4. ThrowingPacket 0x0051 ([len=3][0x51, 0x00, 0x01]) -> HandlerExceptionPolicy.DisconnectPeer disconnects!
        await sock.SendAsync(new byte[] { 3, 0, 0x51, 0x00, 0x01 }, SocketFlags.None, TestContext.Current.CancellationToken);

        DisconnectReason reason = await disconnected.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        Assert.Equal(DisconnectReason.ProtocolError, reason);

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
                Transport = new NetworkHostOptions { MaxConnections = 4 },
                OnPacketDropped = info =>
                {
                    if (info.Reason == PacketDropReason.DispatcherRejected)
                    {
                        rejectedDrop.TrySetResult(info);
                    }
                },
            });
        server.Start();

        using var sock = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        await sock.ConnectAsync(server.BoundEndPoint!, TestContext.Current.CancellationToken);
        await sock.SendAsync(new byte[] { 3, 0, 0x51, 0x00, 0x01 }, SocketFlags.None, TestContext.Current.CancellationToken);

        PacketDropInfo drop = await rejectedDrop.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        Assert.Equal(PacketDropReason.DispatcherRejected, drop.Reason);
        Assert.Equal(ThrowingPacket.PacketId, drop.PacketId);

        await server.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task MaxConsecutiveSendDrops_AutoDisconnectsSlowPeerWithSendBackpressure()
    {
        var peerConnected = new TaskCompletionSource<DunePeer<EmptyApp>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var peerDisconnected = new TaskCompletionSource<DisconnectReason>(TaskCreationOptions.RunContinuationsAsynchronously);
        var bufferFullDrops = 0;

        await using var disp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        await using var server = new DuneServer<EmptyApp>(
            EmptyApp.Instance,
            new PacketRegistry<EmptyApp>(),
            disp,
            new DuneServerOptions<EmptyApp>
            {
                BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
                Transport = new NetworkHostOptions
                {
                    MaxConnections = 4,
                    ReceiveBufferBytes = 65_536,
                    SendBufferBytes = 65_536,
                    MaxPayloadLength = 30_000,
                    SocketSendBufferBytes = 4_096,
                },
                MaxConsecutiveSendDrops = 3,
                OnPeerConnected = p => peerConnected.TrySetResult(p),
                OnPeerDisconnected = (_, r) => peerDisconnected.TrySetResult(r),
                OnPacketDropped = d =>
                {
                    if (d.Reason == PacketDropReason.SendBufferFull)
                    {
                        Interlocked.Increment(ref bufferFullDrops);
                    }
                },
            });
        server.Start();

        using var stalledClient = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp)
        {
            ReceiveBufferSize = 4_096,
        };
        await stalledClient.ConnectAsync(server.BoundEndPoint!, TestContext.Current.CancellationToken);

        DunePeer<EmptyApp> peer = await peerConnected.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        var blob = new LargeBlobPacket { Data = new byte[20_000] };

        for (int i = 0; i < 200 && peer.IsConnected; i++)
        {
            peer.Send(in blob);
        }

        DisconnectReason reason = await peerDisconnected.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        Assert.Equal(DisconnectReason.SendBackpressure, reason);
        Assert.True(Volatile.Read(ref bufferFullDrops) >= 3);

        await server.StopAsync(TestContext.Current.CancellationToken);
    }
}
