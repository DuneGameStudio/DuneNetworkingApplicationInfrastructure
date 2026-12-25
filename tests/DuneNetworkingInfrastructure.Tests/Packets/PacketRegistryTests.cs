using DuneNetworkingUDP;
using DuneNetworkingInfrastructure.Packets;
using DuneNetworkingInfrastructure.Peers;

namespace DuneNetworkingInfrastructure.Tests.Packets;

public sealed class PacketRegistryTests
{
    private sealed class CounterApp
    {
        public long Total;
    }

    private struct AddPacket : IPacket<AddPacket, CounterApp>
    {
        public static ushort PacketId => 0x0010;
        public int Delta;

        public int GetMaxByteCount() => 4;

        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt32(Delta);

        public static bool TryRead(ref PacketReader reader, out AddPacket packet)
        {
            packet = default;
            return reader.TryReadInt32(out packet.Delta);
        }

        public void Execute(DunePeer<CounterApp> peer) => peer.App.Total += Delta;
    }

    private struct DuplicateIdPacket : IPacketData<DuplicateIdPacket>
    {
        public static ushort PacketId => 0x0010;
        public int GetMaxByteCount() => 0;
        public bool TryWrite(ref PacketWriter writer) => true;
        public static bool TryRead(ref PacketReader reader, out DuplicateIdPacket packet)
        {
            packet = default;
            return true;
        }
    }

    [Fact]
    public void Registry_RejectsDuplicatesAndPostFreezeMutations()
    {
        var registry = new PacketRegistry<CounterApp>();
        registry.Register<AddPacket>();

        Assert.Throws<InvalidOperationException>(() =>
            registry.Register<DuplicateIdPacket>((ref DuplicateIdPacket _, DunePeer<CounterApp> _) => { }));

        registry.Freeze();
        Assert.True(registry.IsFrozen);

        Assert.Throws<InvalidOperationException>(() =>
            registry.Register<DuplicateIdPacket>((ref DuplicateIdPacket _, DunePeer<CounterApp> _) => { }));
    }

    [Fact]
    public void FrozenDispatch_StructPacket_AllocatesZeroBytesAcross100KInvocations()
    {
        var app = new CounterApp();
        var registry = new PacketRegistry<CounterApp>().Register<AddPacket>();
        registry.Freeze();

        Assert.True(registry.TryLookup(AddPacket.PacketId, out PacketDispatchEntry<CounterApp> entry));
        Assert.False(entry.IsCorrelated);

        var peer = new DunePeer<CounterApp>(
            host: null,
            handle: new UdpConnectionHandle(0, 1),
            remoteEndPoint: null,
            app: app,
            maxPayloadLength: 1_024,
            maxPendingRequests: 16,
            maxConsecutiveSendDrops: 0,
            disconnectOnInvalidInbound: true,
            defaultDeliveryMode: UdpDeliveryMode.UnreliableSequenced,
            initialCipher: null,
            onPeerConnected: null,
            onPeerDisconnected: null,
            onPacketDropped: null);

        byte[] body = [1, 0, 0, 0];

        // Warm up JIT.
        for (int i = 0; i < 64; i++)
        {
            entry.Trampoline!(peer, body, 0);
        }

        app.Total = 0;
        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 100_000; i++)
        {
            entry.Trampoline!(peer, body, 0);
        }

        long after = GC.GetAllocatedBytesForCurrentThread();

        Assert.Equal(100_000, app.Total);
        Assert.Equal(0, after - before);
    }
}
