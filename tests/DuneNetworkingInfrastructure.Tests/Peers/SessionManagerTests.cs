using DuneNetworkingUDP;
using DuneNetworkingInfrastructure.Packets;
using DuneNetworkingInfrastructure.Peers;

namespace DuneNetworkingInfrastructure.Tests.Peers;

public sealed class SessionManagerTests
{
    private struct PingData : IPacketData<PingData>
    {
        public static ushort PacketId => 0x0001;
        public int GetMaxByteCount() => 4;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt32(1);
        public static bool TryRead(ref PacketReader reader, out PingData packet)
        {
            packet = default;
            return reader.TryReadInt32(out _);
        }
    }

    private static DunePeer<EmptyApp> CreateStubPeer(int slot) =>
        new(null, new UdpConnectionHandle(slot, 1), null, EmptyApp.Instance, 1_024, 16, 0, true, UdpDeliveryMode.UnreliableSequenced, null, null, null, null);

    [Fact]
    public void JoinMoveLeaveAndRemoveSession_MaintainExactMembership()
    {
        var manager = new SessionManager<EmptyApp>();
        DunePeer<EmptyApp> p1 = CreateStubPeer(0);
        DunePeer<EmptyApp> p2 = CreateStubPeer(1);

        PeerSession<EmptyApp> lobby = manager.JoinSession(p1, "lobby");
        manager.JoinSession(p2, "lobby");
        Assert.Equal(2, lobby.MemberCount);
        Assert.Same(lobby, p1.CurrentSession);

        // Joining arena atomically leaves lobby.
        PeerSession<EmptyApp> arena = manager.JoinSession(p1, "arena");
        Assert.Equal(1, lobby.MemberCount);
        Assert.Equal(1, arena.MemberCount);
        Assert.Same(arena, p1.CurrentSession);

        Assert.True(manager.LeaveSession(p2));
        Assert.Null(p2.CurrentSession);
        Assert.Equal(0, lobby.MemberCount);

        Assert.True(manager.RemoveSession("arena"));
        Assert.Null(p1.CurrentSession);
        Assert.False(manager.TryGetSession("arena", out _));
    }

    [Fact]
    public async Task ConcurrentJoinLeaveAndBroadcast_16Threads_ZeroExceptionsAndZeroSteadyAlloc()
    {
        var manager = new SessionManager<EmptyApp>();
        PeerSession<EmptyApp> room = manager.GetOrCreateSession("battle");
        var peers = Enumerable.Range(0, 32).Select(CreateStubPeer).ToArray();
        var pkt = new PingData();

        var tasks = new Task[16];
        for (int t = 0; t < tasks.Length; t++)
        {
            int id = t;
            tasks[t] = Task.Run(() =>
            {
                for (int i = 0; i < 2_000; i++)
                {
                    if ((id & 1) == 0)
                    {
                        DunePeer<EmptyApp> p = peers[(id + i) & 31];
                        if ((i & 1) == 0)
                        {
                            manager.JoinSession(p, "battle");
                        }
                        else
                        {
                            manager.LeaveSession(p);
                        }
                    }
                    else
                    {
                        room.Broadcast(in pkt);
                    }
                }
            }, TestContext.Current.CancellationToken);
        }

        await Task.WhenAll(tasks);

        // Verify steady-state broadcast allocates 0 bytes.
        foreach (DunePeer<EmptyApp> p in peers)
        {
            manager.JoinSession(p, "battle");
        }

        room.Broadcast(in pkt);
        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 1_000; i++)
        {
            room.Broadcast(in pkt);
        }

        long after = GC.GetAllocatedBytesForCurrentThread();
        Assert.Equal(0, after - before);
    }
}
