using System.Collections.Concurrent;
using DuneNetworkingUDP;
using DuneNetworkingInfrastructure.Dispatch;
using DuneNetworkingInfrastructure.Peers;

namespace DuneNetworkingInfrastructure.Tests.Dispatch;

public sealed class PacketDispatcherTests
{
    [Fact]
    public async Task ShardedWorkerDispatcher_PreservesStrictPerPeerOrderOffCallerThread()
    {
        const int PeerCount = 64;
        const int PacketsPerPeer = 20;

        int callerThreadId = Environment.CurrentManagedThreadId;
        var executedOnCallerThread = 0;
        var orderingViolations = 0;
        var peerStage = new ConcurrentDictionary<int, int>();
        var disconnectedCount = 0;
        var allDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var dispatcher = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 4, drainOnDispose: true);

        var peers = new DunePeer<EmptyApp>[PeerCount];
        for (int i = 0; i < PeerCount; i++)
        {
            int slot = i;
            peers[i] = new DunePeer<EmptyApp>(
                host: null,
                handle: new UdpConnectionHandle(slot, 1),
                remoteEndPoint: null,
                app: EmptyApp.Instance,
                maxPayloadLength: 1_024,
                maxPendingRequests: 16,
                maxConsecutiveSendDrops: 0,
                disconnectOnInvalidInbound: true,
                defaultDeliveryMode: UdpDeliveryMode.UnreliableSequenced,
                initialCipher: null,
                onPeerConnected: p =>
                {
                    if (Environment.CurrentManagedThreadId == callerThreadId || !dispatcher.IsCurrentThreadWorker)
                    {
                        Interlocked.Increment(ref executedOnCallerThread);
                    }

                    if (!peerStage.TryAdd(p.Handle.SlotIndex, 0))
                    {
                        Interlocked.Increment(ref orderingViolations);
                    }
                },
                onPeerDisconnected: (p, _) =>
                {
                    if (Environment.CurrentManagedThreadId == callerThreadId || !dispatcher.IsCurrentThreadWorker)
                    {
                        Interlocked.Increment(ref executedOnCallerThread);
                    }

                    if (!peerStage.TryGetValue(p.Handle.SlotIndex, out int count) || count != PacketsPerPeer)
                    {
                        Interlocked.Increment(ref orderingViolations);
                    }

                    if (Interlocked.Increment(ref disconnectedCount) == PeerCount)
                    {
                        allDone.TrySetResult();
                    }
                },
                onPacketDropped: null);

            Assert.True(dispatcher.TryEnqueue(NetworkWorkItem<EmptyApp>.CreateConnected(peers[i])));
        }

        for (int seq = 0; seq < PacketsPerPeer; seq++)
        {
            int expectedSeq = seq;
            for (int i = 0; i < PeerCount; i++)
            {
                DunePeer<EmptyApp> peer = peers[i];
                var item = NetworkWorkItem<EmptyApp>.CreatePacket(
                    peer,
                    default,
                    (p, _, cid) =>
                    {
                        if (Environment.CurrentManagedThreadId == callerThreadId || !dispatcher.IsCurrentThreadWorker)
                        {
                            Interlocked.Increment(ref executedOnCallerThread);
                        }

                        if (!peerStage.TryGetValue(p.Handle.SlotIndex, out int current) || current != cid)
                        {
                            Interlocked.Increment(ref orderingViolations);
                        }

                        peerStage[p.Handle.SlotIndex] = current + 1;
                        return true;
                    },
                    plaintextLength: 2,
                    packetId: 1,
                    wireCorrelationId: expectedSeq,
                    isCorrelated: false);

                Assert.True(dispatcher.TryEnqueue(item));
            }
        }

        for (int i = 0; i < PeerCount; i++)
        {
            Assert.True(dispatcher.TryEnqueue(NetworkWorkItem<EmptyApp>.CreateDisconnected(peers[i], UdpDisconnectReason.RemoteClosed)));
        }

        await allDone.Task.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);

        Assert.Equal(0, executedOnCallerThread);
        Assert.Equal(0, orderingViolations);
        Assert.Equal(PeerCount, disconnectedCount);
    }

    [Fact]
    public async Task ShardedWorkerDispatcher_WithSpinIterations_ValidatesAndPreservesOrder()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new ShardedWorkerDispatcher<EmptyApp>(spinIterations: -1));

        const int Messages = 500;
        var orderingViolations = 0;
        var nextExpected = 0;
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var dispatcher = new ShardedWorkerDispatcher<EmptyApp>(
            workerCount: 2,
            drainOnDispose: true,
            spinIterations: 512);

        var peer = new DunePeer<EmptyApp>(
            null,
            new UdpConnectionHandle(0, 1),
            null,
            EmptyApp.Instance,
            1_024,
            16,
            0,
            true,
            UdpDeliveryMode.UnreliableSequenced,
            null,
            null,
            (_, _) => done.TrySetResult(),
            null);

        Assert.True(dispatcher.TryEnqueue(NetworkWorkItem<EmptyApp>.CreateConnected(peer)));
        for (int i = 0; i < Messages; i++)
        {
            Assert.True(dispatcher.TryEnqueue(NetworkWorkItem<EmptyApp>.CreatePacket(
                peer,
                default,
                (_, _, seq) =>
                {
                    if (nextExpected != seq)
                    {
                        Interlocked.Increment(ref orderingViolations);
                    }

                    nextExpected = seq + 1;
                    return true;
                },
                plaintextLength: 2,
                packetId: 1,
                wireCorrelationId: i,
                isCorrelated: false)));
        }

        Assert.True(dispatcher.TryEnqueue(NetworkWorkItem<EmptyApp>.CreateDisconnected(peer, UdpDisconnectReason.RemoteClosed)));
        await done.Task.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);

        Assert.Equal(0, orderingViolations);
        Assert.Equal(Messages, nextExpected);
    }

    [Fact]
    public void ManualPumpDispatcher_ExecutesOnCallingThreadAndSurfacesExceptions()
    {
        int callerThread = Environment.CurrentManagedThreadId;
        int executedThread = -1;
        using var pump = new ManualPumpDispatcher<EmptyApp>(maxQueuedItems: 2);

        var peer = new DunePeer<EmptyApp>(
            null,
            new UdpConnectionHandle(0, 1),
            null,
            EmptyApp.Instance,
            1_024,
            16,
            0,
            true,
            UdpDeliveryMode.UnreliableSequenced,
            null,
            _ => executedThread = Environment.CurrentManagedThreadId,
            null,
            null);

        Assert.True(pump.TryEnqueue(NetworkWorkItem<EmptyApp>.CreateConnected(peer)));
        Assert.True(pump.TryEnqueue(NetworkWorkItem<EmptyApp>.CreatePacket(
            peer,
            default,
            (_, _, _) => throw new InvalidOperationException("user-handler-bug"),
            plaintextLength: 2,
            packetId: 9,
            wireCorrelationId: 0,
            isCorrelated: false)));

        // Cap of 2 enforced cleanly.
        Assert.False(pump.TryEnqueue(NetworkWorkItem<EmptyApp>.CreateDisconnected(peer, UdpDisconnectReason.LocalDisconnect)));

        Assert.Equal(1, pump.Pump(maxItems: 1));
        Assert.Equal(callerThread, executedThread);
        Assert.Equal(1, pump.PendingCount);

        Assert.Throws<InvalidOperationException>(() => pump.Pump());
        Assert.Equal(0, pump.PendingCount);
    }
}
