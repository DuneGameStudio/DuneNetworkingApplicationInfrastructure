using System.Diagnostics;
using DuneNetworkingUDP;
using DuneNetworkingInfrastructure.Correlation;
using DuneNetworkingInfrastructure.Packets;
using DuneNetworkingInfrastructure.Peers;

namespace DuneNetworkingInfrastructure.Tests.Correlation;

public sealed class RequestCorrelatorTests
{
    private struct EchoCorrelated : ICorrelatedPacket<EchoCorrelated, List<int>>
    {
        public static ushort PacketId => 0x0040;
        public int CorrelationId { get; set; }
        public int Value;

        public int GetMaxByteCount() => 4;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt32(Value);
        public static bool TryRead(ref PacketReader reader, out EchoCorrelated packet)
        {
            packet = default;
            return reader.TryReadInt32(out packet.Value);
        }

        public void Execute(DunePeer<List<int>> peer) => peer.App.Add(Value);
    }

    private struct OtherResponse : ICorrelatedPacketData<OtherResponse>
    {
        public static ushort PacketId => 0x0041;
        public int CorrelationId { get; set; }
        public int GetMaxByteCount() => 0;
        public bool TryWrite(ref PacketWriter writer) => true;
        public static bool TryRead(ref PacketReader reader, out OtherResponse packet)
        {
            packet = default;
            return true;
        }
    }

    [Fact]
    public async Task ReplyBit_PreventsBidirectionalSameIdCollisionEvenForSamePacketType()
    {
        var executedRequests = new List<int>();
        var registry = new PacketRegistry<List<int>>().RegisterCorrelated<EchoCorrelated>();
        registry.Freeze();

        var peer = new DunePeer<List<int>>(
            null, new UdpConnectionHandle(0, 1), null, executedRequests, 1_024, 16, 0, true, UdpDeliveryMode.UnreliableSequenced, null, null, null, null);

        // Register a pending outgoing request with requestId = 1 on the peer's correlator.
        var correlator = new RequestCorrelator(maxPending: 16);
        Assert.True(correlator.TryRegisterValueTask<EchoCorrelated>(TimeSpan.FromSeconds(5), out int reqId, out PendingRequestNode<EchoCorrelated>? node, out _));
        Assert.Equal(1, reqId);
        var pendingTask = new ValueTask<CorrelationResult<EchoCorrelated>>(node!, node!.Version);

        // Incoming REQUEST from remote peer ALSO has id = 1, bit 31 = 0 -> must execute handler, NOT collide with pending request 1!
        Assert.True(registry.TryLookup(EchoCorrelated.PacketId, out PacketDispatchEntry<List<int>> entry));
        byte[] reqBody = [77, 0, 0, 0];
        entry.Trampoline!(peer, reqBody, wireCorrelationId: 1);
        Assert.Equal([77], executedRequests);
        Assert.False(pendingTask.IsCompleted);

        // Incoming REPLY has id = 1 | ReplyBit -> routes strictly to correlator and completes pendingTask!
        var reply = new EchoCorrelated { CorrelationId = 1, Value = 999 };
        Assert.True(correlator.TryCompleteResponse(1, in reply));

        CorrelationResult<EchoCorrelated> result = await pendingTask;
        Assert.True(result.IsSuccess);
        Assert.Equal(999, result.Response.Value);
    }

    [Fact]
    public async Task QueueFullAndTypeMismatch_FailWithExactReasons()
    {
        var correlator = new RequestCorrelator(maxPending: 2);

        Assert.True(correlator.TryRegisterValueTask<EchoCorrelated>(TimeSpan.FromSeconds(5), out int id1, out PendingRequestNode<EchoCorrelated>? n1, out _));
        Assert.True(correlator.TryRegisterValueTask<EchoCorrelated>(TimeSpan.FromSeconds(5), out int id2, out PendingRequestNode<EchoCorrelated>? n2, out _));
        Assert.False(correlator.TryRegisterValueTask<EchoCorrelated>(TimeSpan.FromSeconds(5), out _, out _, out CorrelationFailure overflow));
        Assert.Equal(CorrelationFailure.QueueFull, overflow);

        // Wrong response type completes id1 with TypeMismatch.
        var wrong = new OtherResponse();
        Assert.True(correlator.TryCompleteResponse(id1, in wrong));
        CorrelationResult<EchoCorrelated> r1 = await new ValueTask<CorrelationResult<EchoCorrelated>>(n1!, n1!.Version);
        Assert.False(r1.IsSuccess);
        Assert.Equal(CorrelationFailure.TypeMismatch, r1.Failure);

        // FailAll clears id2 with ConnectionLost.
        correlator.FailAll(CorrelationFailure.ConnectionLost);
        CorrelationResult<EchoCorrelated> r2 = await new ValueTask<CorrelationResult<EchoCorrelated>>(n2!, n2!.Version);
        Assert.False(r2.IsSuccess);
        Assert.Equal(CorrelationFailure.ConnectionLost, r2.Failure);
        Assert.Equal(0, correlator.PendingCount);
    }

    [Fact]
    public async Task ConcurrentSettlementAndCancellationPoolRace_25KIterations_NeverDoubleSettlesOrCancelsNextRequest()
    {
        var correlator = new RequestCorrelator(maxPending: 128);

        for (int i = 0; i < 25_000; i++)
        {
            using var cts = new CancellationTokenSource();
            Assert.True(correlator.TryRegisterValueTask<EchoCorrelated>(TimeSpan.Zero, out int reqId, out PendingRequestNode<EchoCorrelated>? node, out _));
            node!.AttachCancellation(cts.Token);
            var vt = new ValueTask<CorrelationResult<EchoCorrelated>>(node, node.Version);

            int iter = i;
            Task t1 = Task.Run(() =>
            {
                var resp = new EchoCorrelated { Value = iter };
                correlator.TryCompleteResponse(reqId, in resp);
            }, TestContext.Current.CancellationToken);

            Task t2 = Task.Run(() =>
            {
                if ((iter & 1) == 0)
                {
                    cts.Cancel();
                }
                else
                {
                    correlator.SweepExpired(Stopwatch.GetTimestamp() + Stopwatch.Frequency);
                }
            }, TestContext.Current.CancellationToken);

            CorrelationResult<EchoCorrelated> res = await vt;
            await Task.WhenAll(t1, t2);

            if (res.IsSuccess)
            {
                Assert.Equal(iter, res.Response.Value);
            }
            else
            {
                Assert.True(res.Failure is CorrelationFailure.Cancelled or CorrelationFailure.TimedOut);
            }
        }

        // Verify next request rented from pool is never spuriously cancelled by earlier racing tokens.
        Assert.True(correlator.TryRegisterValueTask<EchoCorrelated>(TimeSpan.FromSeconds(10), out int cleanId, out PendingRequestNode<EchoCorrelated>? cleanNode, out _));
        var cleanTask = new ValueTask<CorrelationResult<EchoCorrelated>>(cleanNode!, cleanNode!.Version);
        Assert.False(cleanTask.IsCompleted);
        var ok = new EchoCorrelated { Value = 12345 };
        Assert.True(correlator.TryCompleteResponse(cleanId, in ok));
        CorrelationResult<EchoCorrelated> cleanRes = await cleanTask;
        Assert.True(cleanRes.IsSuccess);
        Assert.Equal(12345, cleanRes.Response.Value);
        Assert.Equal(0, correlator.PendingCount);
    }

    [Fact]
    public async Task PooledValueTaskCorrelator_AllocatesZeroBytesInSteadyState()
    {
        var correlator = new RequestCorrelator(maxPending: 16);

        // Warm up pool & dictionary.
        for (int i = 0; i < 64; i++)
        {
            correlator.TryRegisterValueTask<EchoCorrelated>(TimeSpan.FromSeconds(5), out int id, out PendingRequestNode<EchoCorrelated>? n, out _);
            var resp = new EchoCorrelated { Value = i };
            correlator.TryCompleteResponse(id, in resp);
            _ = await new ValueTask<CorrelationResult<EchoCorrelated>>(n!, n!.Version);
        }

        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 10_000; i++)
        {
            correlator.TryRegisterValueTask<EchoCorrelated>(TimeSpan.FromSeconds(5), out int id, out PendingRequestNode<EchoCorrelated>? n, out _);
            var resp = new EchoCorrelated { Value = i };
            correlator.TryCompleteResponse(id, in resp);
            CorrelationResult<EchoCorrelated> r = await new ValueTask<CorrelationResult<EchoCorrelated>>(n!, n!.Version);
            if (!r.IsSuccess || r.Response.Value != i)
            {
                throw new InvalidOperationException();
            }
        }

        long after = GC.GetAllocatedBytesForCurrentThread();
        Assert.Equal(0, after - before);
    }
}
