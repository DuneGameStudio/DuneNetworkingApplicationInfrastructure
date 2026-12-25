using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using DuneNetworking;
using DuneNetworkingInfrastructure.Correlation;
using DuneNetworkingInfrastructure.Dispatch;
using DuneNetworkingInfrastructure.Packets;
using DuneNetworkingInfrastructure.Peers;
using DuneNetworkingInfrastructure.Security;

namespace DuneNetworkingInfrastructure.Tests.Packets;

public sealed class PacketBatchTests
{
    private struct OrderedMsg : IPacketData<OrderedMsg>
    {
        public static ushort PacketId => 0x0010;
        public int Seq;
        public int Value;

        public int GetMaxByteCount() => 8;

        public bool TryWrite(ref PacketWriter writer) =>
            writer.TryWriteInt32(Seq) && writer.TryWriteInt32(Value);

        public static bool TryRead(ref PacketReader reader, out OrderedMsg packet)
        {
            packet = default;
            return reader.TryReadInt32(out packet.Seq) && reader.TryReadInt32(out packet.Value);
        }
    }

    private struct BatchReq : ICorrelatedPacketData<BatchReq>
    {
        public static ushort PacketId => 0x0011;
        public int CorrelationId { get; set; }
        public int Seed;

        public int GetMaxByteCount() => 4;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt32(Seed);

        public static bool TryRead(ref PacketReader reader, out BatchReq packet)
        {
            packet = default;
            return reader.TryReadInt32(out packet.Seed);
        }
    }

    private struct BatchResp : ICorrelatedPacketData<BatchResp>
    {
        public static ushort PacketId => 0x0012;
        public int CorrelationId { get; set; }
        public int Doubled;

        public int GetMaxByteCount() => 4;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt32(Doubled);

        public static bool TryRead(ref PacketReader reader, out BatchResp packet)
        {
            packet = default;
            return reader.TryReadInt32(out packet.Doubled);
        }
    }

    private sealed class CountingCipher(IPacketCipher inner) : IPacketCipher
    {
        public int EncryptCalls;
        public int DecryptCalls;
        public int OverheadBytes => inner.OverheadBytes;

        public bool TryEncryptInPlace(Span<byte> buffer, int plaintextLength, out int ciphertextLength)
        {
            Interlocked.Increment(ref EncryptCalls);
            return inner.TryEncryptInPlace(buffer, plaintextLength, out ciphertextLength);
        }

        public bool TryDecryptInPlace(Span<byte> buffer, out int plaintextLength)
        {
            Interlocked.Increment(ref DecryptCalls);
            return inner.TryDecryptInPlace(buffer, out plaintextLength);
        }

        public void Dispose() => inner.Dispose();
    }

    private sealed class BatchReceiverApp
    {
        public readonly List<int> ObservedSeqs = [];
        public readonly Lock Sync = new();
        public int ExpectedCount;
        public TaskCompletionSource AllReceived = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Record(int seq)
        {
            using (Sync.EnterScope())
            {
                ObservedSeqs.Add(seq);
                if (ObservedSeqs.Count == ExpectedCount)
                {
                    AllReceived.TrySetResult();
                }
            }
        }
    }

    [Fact]
    public void Registry_RejectsReservedBatchPacketId()
    {
        var registry = new PacketRegistry<EmptyApp>();
        Assert.Throws<InvalidOperationException>(() =>
            registry.Register<ReservedPacket>(static (ref ReservedPacket _, DunePeer<EmptyApp> _) => { }));
    }

    private struct ReservedPacket : IPacketData<ReservedPacket>
    {
        public static ushort PacketId => PacketBatchWriter.BatchPacketId;
        public int GetMaxByteCount() => 0;
        public bool TryWrite(ref PacketWriter writer) => true;

        public static bool TryRead(ref PacketReader reader, out ReservedPacket packet)
        {
            packet = default;
            return true;
        }
    }

    [Fact]
    public async Task SendBatch_Encrypted_PreservesStrictFifoOrderAndUsesSingleCipherCall()
    {
        var ct = TestContext.Current.CancellationToken;
        byte[] key = RandomNumberGenerator.GetBytes(32);
        byte[] salt = RandomNumberGenerator.GetBytes(12);
        CountingCipher? cliCipher = null;
        CountingCipher? srvCipher = null;

        var srvApp = new BatchReceiverApp { ExpectedCount = 6 };
        var srvReg = new PacketRegistry<BatchReceiverApp>()
            .Register<OrderedMsg>(static (ref OrderedMsg msg, DunePeer<BatchReceiverApp> peer) =>
                peer.App.Record(msg.Seq))
            .RegisterCorrelated<BatchReq>(static (ref BatchReq req, DunePeer<BatchReceiverApp> peer) =>
            {
                var st = (Req: req, Resp: new BatchResp { Doubled = req.Seed * 2 }, After: new OrderedMsg { Seq = 999, Value = 1 });
                peer.SendBatch(256, ref st, static (ref PacketBatchWriter b, ref (BatchReq Req, BatchResp Resp, OrderedMsg After) s) =>
                    b.TryAddReply(in s.Req, in s.Resp) &&
                    b.TryAdd(in s.After));
            });

        var cliApp = new BatchReceiverApp { ExpectedCount = 1 };
        var cliReg = new PacketRegistry<BatchReceiverApp>()
            .Register<OrderedMsg>(static (ref OrderedMsg msg, DunePeer<BatchReceiverApp> peer) =>
                peer.App.Record(msg.Seq))
            .RegisterResponse<BatchResp>();

        await using var srvDisp = new ShardedWorkerDispatcher<BatchReceiverApp>(workerCount: 2);
        await using var server = new DuneServer<BatchReceiverApp>(
            srvApp,
            srvReg,
            srvDisp,
            new DuneServerOptions<BatchReceiverApp>
            {
                BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
                CipherFactory = (_, role) => srvCipher = new CountingCipher(new AesGcmPacketCipher(key, salt, role)),
            });
        server.Start();

        await using var cliDisp = new ShardedWorkerDispatcher<BatchReceiverApp>(workerCount: 2);
        await using var client = new DuneClient<BatchReceiverApp>(
            cliApp,
            cliReg,
            cliDisp,
            new DuneClientOptions<BatchReceiverApp>
            {
                RemoteEndPoint = server.BoundEndPoint!,
                Reconnect = new ReconnectPolicy { Enabled = false },
                CipherFactory = (_, role) => cliCipher = new CountingCipher(new AesGcmPacketCipher(key, salt, role)),
            });

        Assert.True((await client.ConnectAsync(ct)).IsSuccess);

        // Interleave normal Send(0) -> SendBatch(1,2,3,4) -> normal Send(5)
        Assert.Equal(SendStatus.Queued, client.Send(new OrderedMsg { Seq = 0, Value = 10 }));

        var batchState = (A: 1, B: 2, C: 3, D: 4);
        SendStatus batchStatus = client.SendBatch(256, ref batchState, static (ref PacketBatchWriter b, ref (int A, int B, int C, int D) s) =>
            b.TryAdd(new OrderedMsg { Seq = s.A }) &&
            b.TryAdd(new OrderedMsg { Seq = s.B }) &&
            b.TryAdd(new OrderedMsg { Seq = s.C }) &&
            b.TryAdd(new OrderedMsg { Seq = s.D }));
        Assert.Equal(SendStatus.Queued, batchStatus);

        Assert.Equal(SendStatus.Queued, client.Send(new OrderedMsg { Seq = 5, Value = 60 }));

        await srvApp.AllReceived.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);
        Assert.Equal([0, 1, 2, 3, 4, 5], srvApp.ObservedSeqs);

        // 3 wire frames total (1 normal + 1 batch + 1 normal), NOT 6!
        Assert.Equal(3, cliCipher!.EncryptCalls);
        Assert.Equal(3, srvCipher!.DecryptCalls);

        // Verify mixed correlated reply + fire-and-forget packet inside ONE server batch.
        CorrelationResult<BatchResp> corr = await client.SendRequestAsync<BatchReq, BatchResp>(
            new BatchReq { Seed = 21 },
            TimeSpan.FromSeconds(5),
            ct);
        Assert.True(corr.IsSuccess);
        Assert.Equal(42, corr.Response.Doubled);

        await cliApp.AllReceived.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);
        Assert.Equal([999], cliApp.ObservedSeqs);
    }

    [Fact]
    public async Task SendBatch_EmptyOrRollbackOrOverflow_DoesNotAdvanceCipherOrCorruptStream()
    {
        var ct = TestContext.Current.CancellationToken;
        byte[] key = RandomNumberGenerator.GetBytes(32);
        byte[] salt = RandomNumberGenerator.GetBytes(12);
        CountingCipher? cliCipher = null;

        var srvApp = new BatchReceiverApp { ExpectedCount = 2 };
        var srvReg = new PacketRegistry<BatchReceiverApp>()
            .Register<OrderedMsg>(static (ref OrderedMsg msg, DunePeer<BatchReceiverApp> peer) => peer.App.Record(msg.Seq));

        await using var disp = new ShardedWorkerDispatcher<BatchReceiverApp>(workerCount: 2);
        await using var server = new DuneServer<BatchReceiverApp>(
            srvApp,
            srvReg,
            disp,
            new DuneServerOptions<BatchReceiverApp>
            {
                BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
                CipherFactory = (_, role) => new AesGcmPacketCipher(key, salt, role),
            });
        server.Start();

        await using var client = new DuneClient<BatchReceiverApp>(
            new BatchReceiverApp(),
            new PacketRegistry<BatchReceiverApp>(),
            disp,
            new DuneClientOptions<BatchReceiverApp>
            {
                RemoteEndPoint = server.BoundEndPoint!,
                Reconnect = new ReconnectPolicy { Enabled = false },
                CipherFactory = (_, role) => cliCipher = new CountingCipher(new AesGcmPacketCipher(key, salt, role)),
            });

        Assert.True((await client.ConnectAsync(ct)).IsSuccess);

        // Empty batch rolls back.
        Assert.Equal(SendStatus.InvalidWriterLength, client.SendBatch(64, static (ref PacketBatchWriter _) => true));
        // Callback returning false rolls back even after adding a packet.
        Assert.Equal(SendStatus.InvalidWriterLength, client.SendBatch(64, static (ref PacketBatchWriter b) =>
        {
            Assert.True(b.TryAdd(new OrderedMsg { Seq = 777 }));
            return false;
        }));
        Assert.Equal(0, cliCipher!.EncryptCalls);

        // Tight batch capacity: 1st packet (12 B) fits in 20 B, 2nd does not -> TryAdd returns false cleanly, commit 1st!
        int added = 0;
        Assert.Equal(SendStatus.Queued, client.SendBatch(20, ref added, static (ref PacketBatchWriter b, ref int count) =>
        {
            if (b.TryAdd(new OrderedMsg { Seq = 10 })) count++;
            Assert.False(b.TryAdd(new OrderedMsg { Seq = 11 }));
            return count > 0;
        }));
        Assert.Equal(1, added);

        // Follow-up normal packet succeeds -> cipher nonce stayed perfectly in sync!
        Assert.Equal(SendStatus.Queued, client.Send(new OrderedMsg { Seq = 12 }));
        await srvApp.AllReceived.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);
        Assert.Equal([10, 12], srvApp.ObservedSeqs);
    }

    [Fact]
    public async Task InboundBatch_HandlesUnknownSubPacketAndRejectsMalformedOrNested()
    {
        var ct = TestContext.Current.CancellationToken;
        var drops = new ConcurrentBag<PacketDropInfo>();
        var disconnected = new TaskCompletionSource<DisconnectReason>(TaskCreationOptions.RunContinuationsAsynchronously);
        var srvApp = new BatchReceiverApp { ExpectedCount = 1 };
        var srvReg = new PacketRegistry<BatchReceiverApp>()
            .Register<OrderedMsg>(static (ref OrderedMsg msg, DunePeer<BatchReceiverApp> peer) => peer.App.Record(msg.Seq));

        await using var disp = new ShardedWorkerDispatcher<BatchReceiverApp>(workerCount: 2);
        await using var server = new DuneServer<BatchReceiverApp>(
            srvApp,
            srvReg,
            disp,
            new DuneServerOptions<BatchReceiverApp>
            {
                BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
                DisconnectOnInvalidInbound = true,
                OnPacketDropped = info => drops.Add(info),
                OnPeerDisconnected = (_, reason) => disconnected.TrySetResult(reason),
            });
        server.Start();

        using var raw = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        await raw.ConnectAsync(server.BoundEndPoint!, ct);

        // 1. Batch with 1 unknown packet (0x00EE) followed by 1 valid OrderedMsg(55) -> unknown dropped, valid executes!
        byte[] unknownAndValid = new byte[2 + 4 + (2 + 2) + (2 + 10)];
        int pos = 2;
        BinaryPrimitives.WriteUInt16LittleEndian(unknownAndValid.AsSpan(pos), PacketBatchWriter.BatchPacketId); pos += 2;
        BinaryPrimitives.WriteUInt16LittleEndian(unknownAndValid.AsSpan(pos), 2); pos += 2;
        BinaryPrimitives.WriteUInt16LittleEndian(unknownAndValid.AsSpan(pos), 2); pos += 2;
        BinaryPrimitives.WriteUInt16LittleEndian(unknownAndValid.AsSpan(pos), 0x00EE); pos += 2;
        BinaryPrimitives.WriteUInt16LittleEndian(unknownAndValid.AsSpan(pos), 10); pos += 2;
        BinaryPrimitives.WriteUInt16LittleEndian(unknownAndValid.AsSpan(pos), OrderedMsg.PacketId); pos += 2;
        BinaryPrimitives.WriteInt32LittleEndian(unknownAndValid.AsSpan(pos), 55); pos += 4;
        BinaryPrimitives.WriteInt32LittleEndian(unknownAndValid.AsSpan(pos), 9); pos += 4;
        BinaryPrimitives.WriteUInt16LittleEndian(unknownAndValid, (ushort)(unknownAndValid.Length - 2));
        await raw.SendAsync(unknownAndValid, SocketFlags.None, ct);

        await srvApp.AllReceived.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);
        Assert.Equal([55], srvApp.ObservedSeqs);
        Assert.Contains(drops, static d => d.Reason == PacketDropReason.UnknownPacketId && d.PacketId == 0x00EE);

        // 2. Nested 0xFFFF batch -> MalformedEnvelope + ProtocolError disconnect!
        byte[] nested = new byte[2 + 4 + 4];
        BinaryPrimitives.WriteUInt16LittleEndian(nested, 8);
        BinaryPrimitives.WriteUInt16LittleEndian(nested.AsSpan(2), PacketBatchWriter.BatchPacketId);
        BinaryPrimitives.WriteUInt16LittleEndian(nested.AsSpan(4), 1);
        BinaryPrimitives.WriteUInt16LittleEndian(nested.AsSpan(6), 2);
        BinaryPrimitives.WriteUInt16LittleEndian(nested.AsSpan(8), PacketBatchWriter.BatchPacketId);
        await raw.SendAsync(nested, SocketFlags.None, ct);

        DisconnectReason reason = await disconnected.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);
        Assert.Equal(DisconnectReason.ProtocolError, reason);
        Assert.Contains(drops, static d => d.Reason == PacketDropReason.MalformedEnvelope);
    }

    [Fact]
    public async Task SendBatch_Encrypted_ZeroSteadyStateAllocations()
    {
        var ct = TestContext.Current.CancellationToken;
        byte[] key = RandomNumberGenerator.GetBytes(32);
        byte[] salt = RandomNumberGenerator.GetBytes(12);
        int received = 0;
        var batchSignal = new AutoResetEvent(false);

        var srvReg = new PacketRegistry<EmptyApp>()
            .Register<OrderedMsg>(static (ref OrderedMsg msg, DunePeer<EmptyApp> peer) =>
            {
                if (msg.Seq == 7)
                {
                    peer.Send(in msg);
                }
            });

        var cliReg = new PacketRegistry<EmptyApp>()
            .Register<OrderedMsg>((ref OrderedMsg _, DunePeer<EmptyApp> _) =>
            {
                Interlocked.Increment(ref received);
                batchSignal.Set();
            });

        await using var srvDisp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 2);
        await using var cliDisp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 2);
        await using var server = new DuneServer<EmptyApp>(
            EmptyApp.Instance,
            srvReg,
            srvDisp,
            new DuneServerOptions<EmptyApp>
            {
                BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
                CipherFactory = (_, role) => new AesGcmPacketCipher(key, salt, role),
            });
        server.Start();

        await using var client = new DuneClient<EmptyApp>(
            EmptyApp.Instance,
            cliReg,
            cliDisp,
            new DuneClientOptions<EmptyApp>
            {
                RemoteEndPoint = server.BoundEndPoint!,
                Reconnect = new ReconnectPolicy { Enabled = false },
                CipherFactory = (_, role) => new AesGcmPacketCipher(key, salt, role),
            });
        Assert.True((await client.ConnectAsync(ct)).IsSuccess);

        // Warm up JIT (including Tier 1 PGO) & buffers.
        int dummy = 8;
        PacketBatchAction<int> writerAction = static (ref PacketBatchWriter b, ref int count) =>
        {
            for (int k = 0; k < count; k++)
            {
                if (!b.TryAdd(new OrderedMsg { Seq = k, Value = k * 3 }))
                {
                    return false;
                }
            }

            return true;
        };

        for (int i = 0; i < 2_000; i++)
        {
            if (client.SendBatch(256, ref dummy, writerAction) != SendStatus.Queued)
            {
                Assert.Fail("Warmup SendBatch failed.");
            }

            Assert.True(batchSignal.WaitOne(5_000));
        }

        long before = GC.GetAllocatedBytesForCurrentThread();
        const int Iterations = 5_000;
        for (int i = 0; i < Iterations; i++)
        {
            if (client.SendBatch(256, ref dummy, writerAction) != SendStatus.Queued)
            {
                Assert.Fail("SendBatch failed.");
            }

            if (!batchSignal.WaitOne(5_000))
            {
                Assert.Fail("Timed out waiting for batch reply.");
            }
        }

        long after = GC.GetAllocatedBytesForCurrentThread();
        batchSignal.Dispose();
        Assert.Equal(0, after - before);
        Assert.Equal(2_000 + Iterations, received);
    }
}
