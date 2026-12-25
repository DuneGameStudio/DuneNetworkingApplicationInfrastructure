using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using DuneNetworkingUDP;
using DuneNetworkingInfrastructure.Correlation;
using DuneNetworkingInfrastructure.Dispatch;
using DuneNetworkingInfrastructure.Packets;
using DuneNetworkingInfrastructure.Peers;
using DuneNetworkingInfrastructure.Security;
using DuneNetworkingInfrastructure.Tests.Security;

namespace DuneNetworkingInfrastructure.Tests.Packets;

public sealed class PacketBatchTests
{
    private struct OrderedMsg : IPacketData<OrderedMsg>
    {
        public static ushort PacketId => 0x0010;
        public int Seq;
        public int Value;
        public int GetMaxByteCount() => 8;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt32(Seq) && writer.TryWriteInt32(Value);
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
    public void Registry_RejectsReservedBatchPacketId()
    {
        var registry = new PacketRegistry<EmptyApp>();
        Assert.Throws<InvalidOperationException>(() =>
            registry.Register<ReservedPacket>(static (ref ReservedPacket _, DunePeer<EmptyApp> _) => { }));
    }

    [Fact]
    public async Task SendBatch_Encrypted_PreservesFifoOrderAndUsesSingleCipherCall()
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
                CipherFactory = (_, role) => srvCipher = new CountingCipher(new DatagramAesGcmPacketCipher(key, salt, role)),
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
                CipherFactory = (_, role) => cliCipher = new CountingCipher(new DatagramAesGcmPacketCipher(key, salt, role)),
            });

        Assert.True((await client.ConnectAsync(ct)).IsSuccess);

        Assert.Equal(UdpSendStatus.Sent, client.Send(new OrderedMsg { Seq = 0, Value = 10 }));

        var batchState = (A: 1, B: 2, C: 3, D: 4);
        UdpSendStatus batchStatus = client.SendBatch(256, ref batchState, static (ref PacketBatchWriter b, ref (int A, int B, int C, int D) s) =>
            b.TryAdd(new OrderedMsg { Seq = s.A }) &&
            b.TryAdd(new OrderedMsg { Seq = s.B }) &&
            b.TryAdd(new OrderedMsg { Seq = s.C }) &&
            b.TryAdd(new OrderedMsg { Seq = s.D }));
        Assert.Equal(UdpSendStatus.Sent, batchStatus);

        Assert.Equal(UdpSendStatus.Sent, client.Send(new OrderedMsg { Seq = 5, Value = 60 }));

        await srvApp.AllReceived.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);
        Assert.Equal([0, 1, 2, 3, 4, 5], srvApp.ObservedSeqs);
        Assert.Equal(3, cliCipher!.EncryptCalls);
        Assert.Equal(3, srvCipher!.DecryptCalls);

        CorrelationResult<BatchResp> corr = await client.SendRequestAsync<BatchReq, BatchResp>(
            new BatchReq { Seed = 21 },
            TimeSpan.FromSeconds(5),
            cancellationToken: ct);
        Assert.True(corr.IsSuccess);
        Assert.Equal(42, corr.Response.Doubled);

        await cliApp.AllReceived.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);
        Assert.Equal([999], cliApp.ObservedSeqs);
    }

    [Fact]
    public async Task SendBatch_EmptyOrRollbackOrOverflow_DoesNotAdvanceCipherOrCorruptSession()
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
                CipherFactory = (_, role) => new DatagramAesGcmPacketCipher(key, salt, role),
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
                CipherFactory = (_, role) => cliCipher = new CountingCipher(new DatagramAesGcmPacketCipher(key, salt, role)),
            });

        Assert.True((await client.ConnectAsync(ct)).IsSuccess);

        Assert.Equal(UdpSendStatus.InvalidWriterLength, client.SendBatch(64, static (ref PacketBatchWriter _) => true));
        Assert.Equal(UdpSendStatus.InvalidWriterLength, client.SendBatch(64, static (ref PacketBatchWriter b) =>
        {
            Assert.True(b.TryAdd(new OrderedMsg { Seq = 777 }));
            return false;
        }));
        Assert.Equal(0, cliCipher!.EncryptCalls);

        int added = 0;
        Assert.Equal(UdpSendStatus.Sent, client.SendBatch(20, ref added, static (ref PacketBatchWriter b, ref int count) =>
        {
            if (b.TryAdd(new OrderedMsg { Seq = 10 })) count++;
            Assert.False(b.TryAdd(new OrderedMsg { Seq = 11 }));
            return count > 0;
        }));
        Assert.Equal(1, added);

        Assert.Equal(UdpSendStatus.Sent, client.Send(new OrderedMsg { Seq = 12 }));
        await srvApp.AllReceived.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);
        Assert.Equal([10, 12], srvApp.ObservedSeqs);
    }

    [Fact]
    public async Task InboundBatch_HandlesUnknownSubPacketAndRejectsMalformedOrNested()
    {
        var ct = TestContext.Current.CancellationToken;
        var drops = new ConcurrentBag<PacketDropInfo>();
        var disconnected = new TaskCompletionSource<UdpDisconnectReason>(TaskCreationOptions.RunContinuationsAsynchronously);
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
                Transport = new UdpNetworkHostOptions { MaxConnections = 4, RequireHandshakeCookie = false },
                DisconnectOnInvalidInbound = true,
                OnPacketDropped = info => drops.Add(info),
                OnPeerDisconnected = (_, reason) => disconnected.TrySetResult(reason),
            });
        server.Start();

        using var raw = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        raw.ReceiveTimeout = 2_000;
        raw.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        ulong sid = EncryptionUpgradeTests.PerformOneRttHandshake(raw, server.BoundEndPoint!);

        byte[] unknownAndValid = new byte[13 + 4 + (2 + 2) + (2 + 10)];
        unknownAndValid[0] = 0x06;
        BinaryPrimitives.WriteUInt64LittleEndian(unknownAndValid.AsSpan(1), sid);
        BinaryPrimitives.WriteUInt32LittleEndian(unknownAndValid.AsSpan(9), 1);
        int pos = 13;
        BinaryPrimitives.WriteUInt16LittleEndian(unknownAndValid.AsSpan(pos), PacketBatchWriter.BatchPacketId); pos += 2;
        BinaryPrimitives.WriteUInt16LittleEndian(unknownAndValid.AsSpan(pos), 2); pos += 2;
        BinaryPrimitives.WriteUInt16LittleEndian(unknownAndValid.AsSpan(pos), 2); pos += 2;
        BinaryPrimitives.WriteUInt16LittleEndian(unknownAndValid.AsSpan(pos), 0x00EE); pos += 2;
        BinaryPrimitives.WriteUInt16LittleEndian(unknownAndValid.AsSpan(pos), 10); pos += 2;
        BinaryPrimitives.WriteUInt16LittleEndian(unknownAndValid.AsSpan(pos), OrderedMsg.PacketId); pos += 2;
        BinaryPrimitives.WriteInt32LittleEndian(unknownAndValid.AsSpan(pos), 55); pos += 4;
        BinaryPrimitives.WriteInt32LittleEndian(unknownAndValid.AsSpan(pos), 9); pos += 4;
        raw.SendTo(unknownAndValid, server.BoundEndPoint!);

        await srvApp.AllReceived.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);
        Assert.Equal([55], srvApp.ObservedSeqs);
        Assert.Contains(drops, static d => d.Reason == PacketDropReason.UnknownPacketId && d.PacketId == 0x00EE);

        byte[] nested = new byte[13 + 4 + 4];
        nested[0] = 0x06;
        BinaryPrimitives.WriteUInt64LittleEndian(nested.AsSpan(1), sid);
        BinaryPrimitives.WriteUInt32LittleEndian(nested.AsSpan(9), 2);
        BinaryPrimitives.WriteUInt16LittleEndian(nested.AsSpan(13), PacketBatchWriter.BatchPacketId);
        BinaryPrimitives.WriteUInt16LittleEndian(nested.AsSpan(15), 1);
        BinaryPrimitives.WriteUInt16LittleEndian(nested.AsSpan(17), 2);
        BinaryPrimitives.WriteUInt16LittleEndian(nested.AsSpan(19), PacketBatchWriter.BatchPacketId);
        raw.SendTo(nested, server.BoundEndPoint!);

        UdpDisconnectReason reason = await disconnected.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);
        Assert.Equal(UdpDisconnectReason.ProtocolError, reason);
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
                CipherFactory = (_, role) => new DatagramAesGcmPacketCipher(key, salt, role),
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
                CipherFactory = (_, role) => new DatagramAesGcmPacketCipher(key, salt, role),
            });
        Assert.True((await client.ConnectAsync(ct)).IsSuccess);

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
            if (client.SendBatch(256, ref dummy, writerAction) != UdpSendStatus.Sent)
            {
                Assert.Fail("Warmup SendBatch failed.");
            }

            Assert.True(batchSignal.WaitOne(5_000));
        }

        long before = GC.GetAllocatedBytesForCurrentThread();
        const int Iterations = 5_000;
        for (int i = 0; i < Iterations; i++)
        {
            if (client.SendBatch(256, ref dummy, writerAction) != UdpSendStatus.Sent)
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
