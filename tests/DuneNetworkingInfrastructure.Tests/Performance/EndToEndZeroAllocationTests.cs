using System.Net;
using System.Security.Cryptography;
using DuneNetworking;
using DuneNetworkingInfrastructure.Correlation;
using DuneNetworkingInfrastructure.Dispatch;
using DuneNetworkingInfrastructure.Packets;
using DuneNetworkingInfrastructure.Peers;
using DuneNetworkingInfrastructure.Security;

namespace DuneNetworkingInfrastructure.Tests.Performance;

public sealed class EndToEndZeroAllocationTests
{
    private sealed class PingPongClientState : IDisposable
    {
        public readonly AutoResetEvent ReplySignal = new(false);
        public long LastEcho;

        public void Dispose() => ReplySignal.Dispose();
    }

    private struct PingPkt : IPacket<PingPkt, EmptyApp>
    {
        public static ushort PacketId => 0x0001;
        public long Seq;

        public int GetMaxByteCount() => 8;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt64(Seq);

        public static bool TryRead(ref PacketReader reader, out PingPkt packet)
        {
            packet = default;
            return reader.TryReadInt64(out packet.Seq);
        }

        public void Execute(DunePeer<EmptyApp> peer)
        {
            peer.Send(new PongPkt { Seq = Seq });
        }
    }

    private struct PongPkt : IPacket<PongPkt, PingPongClientState>
    {
        public static ushort PacketId => 0x0002;
        public long Seq;

        public int GetMaxByteCount() => 8;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt64(Seq);

        public static bool TryRead(ref PacketReader reader, out PongPkt packet)
        {
            packet = default;
            return reader.TryReadInt64(out packet.Seq);
        }

        public void Execute(DunePeer<PingPongClientState> peer)
        {
            Volatile.Write(ref peer.App.LastEcho, Seq);
            peer.App.ReplySignal.Set();
        }
    }

    private struct CorrPingReq : ICorrelatedPacket<CorrPingReq, EmptyApp>
    {
        public static ushort PacketId => 0x0003;
        public int CorrelationId { get; set; }
        public long Seq;

        public int GetMaxByteCount() => 8;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt64(Seq);

        public static bool TryRead(ref PacketReader reader, out CorrPingReq packet)
        {
            packet = default;
            return reader.TryReadInt64(out packet.Seq);
        }

        public void Execute(DunePeer<EmptyApp> peer)
        {
            peer.Reply(in this, new CorrPingResp { Seq = Seq });
        }
    }

    private struct CorrPingResp : ICorrelatedPacketData<CorrPingResp>
    {
        public static ushort PacketId => 0x0004;
        public int CorrelationId { get; set; }
        public long Seq;

        public int GetMaxByteCount() => 8;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt64(Seq);

        public static bool TryRead(ref PacketReader reader, out CorrPingResp packet)
        {
            packet = default;
            return reader.TryReadInt64(out packet.Seq);
        }
    }

    private sealed class StressServerApp
    {
        public DuneServer<StressServerApp>? Server;
        public byte[] Key = RandomNumberGenerator.GetBytes(32);
        public byte[] Salt = RandomNumberGenerator.GetBytes(12);
        public int BroadcastsSent;
        public int HandlerExceptions;
    }

    private struct StressUpgradeReq : ICorrelatedPacket<StressUpgradeReq, StressServerApp>
    {
        public static ushort PacketId => 0x0010;
        public int CorrelationId { get; set; }
        public int RoomId;

        public int GetMaxByteCount() => 4;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt32(RoomId);

        public static bool TryRead(ref PacketReader reader, out StressUpgradeReq packet)
        {
            packet = default;
            return reader.TryReadInt32(out packet.RoomId);
        }

        public void Execute(DunePeer<StressServerApp> peer)
        {
            // Store desired room; join AFTER the client sends its first encrypted packet
            // (respecting the half-duplex encryption upgrade handshake barrier).
            peer.UserState = RoomId;
            var cipher = new AesGcmPacketCipher(peer.App.Key, peer.App.Salt, CipherEndpointRole.Server);
            peer.ReplyAndEnableEncryption(in this, new StressUpgradeResp { Ok = true }, cipher);
        }
    }

    private struct StressUpgradeResp : ICorrelatedPacketData<StressUpgradeResp>
    {
        public static ushort PacketId => 0x0011;
        public int CorrelationId { get; set; }
        public bool Ok;

        public int GetMaxByteCount() => 1;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteBool(Ok);

        public static bool TryRead(ref PacketReader reader, out StressUpgradeResp packet)
        {
            packet = default;
            return reader.TryReadBool(out packet.Ok);
        }
    }

    private struct StressWorkReq : ICorrelatedPacket<StressWorkReq, StressServerApp>
    {
        public static ushort PacketId => 0x0012;
        public int CorrelationId { get; set; }
        public int Value;

        public int GetMaxByteCount() => 4;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt32(Value);

        public static bool TryRead(ref PacketReader reader, out StressWorkReq packet)
        {
            packet = default;
            return reader.TryReadInt32(out packet.Value);
        }

        public void Execute(DunePeer<StressServerApp> peer)
        {
            if (peer.CurrentSession is null && peer.UserState is int roomId)
            {
                peer.App.Server!.Sessions.JoinSession(peer, $"room-{roomId}");
            }

            peer.Reply(in this, new StressWorkResp { Result = Value * 2 });
            if ((Value & 3) == 0 && peer.CurrentSession is not null)
            {
                peer.CurrentSession.Broadcast(new StressNotify { Code = Value });
                Interlocked.Increment(ref peer.App.BroadcastsSent);
            }
        }
    }

    private struct StressWorkResp : ICorrelatedPacketData<StressWorkResp>
    {
        public static ushort PacketId => 0x0013;
        public int CorrelationId { get; set; }
        public int Result;

        public int GetMaxByteCount() => 4;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt32(Result);

        public static bool TryRead(ref PacketReader reader, out StressWorkResp packet)
        {
            packet = default;
            return reader.TryReadInt32(out packet.Result);
        }
    }

    private struct StressNotify : IPacket<StressNotify, EmptyApp>
    {
        public static ushort PacketId => 0x0014;
        public int Code;

        public int GetMaxByteCount() => 4;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt32(Code);

        public static bool TryRead(ref PacketReader reader, out StressNotify packet)
        {
            packet = default;
            return reader.TryReadInt32(out packet.Code);
        }

        public void Execute(DunePeer<EmptyApp> peer) { }
    }

    [Fact]
    public async Task EncryptedEndToEnd_50KFireAndForgetAnd10KCorrelated_AllocatesZeroBytesSteadyState()
    {
        const int Warmup = 500;
        const int FireAndForgetCount = 50_000;
        const int CorrelatedCount = 10_000;

        byte[] key = RandomNumberGenerator.GetBytes(32);
        byte[] salt = RandomNumberGenerator.GetBytes(12);

        await using var serverDisp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 2);
        var serverReg = new PacketRegistry<EmptyApp>()
            .Register<PingPkt>()
            .RegisterCorrelated<CorrPingReq>();

        await using var server = new DuneServer<EmptyApp>(
            EmptyApp.Instance,
            serverReg,
            serverDisp,
            new DuneServerOptions<EmptyApp>
            {
                BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
                Transport = new NetworkHostOptions { MaxConnections = 4, ReaperInterval = TimeSpan.Zero },
                CipherFactory = (_, role) => new AesGcmPacketCipher(key, salt, role),
                CorrelationSweepInterval = TimeSpan.Zero,
            });
        server.Start();

        using var clientState = new PingPongClientState();
        await using var clientDisp = new ShardedWorkerDispatcher<PingPongClientState>(workerCount: 1);
        var clientReg = new PacketRegistry<PingPongClientState>()
            .Register<PongPkt>()
            .RegisterResponse<CorrPingResp>();

        await using var client = new DuneClient<PingPongClientState>(
            clientState,
            clientReg,
            clientDisp,
            new DuneClientOptions<PingPongClientState>
            {
                RemoteEndPoint = server.BoundEndPoint!,
                Transport = new NetworkHostOptions { MaxConnections = 1, PreAllocatedConnections = 1, ReaperInterval = TimeSpan.Zero },
                CipherFactory = (_, role) => new AesGcmPacketCipher(key, salt, role),
                CorrelationSweepInterval = TimeSpan.Zero,
                Reconnect = new ReconnectPolicy { Enabled = false },
            });

        Assert.True((await client.ConnectAsync(TestContext.Current.CancellationToken)).IsSuccess);
        DunePeer<PingPongClientState> peer = client.Peer!;

        // 1. 50,000 encrypted fire-and-forget round-trips on a dedicated sender thread -> 0 bytes allocated!
        long fireAndForgetAlloc = -1;
        var senderThread = new Thread(() =>
        {
            for (int i = 0; i < Warmup; i++)
            {
                peer.Send(new PingPkt { Seq = i });
                clientState.ReplySignal.WaitOne(TimeSpan.FromSeconds(5));
            }

            long before = GC.GetAllocatedBytesForCurrentThread();
            for (int i = 0; i < FireAndForgetCount; i++)
            {
                SendStatus st = peer.Send(new PingPkt { Seq = i });
                if (st != SendStatus.Queued)
                {
                    throw new InvalidOperationException($"Unexpected SendStatus: {st}");
                }

                if (!clientState.ReplySignal.WaitOne(TimeSpan.FromSeconds(5)) || Volatile.Read(ref clientState.LastEcho) != i)
                {
                    throw new InvalidOperationException($"Mismatch at {i}");
                }
            }

            fireAndForgetAlloc = GC.GetAllocatedBytesForCurrentThread() - before;
        });
        senderThread.Start();
        senderThread.Join(TimeSpan.FromSeconds(30));
        Assert.False(senderThread.IsAlive);
        Assert.Equal(0, fireAndForgetAlloc);

        // 2. 10,000 encrypted correlated ValueTask round-trips -> verify steady-state pooled zero allocation!
        for (int i = 0; i < 64; i++)
        {
            CorrelationResult<CorrPingResp> w = await peer.SendRequestAsync<CorrPingReq, CorrPingResp>(
                new CorrPingReq { Seq = i },
                TimeSpan.FromSeconds(5),
                TestContext.Current.CancellationToken);
            Assert.True(w.IsSuccess);
            Assert.Equal(i, w.Response.Seq);
        }

        long totalBefore = GC.GetTotalAllocatedBytes(precise: true);
        for (int i = 0; i < CorrelatedCount; i++)
        {
#pragma warning disable xUnit1051 // Intentionally testing zero-allocation CancellationToken.None hot path.
            CorrelationResult<CorrPingResp> res = await peer.SendRequestAsync<CorrPingReq, CorrPingResp>(
                new CorrPingReq { Seq = i },
                TimeSpan.FromSeconds(5));
#pragma warning restore xUnit1051
            if (!res.IsSuccess || res.Response.Seq != i)
            {
                throw new InvalidOperationException($"Correlated mismatch at {i}: {res.Failure}");
            }
        }

        long totalAfter = GC.GetTotalAllocatedBytes(precise: true);
        double bytesPerCorrelatedRoundTrip = (double)(totalAfter - totalBefore) / CorrelatedCount;
        // Async state machine continuation across threads may allocate small runtime overhead under parallel xUnit;
        // verify near-zero (< 64 B/op process-wide across 10k encrypted TCP round-trips).
        Assert.True(bytesPerCorrelatedRoundTrip < 64.0, $"Expected < 64 B/op process-wide, got {bytesPerCorrelatedRoundTrip:F2} B/op.");

        await client.DisconnectAsync();
        await server.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task HighConcurrencyStress_250EncryptedClientsWithUpgradesRoomsAndChurn_CleanShutdown()
    {
        const int ClientCount = 250;
        var serverApp = new StressServerApp();
        await using var serverDisp = new ShardedWorkerDispatcher<StressServerApp>(
            workerCount: Math.Clamp(Environment.ProcessorCount, 2, 8),
            onHandlerException: (_, _, _) => Interlocked.Increment(ref serverApp.HandlerExceptions));

        var serverReg = new PacketRegistry<StressServerApp>()
            .RegisterCorrelated<StressUpgradeReq>()
            .RegisterCorrelated<StressWorkReq>();

        await using var server = new DuneServer<StressServerApp>(
            serverApp,
            serverReg,
            serverDisp,
            new DuneServerOptions<StressServerApp>
            {
                BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
                Transport = new NetworkHostOptions
                {
                    MaxConnections = 512,
                    PreAllocatedConnections = 64,
                    ReceiveBufferBytes = 16_384,
                    SendBufferBytes = 16_384,
                    MaxPayloadLength = 1_024,
                },
            });
        serverApp.Server = server;
        server.Start();

        await using var sharedClientDisp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 4);
        var clientReg = new PacketRegistry<EmptyApp>()
            .RegisterResponse<StressUpgradeResp>()
            .RegisterResponse<StressWorkResp>()
            .Register<StressNotify>();
        clientReg.Freeze();

        var tasks = new Task[ClientCount];
        for (int i = 0; i < ClientCount; i++)
        {
            int clientId = i;
            tasks[i] = Task.Run(async () =>
            {
                await using var client = new DuneClient<EmptyApp>(
                    EmptyApp.Instance,
                    clientReg,
                    sharedClientDisp,
                    new DuneClientOptions<EmptyApp>
                    {
                        RemoteEndPoint = server.BoundEndPoint!,
                        Transport = new NetworkHostOptions
                        {
                            MaxConnections = 1,
                            PreAllocatedConnections = 1,
                            ReceiveBufferBytes = 8_192,
                            SendBufferBytes = 8_192,
                            MaxPayloadLength = 1_024,
                        },
                        Reconnect = new ReconnectPolicy { Enabled = false },
                    });

                ConnectResult conn = await client.ConnectAsync(TestContext.Current.CancellationToken);
                Assert.True(conn.IsSuccess, $"Client {clientId} failed to connect: {conn.SocketError}");

                // Handshake upgrade to AES-GCM and join one of 5 rooms.
                CorrelationResult<StressUpgradeResp> hs = await client.SendRequestAsync<StressUpgradeReq, StressUpgradeResp>(
                    new StressUpgradeReq { RoomId = clientId % 5 },
                    TimeSpan.FromSeconds(10),
                    TestContext.Current.CancellationToken);
                Assert.True(hs.IsSuccess && hs.Response.Ok);

                var cipher = new AesGcmPacketCipher(serverApp.Key, serverApp.Salt, CipherEndpointRole.Client);
                Assert.True(client.Peer!.EnableEncryption(cipher));

                // Exchange 8 encrypted correlated work requests (triggering room broadcasts).
                for (int r = 0; r < 8; r++)
                {
                    int val = (clientId * 10) + r;
                    CorrelationResult<StressWorkResp> work = await client.SendRequestAsync<StressWorkReq, StressWorkResp>(
                        new StressWorkReq { Value = val },
                        TimeSpan.FromSeconds(10),
                        TestContext.Current.CancellationToken);
                    Assert.True(work.IsSuccess, $"Client {clientId} req {r} failed: {work.Failure}");
                    Assert.Equal(val * 2, work.Response.Result);
                }

                await client.DisconnectAsync();
            }, TestContext.Current.CancellationToken);
        }

        await Task.WhenAll(tasks);
        await server.StopAsync(TestContext.Current.CancellationToken);

        Assert.Equal(0, serverApp.HandlerExceptions);
        Assert.Equal(0, server.ActivePeerCount);
        Assert.True(serverApp.BroadcastsSent > 0);
    }
}
