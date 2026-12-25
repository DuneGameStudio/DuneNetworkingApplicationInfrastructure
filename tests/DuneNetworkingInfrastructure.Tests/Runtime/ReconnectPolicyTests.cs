using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using DuneNetworking;
using DuneNetworkingInfrastructure.Correlation;
using DuneNetworkingInfrastructure.Dispatch;
using DuneNetworkingInfrastructure.Packets;
using DuneNetworkingInfrastructure.Peers;

namespace DuneNetworkingInfrastructure.Tests.Runtime;

public sealed class ReconnectPolicyTests
{
    private struct HoldRequest : ICorrelatedPacketData<HoldRequest>
    {
        public static ushort PacketId => 0x0020;
        public int CorrelationId { get; set; }

        public int GetMaxByteCount() => 0;
        public bool TryWrite(ref PacketWriter writer) => true;

        public static bool TryRead(ref PacketReader reader, out HoldRequest packet)
        {
            packet = default;
            return true;
        }
    }

    private struct PingReq : ICorrelatedPacket<PingReq, EmptyApp>
    {
        public static ushort PacketId => 0x0021;
        public int CorrelationId { get; set; }
        public int Value;

        public int GetMaxByteCount() => 4;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt32(Value);

        public static bool TryRead(ref PacketReader reader, out PingReq packet)
        {
            packet = default;
            return reader.TryReadInt32(out packet.Value);
        }

        public void Execute(DunePeer<EmptyApp> peer)
        {
            peer.Reply(in this, new PingResp { Value = Value + 1 });
        }
    }

    private struct PingResp : ICorrelatedPacketData<PingResp>
    {
        public static ushort PacketId => 0x0022;
        public int CorrelationId { get; set; }
        public int Value;

        public int GetMaxByteCount() => 4;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt32(Value);

        public static bool TryRead(ref PacketReader reader, out PingResp packet)
        {
            packet = default;
            return reader.TryReadInt32(out packet.Value);
        }
    }

    [Fact]
    public void ComputeDelay_HardensMultiplierJitterAndOverflow()
    {
        var policy = new ReconnectPolicy
        {
            InitialDelay = TimeSpan.FromMilliseconds(100),
            MaxDelay = TimeSpan.FromSeconds(1),
            BackoffMultiplier = 2.0,
            Jitter = 0.0,
        };

        Assert.Equal(TimeSpan.FromMilliseconds(100), policy.ComputeDelay(0));
        Assert.Equal(TimeSpan.FromMilliseconds(200), policy.ComputeDelay(1));
        Assert.Equal(TimeSpan.FromMilliseconds(400), policy.ComputeDelay(2));
        Assert.Equal(TimeSpan.FromSeconds(1), policy.ComputeDelay(10));
        Assert.Equal(TimeSpan.FromSeconds(1), policy.ComputeDelay(10_000)); // Overflow guard!

        // Multiplier < 1.0, NaN, and Infinity normalize safely to 1.0.
        var badMult = new ReconnectPolicy { InitialDelay = TimeSpan.FromMilliseconds(50), MaxDelay = TimeSpan.FromSeconds(5), BackoffMultiplier = 0.2 };
        Assert.Equal(TimeSpan.FromMilliseconds(50), badMult.ComputeDelay(5));

        var nanMult = new ReconnectPolicy { InitialDelay = TimeSpan.FromMilliseconds(50), MaxDelay = TimeSpan.FromSeconds(5), BackoffMultiplier = double.NaN };
        Assert.Equal(TimeSpan.FromMilliseconds(50), nanMult.ComputeDelay(5));

        var infMult = new ReconnectPolicy { InitialDelay = TimeSpan.FromMilliseconds(50), MaxDelay = TimeSpan.FromSeconds(5), BackoffMultiplier = double.PositiveInfinity };
        Assert.Equal(TimeSpan.FromMilliseconds(50), infMult.ComputeDelay(5));

        // Symmetric jitter draws in [1 - j, 1 + j] and caps at MaxDelay.
        var jittered = new ReconnectPolicy
        {
            InitialDelay = TimeSpan.FromMilliseconds(200),
            MaxDelay = TimeSpan.FromMilliseconds(250),
            BackoffMultiplier = 1.0,
            Jitter = 0.5,
        };
        Assert.Equal(TimeSpan.FromMilliseconds(100), jittered.ComputeDelay(0, unitRandomSample: 0.0));
        Assert.Equal(TimeSpan.FromMilliseconds(200), jittered.ComputeDelay(0, unitRandomSample: 0.5));
        Assert.Equal(TimeSpan.FromMilliseconds(250), jittered.ComputeDelay(0, unitRandomSample: 1.0)); // Capped at MaxDelay!
    }

    [Fact]
    public async Task ServerRestart_FailsPendingRequestWithConnectionLost_AndAutoReconnectsCleanly()
    {
        // Reserve a free loopback port so server 2 can rebind on the exact same port.
        await using var disp1 = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        var reg1 = new PacketRegistry<EmptyApp>().RegisterCorrelated<PingReq>();
        var server1 = new DuneServer<EmptyApp>(
            EmptyApp.Instance,
            reg1,
            disp1,
            new DuneServerOptions<EmptyApp>
            {
                BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
                Transport = new NetworkHostOptions { MaxConnections = 4 },
            });
        server1.Start();
        IPEndPoint endpoint = server1.BoundEndPoint!;

        var states = new ConcurrentQueue<ClientConnectionState>();
        var reconnectedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int connectCount = 0;

        await using var clientDisp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        var clientReg = new PacketRegistry<EmptyApp>().RegisterResponse<PingResp>();

        await using var client = new DuneClient<EmptyApp>(
            EmptyApp.Instance,
            clientReg,
            clientDisp,
            new DuneClientOptions<EmptyApp>
            {
                RemoteEndPoint = endpoint,
                ConnectTimeout = TimeSpan.FromSeconds(2),
                Reconnect = new ReconnectPolicy
                {
                    Enabled = true,
                    MaxAttempts = 20,
                    InitialDelay = TimeSpan.FromMilliseconds(40),
                    MaxDelay = TimeSpan.FromMilliseconds(100),
                    BackoffMultiplier = 1.5,
                    Jitter = 0.1,
                },
                OnStateChanged = s => states.Enqueue(s),
                OnConnected = _ =>
                {
                    if (Interlocked.Increment(ref connectCount) == 2)
                    {
                        reconnectedTcs.TrySetResult();
                    }
                },
            });

        Assert.True((await client.ConnectAsync(TestContext.Current.CancellationToken)).IsSuccess);

        // Send a request that will never be answered (HoldRequest isn't registered on server1),
        // then drop server1 -> pending request MUST fail immediately with ConnectionLost!
        ValueTask<CorrelationResult<PingResp>> pendingReq = client.SendRequestAsync<HoldRequest, PingResp>(
            new HoldRequest(),
            TimeSpan.FromSeconds(10),
            TestContext.Current.CancellationToken);

        await server1.DisposeAsync();

        CorrelationResult<PingResp> lostRes = await pendingReq;
        Assert.False(lostRes.IsSuccess);
        Assert.Equal(CorrelationFailure.ConnectionLost, lostRes.Failure);

        // Bring up server2 on the same endpoint -> client must transition Reconnecting -> Connected!
        await using var disp2 = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        var reg2 = new PacketRegistry<EmptyApp>().RegisterCorrelated<PingReq>();
        await using var server2 = new DuneServer<EmptyApp>(
            EmptyApp.Instance,
            reg2,
            disp2,
            new DuneServerOptions<EmptyApp>
            {
                BindEndPoint = endpoint,
                Transport = new NetworkHostOptions { MaxConnections = 4 },
            });
        server2.Start();

        await reconnectedTcs.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        Assert.Equal(ClientConnectionState.Connected, client.State);
        Assert.Contains(ClientConnectionState.Reconnecting, states);

        // New request over the reconnected peer succeeds!
        CorrelationResult<PingResp> ok = await client.SendRequestAsync<PingReq, PingResp>(
            new PingReq { Value = 99 },
            TimeSpan.FromSeconds(5),
            TestContext.Current.CancellationToken);
        Assert.True(ok.IsSuccess);
        Assert.Equal(100, ok.Response.Value);

        // Deliberate DisconnectAsync suppresses reconnect and stays Disconnected.
        await client.DisconnectAsync();
        await Task.Delay(150, TestContext.Current.CancellationToken);
        Assert.Equal(ClientConnectionState.Disconnected, client.State);
    }

    [Fact]
    public async Task InitialFailureAndExhaustedRetries_TransitionToExactTerminalStates()
    {
        int unusedPort;
        using (var probe = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp))
        {
            probe.Bind(new IPEndPoint(IPAddress.Loopback, 0));
            unusedPort = ((IPEndPoint)probe.LocalEndPoint!).Port;
        }

        await using var disp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        var reg = new PacketRegistry<EmptyApp>();

        await using var client = new DuneClient<EmptyApp>(
            EmptyApp.Instance,
            reg,
            disp,
            new DuneClientOptions<EmptyApp>
            {
                RemoteEndPoint = new IPEndPoint(IPAddress.Loopback, unusedPort),
                Reconnect = new ReconnectPolicy { Enabled = false },
            });

        ConnectResult res = await client.ConnectAsync(TestContext.Current.CancellationToken);
        Assert.False(res.IsSuccess);
        Assert.Equal(ClientConnectionState.FailedInitial, client.State);

        // Now test FailedRetriesExhausted when server shuts down permanently after initial connect.
        await using var sDisp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        var server = new DuneServer<EmptyApp>(
            EmptyApp.Instance,
            new PacketRegistry<EmptyApp>(),
            sDisp,
            new DuneServerOptions<EmptyApp>
            {
                BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
                Transport = new NetworkHostOptions { MaxConnections = 2 },
            });
        server.Start();

        var exhaustedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var c2 = new DuneClient<EmptyApp>(
            EmptyApp.Instance,
            new PacketRegistry<EmptyApp>(),
            disp,
            new DuneClientOptions<EmptyApp>
            {
                RemoteEndPoint = server.BoundEndPoint!,
                Reconnect = new ReconnectPolicy
                {
                    Enabled = true,
                    MaxAttempts = 2,
                    InitialDelay = TimeSpan.FromMilliseconds(20),
                    MaxDelay = TimeSpan.FromMilliseconds(40),
                },
                OnStateChanged = s =>
                {
                    if (s == ClientConnectionState.FailedRetriesExhausted)
                    {
                        exhaustedTcs.TrySetResult();
                    }
                },
            });

        Assert.True((await c2.ConnectAsync(TestContext.Current.CancellationToken)).IsSuccess);
        await server.DisposeAsync();

        await exhaustedTcs.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        Assert.Equal(ClientConnectionState.FailedRetriesExhausted, c2.State);
    }

    [Fact]
    public async Task DisconnectAsync_And_DisposeAsync_Racing_ActiveReconnectLoop_NeverThrowsObjectDisposed()
    {
        await using var clientDisp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);

        for (int iter = 0; iter < 15; iter++)
        {
            await using var sDisp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
            var server = new DuneServer<EmptyApp>(
                EmptyApp.Instance,
                new PacketRegistry<EmptyApp>(),
                sDisp,
                new DuneServerOptions<EmptyApp>
                {
                    BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
                    Transport = new NetworkHostOptions { MaxConnections = 2 },
                });
            server.Start();

            var client = new DuneClient<EmptyApp>(
                EmptyApp.Instance,
                new PacketRegistry<EmptyApp>(),
                clientDisp,
                new DuneClientOptions<EmptyApp>
                {
                    RemoteEndPoint = server.BoundEndPoint!,
                    ConnectTimeout = TimeSpan.FromMilliseconds(200),
                    Reconnect = new ReconnectPolicy
                    {
                        Enabled = true,
                        MaxAttempts = 10,
                        InitialDelay = TimeSpan.FromMilliseconds(5),
                        MaxDelay = TimeSpan.FromMilliseconds(20),
                    },
                });

            Assert.True((await client.ConnectAsync(TestContext.Current.CancellationToken)).IsSuccess);
            await server.DisposeAsync();

            await Task.Delay(iter % 10, TestContext.Current.CancellationToken);
            if ((iter & 1) == 0)
            {
                await client.DisconnectAsync();
                await client.DisposeAsync();
            }
            else
            {
                await client.DisposeAsync();
            }

            Assert.Equal(ClientConnectionState.Disposed, client.State);
        }
    }
}
