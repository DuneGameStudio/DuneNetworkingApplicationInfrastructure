using System.Collections.Concurrent;
using System.Net;
using DuneNetworking;
using DuneNetworkingInfrastructure.Correlation;
using DuneNetworkingInfrastructure.Dispatch;
using DuneNetworkingInfrastructure.Packets;
using DuneNetworkingInfrastructure.Peers;

namespace DuneNetworkingInfrastructure.Tests.Runtime;

public sealed class DuneServerClientIntegrationTests
{
    private sealed class TestServerApp
    {
        public DuneServer<TestServerApp>? Server;
        public ShardedWorkerDispatcher<TestServerApp>? Dispatcher;
        public int NonWorkerThreadViolations;
        public int ConnectedCount;
        public int DisconnectedCount;
    }

    private sealed class TestClientApp
    {
        public readonly ConcurrentQueue<string> Broadcasts = new();
        public readonly TaskCompletionSource<string> FirstBroadcast = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public int ExecuteThreadId;
    }

    private struct LoginRequest : ICorrelatedPacket<LoginRequest, TestServerApp>
    {
        public static ushort PacketId => 0x0001;
        public int CorrelationId { get; set; }
        public string? Username;
        public string? Token;

        public int GetMaxByteCount() =>
            PacketWriter.GetMaxStringByteCount(Username) + PacketWriter.GetMaxStringByteCount(Token);

        public bool TryWrite(ref PacketWriter writer) =>
            writer.TryWriteString(Username) && writer.TryWriteString(Token);

        public static bool TryRead(ref PacketReader reader, out LoginRequest packet)
        {
            packet = default;
            return reader.TryReadString(out packet.Username) && reader.TryReadString(out packet.Token);
        }

        public void Execute(DunePeer<TestServerApp> peer)
        {
            if (!peer.App.Dispatcher!.IsCurrentThreadWorker)
            {
                Interlocked.Increment(ref peer.App.NonWorkerThreadViolations);
            }

            bool ok = Token != "invalid";
            if (ok)
            {
                peer.UserState = Username;
                peer.App.Server!.Sessions.JoinSession(peer, "lobby");
            }

            peer.Reply(in this, new LoginResponse
            {
                Accepted = ok,
                Message = ok ? $"Welcome {Username}" : "Rejected",
            });

            if (!ok)
            {
                peer.DisconnectAfterFlush(DisconnectReason.LocalDisconnect);
            }
        }
    }

    private struct LoginResponse : ICorrelatedPacketData<LoginResponse>
    {
        public static ushort PacketId => 0x0002;
        public int CorrelationId { get; set; }
        public bool Accepted;
        public string? Message;

        public int GetMaxByteCount() => 1 + PacketWriter.GetMaxStringByteCount(Message);

        public bool TryWrite(ref PacketWriter writer) =>
            writer.TryWriteBool(Accepted) && writer.TryWriteString(Message);

        public static bool TryRead(ref PacketReader reader, out LoginResponse packet)
        {
            packet = default;
            return reader.TryReadBool(out packet.Accepted) && reader.TryReadString(out packet.Message);
        }
    }

    private struct ChatBroadcast : IPacket<ChatBroadcast, TestClientApp>
    {
        public static ushort PacketId => 0x0003;
        public string? Text;

        public int GetMaxByteCount() => PacketWriter.GetMaxStringByteCount(Text);
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteString(Text);

        public static bool TryRead(ref PacketReader reader, out ChatBroadcast packet)
        {
            packet = default;
            return reader.TryReadString(out packet.Text);
        }

        public void Execute(DunePeer<TestClientApp> peer)
        {
            peer.App.ExecuteThreadId = Environment.CurrentManagedThreadId;
            peer.App.Broadcasts.Enqueue(Text ?? string.Empty);
            peer.App.FirstBroadcast.TrySetResult(Text ?? string.Empty);
        }
    }

    private struct EchoStringRequest : ICorrelatedPacket<EchoStringRequest, TestServerApp>
    {
        public static ushort PacketId => 0x0004;
        public int CorrelationId { get; set; }
        public string? Text;

        public int GetMaxByteCount() => PacketWriter.GetMaxStringByteCount(Text);
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteString(Text);

        public static bool TryRead(ref PacketReader reader, out EchoStringRequest packet)
        {
            packet = default;
            return reader.TryReadString(out packet.Text);
        }

        public void Execute(DunePeer<TestServerApp> peer)
        {
            peer.Reply(in this, new EchoStringResponse { Text = Text });
        }
    }

    private struct EchoStringResponse : ICorrelatedPacketData<EchoStringResponse>
    {
        public static ushort PacketId => 0x0005;
        public int CorrelationId { get; set; }
        public string? Text;

        public int GetMaxByteCount() => PacketWriter.GetMaxStringByteCount(Text);
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteString(Text);

        public static bool TryRead(ref PacketReader reader, out EchoStringResponse packet)
        {
            packet = default;
            return reader.TryReadString(out packet.Text);
        }
    }

    [Fact]
    public async Task EndToEnd_LoginSessionBroadcastLongStringAndFlushReject_RunsStrictlyOffIoThreads()
    {
        var serverApp = new TestServerApp();
        await using var serverDispatcher = new ShardedWorkerDispatcher<TestServerApp>(workerCount: 2);
        serverApp.Dispatcher = serverDispatcher;

        var serverRegistry = new PacketRegistry<TestServerApp>()
            .RegisterCorrelated<LoginRequest>()
            .RegisterCorrelated<EchoStringRequest>();

        await using var server = new DuneServer<TestServerApp>(
            serverApp,
            serverRegistry,
            serverDispatcher,
            new DuneServerOptions<TestServerApp>
            {
                BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
                Transport = new NetworkHostOptions
                {
                    MaxConnections = 16,
                    ReceiveBufferBytes = 65_536,
                    SendBufferBytes = 65_536,
                    MaxPayloadLength = 30_000,
                },
                OnPeerConnected = _ =>
                {
                    if (!serverDispatcher.IsCurrentThreadWorker)
                    {
                        Interlocked.Increment(ref serverApp.NonWorkerThreadViolations);
                    }

                    Interlocked.Increment(ref serverApp.ConnectedCount);
                },
                OnPeerDisconnected = (_, _) =>
                {
                    if (!serverDispatcher.IsCurrentThreadWorker)
                    {
                        Interlocked.Increment(ref serverApp.NonWorkerThreadViolations);
                    }

                    Interlocked.Increment(ref serverApp.DisconnectedCount);
                },
            });
        serverApp.Server = server;
        server.Start();

        // Client 1 uses ManualPumpDispatcher to prove execution occurs ONLY on caller's Pump() thread!
        var client1App = new TestClientApp();
        using var client1Pump = new ManualPumpDispatcher<TestClientApp>();
        var clientRegistry = new PacketRegistry<TestClientApp>()
            .RegisterResponse<LoginResponse>()
            .RegisterResponse<EchoStringResponse>()
            .Register<ChatBroadcast>();

        await using var client1 = new DuneClient<TestClientApp>(
            client1App,
            clientRegistry,
            client1Pump,
            new DuneClientOptions<TestClientApp>
            {
                RemoteEndPoint = server.BoundEndPoint!,
                Transport = new NetworkHostOptions
                {
                    MaxConnections = 1,
                    ReceiveBufferBytes = 65_536,
                    SendBufferBytes = 65_536,
                    MaxPayloadLength = 30_000,
                },
                Reconnect = new ReconnectPolicy { Enabled = false },
            });

        ConnectResult c1 = await client1.ConnectAsync(TestContext.Current.CancellationToken);
        Assert.True(c1.IsSuccess);

        // Send LoginRequest and pump on caller's thread until response arrives.
        ValueTask<CorrelationResult<LoginResponse>> loginTask = client1.SendRequestAsync<LoginRequest, LoginResponse>(
            new LoginRequest { Username = "Abdo", Token = "valid" },
            TimeSpan.FromSeconds(5),
            TestContext.Current.CancellationToken);

        while (!loginTask.IsCompleted)
        {
            client1Pump.Pump();
            await Task.Delay(2, TestContext.Current.CancellationToken);
        }

        CorrelationResult<LoginResponse> loginRes = await loginTask;
        Assert.True(loginRes.IsSuccess);
        Assert.True(loginRes.Response.Accepted);
        Assert.Equal("Welcome Abdo", loginRes.Response.Message);

        // Test clamped string reservation: 20,000-char ASCII string has GetMaxStringByteCount = 60,005 > MaxPayloadLength (30,000),
        // yet actual UTF-8 wire size is 20,008 bytes -> MUST succeed!
        string longAscii = new('Z', 20_000);
        ValueTask<CorrelationResult<EchoStringResponse>> echoTask = client1.SendRequestAsync<EchoStringRequest, EchoStringResponse>(
            new EchoStringRequest { Text = longAscii },
            TimeSpan.FromSeconds(5),
            TestContext.Current.CancellationToken);

        while (!echoTask.IsCompleted)
        {
            client1Pump.Pump();
            await Task.Delay(2, TestContext.Current.CancellationToken);
        }

        CorrelationResult<EchoStringResponse> echoRes = await echoTask;
        Assert.True(echoRes.IsSuccess);
        Assert.Equal(longAscii, echoRes.Response.Text);

        // Broadcast via lobby session and verify execution runs on the Pump() thread!
        Assert.True(server.Sessions.TryGetSession("lobby", out PeerSession<TestServerApp>? lobby));
        Assert.Equal(1, lobby!.MemberCount);
        lobby.Broadcast(new ChatBroadcast { Text = "hello-room" });

        int pumpThreadId = 0;
        while (!client1App.FirstBroadcast.Task.IsCompleted)
        {
            pumpThreadId = Environment.CurrentManagedThreadId;
            client1Pump.Pump();
            await Task.Delay(2, TestContext.Current.CancellationToken);
        }

        Assert.Equal("hello-room", await client1App.FirstBroadcast.Task);
        Assert.Equal(pumpThreadId, client1App.ExecuteThreadId);

        // Client 2 sends invalid token -> receives LoginResponse(Accepted=false) BEFORE observing disconnect!
        var client2App = new TestClientApp();
        await using var client2Disp = new ShardedWorkerDispatcher<TestClientApp>(workerCount: 1);
        var client2Disconnected = new TaskCompletionSource<DisconnectReason>(TaskCreationOptions.RunContinuationsAsynchronously);
        var client2Registry = new PacketRegistry<TestClientApp>().RegisterResponse<LoginResponse>();

        await using var client2 = new DuneClient<TestClientApp>(
            client2App,
            client2Registry,
            client2Disp,
            new DuneClientOptions<TestClientApp>
            {
                RemoteEndPoint = server.BoundEndPoint!,
                Reconnect = new ReconnectPolicy { Enabled = false },
                OnDisconnected = (_, reason) => client2Disconnected.TrySetResult(reason),
            });

        Assert.True((await client2.ConnectAsync(TestContext.Current.CancellationToken)).IsSuccess);
        CorrelationResult<LoginResponse> rejected = await client2.SendRequestAsync<LoginRequest, LoginResponse>(
            new LoginRequest { Username = "BadUser", Token = "invalid" },
            TimeSpan.FromSeconds(5),
            TestContext.Current.CancellationToken);

        Assert.True(rejected.IsSuccess);
        Assert.False(rejected.Response.Accepted);
        Assert.Equal("Rejected", rejected.Response.Message);

        DisconnectReason c2Reason = await client2Disconnected.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        Assert.Equal(DisconnectReason.RemoteClosed, c2Reason);

        await client1.DisconnectAsync();
        await server.StopAsync(TestContext.Current.CancellationToken);

        Assert.Equal(0, serverApp.NonWorkerThreadViolations);
        Assert.Equal(2, serverApp.ConnectedCount);
    }
}
