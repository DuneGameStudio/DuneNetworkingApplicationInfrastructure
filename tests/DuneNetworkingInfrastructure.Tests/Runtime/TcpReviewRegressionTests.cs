using System.Collections.Concurrent;
using System.Net;
using System.Security.Cryptography;
using DuneNetworking;
using DuneNetworkingInfrastructure.Correlation;
using DuneNetworkingInfrastructure.Dispatch;
using DuneNetworkingInfrastructure.Packets;
using DuneNetworkingInfrastructure.Peers;
using DuneNetworkingInfrastructure.Security;

namespace DuneNetworkingInfrastructure.Tests.Runtime;

public sealed class TcpReviewRegressionTests
{
    private struct ThrowOnWriteResponse : ICorrelatedPacketData<ThrowOnWriteResponse>
    {
        public static ushort PacketId => 0x0501;
        public int CorrelationId { get; set; }
        public int GetMaxByteCount() => 4;
        public bool TryWrite(ref PacketWriter writer) => throw new InvalidOperationException("write-boom");
        public static bool TryRead(ref PacketReader reader, out ThrowOnWriteResponse packet)
        {
            packet = default;
            return true;
        }
    }

    private struct OkUpgradeReq : ICorrelatedPacketData<OkUpgradeReq>
    {
        public static ushort PacketId => 0x0502;
        public int CorrelationId { get; set; }
        public int GetMaxByteCount() => 0;
        public bool TryWrite(ref PacketWriter writer) => true;
        public static bool TryRead(ref PacketReader reader, out OkUpgradeReq packet)
        {
            packet = default;
            return true;
        }
    }

    private struct OkUpgradeResp : ICorrelatedPacketData<OkUpgradeResp>
    {
        public static ushort PacketId => 0x0503;
        public int CorrelationId { get; set; }
        public int GetMaxByteCount() => 4;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt32(1);
        public static bool TryRead(ref PacketReader reader, out OkUpgradeResp packet)
        {
            packet = default;
            return reader.TryReadInt32(out _);
        }
    }

    private struct BadDeserializePacket : IPacketData<BadDeserializePacket>
    {
        public static ushort PacketId => 0x0504;
        public int GetMaxByteCount() => 4;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt32(42);
        public static bool TryRead(ref PacketReader reader, out BadDeserializePacket packet)
        {
            packet = default;
            return false; // Always fails deserialization!
        }
    }

    private struct FollowupPacket : IPacketData<FollowupPacket>
    {
        public static ushort PacketId => 0x0505;
        public int Value;
        public int GetMaxByteCount() => 4;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt32(Value);
        public static bool TryRead(ref PacketReader reader, out FollowupPacket packet)
        {
            packet = default;
            return reader.TryReadInt32(out packet.Value);
        }
    }

    [Fact]
    public async Task ReplyAndEnableEncryption_RollsBackCleanlyOnThrow_AndAllowsSubsequentUpgrade()
    {
        var ct = TestContext.Current.CancellationToken;
        byte[] key = RandomNumberGenerator.GetBytes(32);
        byte[] salt = RandomNumberGenerator.GetBytes(12);
        var upgradedTcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var serverDisp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        var serverReg = new PacketRegistry<EmptyApp>()
            .RegisterCorrelated<OkUpgradeReq>((ref OkUpgradeReq req, DunePeer<EmptyApp> peer) =>
            {
                OkUpgradeReq reqCopy = req;
                using var failedCipher = new AesGcmPacketCipher(key, salt, CipherEndpointRole.Server);
                Assert.Throws<InvalidOperationException>(() =>
                    peer.ReplyAndEnableEncryption(in reqCopy, new ThrowOnWriteResponse(), failedCipher));

                // Peer must have rolled back cleanly out of CipherActivating (not stuck!).
                Assert.False(peer.IsEncrypted);

                var goodCipher = new AesGcmPacketCipher(key, salt, CipherEndpointRole.Server);
                SendStatus st = peer.ReplyAndEnableEncryption(in reqCopy, new OkUpgradeResp(), goodCipher);
                upgradedTcs.TrySetResult(st == SendStatus.Queued && peer.IsEncrypted);
            });

        await using var server = new DuneServer<EmptyApp>(EmptyApp.Instance, serverReg, serverDisp, new DuneServerOptions<EmptyApp>
        {
            BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
        });
        server.Start();

        await using var clientDisp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        var clientReg = new PacketRegistry<EmptyApp>().RegisterResponse<OkUpgradeResp>();
        await using var client = new DuneClient<EmptyApp>(EmptyApp.Instance, clientReg, clientDisp, new DuneClientOptions<EmptyApp>
        {
            RemoteEndPoint = server.BoundEndPoint!,
            Reconnect = new ReconnectPolicy { Enabled = false },
        });

        Assert.True((await client.ConnectAsync(ct)).IsSuccess);
        CorrelationResult<OkUpgradeResp> res = await client.SendRequestAsync<OkUpgradeReq, OkUpgradeResp>(
            new OkUpgradeReq(),
            TimeSpan.FromSeconds(5),
            ct);

        Assert.True(res.IsSuccess);
        Assert.True(await upgradedTcs.Task.WaitAsync(TimeSpan.FromSeconds(3), ct));
    }

    [Fact]
    public async Task SessionManager_JoinSession_OnDisconnectedPeer_NeverLeaksDeadPeer()
    {
        var ct = TestContext.Current.CancellationToken;
        var peerTcs = new TaskCompletionSource<DunePeer<EmptyApp>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var disconnectedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var serverDisp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        await using var server = new DuneServer<EmptyApp>(EmptyApp.Instance, new PacketRegistry<EmptyApp>(), serverDisp, new DuneServerOptions<EmptyApp>
        {
            BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
            OnPeerConnected = p => peerTcs.TrySetResult(p),
            OnPeerDisconnected = (_, _) => disconnectedTcs.TrySetResult(),
        });
        server.Start();

        await using var clientDisp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        await using var client = new DuneClient<EmptyApp>(EmptyApp.Instance, new PacketRegistry<EmptyApp>(), clientDisp, new DuneClientOptions<EmptyApp>
        {
            RemoteEndPoint = server.BoundEndPoint!,
            Reconnect = new ReconnectPolicy { Enabled = false },
        });

        Assert.True((await client.ConnectAsync(ct)).IsSuccess);
        DunePeer<EmptyApp> peer = await peerTcs.Task.WaitAsync(TimeSpan.FromSeconds(3), ct);

        await client.DisconnectAsync();
        await disconnectedTcs.Task.WaitAsync(TimeSpan.FromSeconds(3), ct);

        Assert.False(peer.IsConnected);
        PeerSession<EmptyApp> room = server.Sessions.JoinSession(peer, "lobby");
        Assert.Equal(0, room.MemberCount);
        Assert.Null(peer.CurrentSession);
    }

    [Fact]
    public async Task DuneClient_ZeroInitialDelayReconnect_PublishesReconnectingBeforeConnected()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var disp1 = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        var server1 = new DuneServer<EmptyApp>(EmptyApp.Instance, new PacketRegistry<EmptyApp>(), disp1, new DuneServerOptions<EmptyApp>
        {
            BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
        });
        server1.Start();
        IPEndPoint ep = server1.BoundEndPoint!;

        var states = new ConcurrentQueue<ClientConnectionState>();
        int connects = 0;
        var reconnectedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var clientDisp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        await using var client = new DuneClient<EmptyApp>(EmptyApp.Instance, new PacketRegistry<EmptyApp>(), clientDisp, new DuneClientOptions<EmptyApp>
        {
            RemoteEndPoint = ep,
            Reconnect = new ReconnectPolicy
            {
                Enabled = true,
                // InitialDelay=Zero always yields 0ms backoff, so avoid exhausting retries while server2 binds ep.
                MaxAttempts = 0,
                InitialDelay = TimeSpan.Zero,
                MaxDelay = TimeSpan.FromMilliseconds(20),
            },
            OnStateChanged = s => states.Enqueue(s),
            OnConnected = _ =>
            {
                if (Interlocked.Increment(ref connects) == 2)
                {
                    reconnectedTcs.TrySetResult();
                }
            },
        });

        Assert.True((await client.ConnectAsync(ct)).IsSuccess);

        // Tear down server1 and immediately bring up server2 on the same endpoint.
        await server1.DisposeAsync();
        await using var disp2 = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        await using var server2 = new DuneServer<EmptyApp>(EmptyApp.Instance, new PacketRegistry<EmptyApp>(), disp2, new DuneServerOptions<EmptyApp>
        {
            BindEndPoint = ep,
        });
        server2.Start();

        await reconnectedTcs.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);

        ClientConnectionState[] history = [.. states];
        int firstConnected = Array.IndexOf(history, ClientConnectionState.Connected);
        int reconnectingIdx = Array.IndexOf(history, ClientConnectionState.Reconnecting);
        int secondConnected = Array.LastIndexOf(history, ClientConnectionState.Connected);

        Assert.True(firstConnected >= 0 && reconnectingIdx > firstConnected && secondConnected > reconnectingIdx,
            $"Unexpected state ordering: [{string.Join(", ", history)}]");
    }

    [Fact]
    public async Task PacketBatch_StopsImmediatelyAfterDeserializeFailure_And_ManualPumpDisposeRejects()
    {
        var ct = TestContext.Current.CancellationToken;
        int followupExecuted = 0;
        var disconnectedTcs = new TaskCompletionSource<DisconnectReason>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var serverDisp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        var serverReg = new PacketRegistry<EmptyApp>()
            .Register<BadDeserializePacket>(static (ref BadDeserializePacket _, DunePeer<EmptyApp> _) => { })
            .Register<FollowupPacket>((ref FollowupPacket _, DunePeer<EmptyApp> _) =>
                Interlocked.Increment(ref followupExecuted));

        await using var server = new DuneServer<EmptyApp>(EmptyApp.Instance, serverReg, serverDisp, new DuneServerOptions<EmptyApp>
        {
            BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
            DisconnectOnInvalidInbound = true,
            OnPeerDisconnected = (_, r) => disconnectedTcs.TrySetResult(r),
        });
        server.Start();

        await using var clientDisp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        await using var client = new DuneClient<EmptyApp>(EmptyApp.Instance, new PacketRegistry<EmptyApp>(), clientDisp, new DuneClientOptions<EmptyApp>
        {
            RemoteEndPoint = server.BoundEndPoint!,
            Reconnect = new ReconnectPolicy { Enabled = false },
        });

        Assert.True((await client.ConnectAsync(ct)).IsSuccess);

        // Send a batch containing BadDeserializePacket followed by FollowupPacket -> FollowupPacket MUST NOT execute!
        SendStatus st = client.SendBatch(64, static (ref PacketBatchWriter batch) =>
            batch.TryAdd(new BadDeserializePacket()) &&
            batch.TryAdd(new FollowupPacket { Value = 999 }));
        Assert.Equal(SendStatus.Queued, st);

        DisconnectReason reason = await disconnectedTcs.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);
        Assert.Equal(DisconnectReason.ProtocolError, reason);
        Assert.Equal(0, Volatile.Read(ref followupExecuted));

        // Verify ManualPumpDispatcher returns false after Dispose and leaves PendingCount == 0.
        var manual = new ManualPumpDispatcher<EmptyApp>();
        manual.Dispose();
        Assert.False(manual.TryEnqueue(default));
        Assert.Equal(0, manual.PendingCount);

        // Verify AesGcmPacketCipher overflow guard and RequestCorrelator TimeSpan.MaxValue guard.
        byte[] key = RandomNumberGenerator.GetBytes(32);
        byte[] salt = RandomNumberGenerator.GetBytes(12);
        using var cipher = new AesGcmPacketCipher(key, salt, CipherEndpointRole.Client);
        Assert.False(cipher.TryEncryptInPlace(new byte[32], int.MaxValue, out _));

        var corr = new RequestCorrelator(16);
        Assert.True(corr.TryRegisterValueTask<OkUpgradeResp>(TimeSpan.MaxValue, out int reqId, out PendingRequestNode<OkUpgradeResp>? node, out _));
        corr.SweepExpired(System.Diagnostics.Stopwatch.GetTimestamp());
        Assert.Equal(1, corr.PendingCount); // Must NOT prematurely expire due to overflow!
        corr.FailRegistration(reqId, node!, CorrelationFailure.Cancelled, SendStatus.Closed);
        _ = await new ValueTask<CorrelationResult<OkUpgradeResp>>(node!, node!.Version);

        // Verify concurrent StopAsync & DisposeAsync both await full completion cleanly.
        await Task.WhenAll(server.StopAsync(ct), server.StopAsync(ct));
        await Task.WhenAll(client.DisposeAsync().AsTask(), client.DisposeAsync().AsTask());
    }
}
