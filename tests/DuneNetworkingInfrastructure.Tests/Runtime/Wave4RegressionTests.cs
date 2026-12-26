using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Reflection;
using System.Security.Cryptography;
using DuneNetworking;
using DuneNetworkingInfrastructure.Correlation;
using DuneNetworkingInfrastructure.Dispatch;
using DuneNetworkingInfrastructure.Packets;
using DuneNetworkingInfrastructure.Peers;
using DuneNetworkingInfrastructure.Security;

namespace DuneNetworkingInfrastructure.Tests.Runtime;

public sealed class Wave4RegressionTests
{
    private struct UpgradeReq : ICorrelatedPacketData<UpgradeReq>
    {
        public static ushort PacketId => 0x0601;
        public int CorrelationId { get; set; }
        public int GetMaxByteCount() => 0;
        public bool TryWrite(ref PacketWriter writer) => true;
        public static bool TryRead(ref PacketReader reader, out UpgradeReq packet)
        {
            packet = default;
            return true;
        }
    }

    private struct ThrowInGetMaxByteCountResp : ICorrelatedPacketData<ThrowInGetMaxByteCountResp>
    {
        public static ushort PacketId => 0x0602;
        public int CorrelationId { get; set; }
        public int GetMaxByteCount() => throw new InvalidOperationException("max-byte-boom");
        public bool TryWrite(ref PacketWriter writer) => true;
        public static bool TryRead(ref PacketReader reader, out ThrowInGetMaxByteCountResp packet)
        {
            packet = default;
            return true;
        }
    }

    private struct OkResp : ICorrelatedPacketData<OkResp>
    {
        public static ushort PacketId => 0x0603;
        public int CorrelationId { get; set; }
        public int GetMaxByteCount() => 4;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt32(7);
        public static bool TryRead(ref PacketReader reader, out OkResp packet)
        {
            packet = default;
            return reader.TryReadInt32(out _);
        }
    }

    private struct ThrowInRequestWrite : ICorrelatedPacketData<ThrowInRequestWrite>
    {
        public static ushort PacketId => 0x0604;
        public int CorrelationId { get; set; }
        public int GetMaxByteCount() => 4;
        public bool TryWrite(ref PacketWriter writer) => throw new InvalidOperationException("req-write-boom");
        public static bool TryRead(ref PacketReader reader, out ThrowInRequestWrite packet)
        {
            packet = default;
            return true;
        }
    }

    private struct BenignBatchPacket : IPacketData<BenignBatchPacket>
    {
        public static ushort PacketId => 0x0610;
        public int GetMaxByteCount() => 4;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt32(1);
        public static bool TryRead(ref PacketReader reader, out BenignBatchPacket packet)
        {
            packet = default;
            return reader.TryReadInt32(out _);
        }
    }

    private struct ThrowingBatchPacket : IPacketData<ThrowingBatchPacket>
    {
        public static ushort PacketId => 0x0611;
        public int GetMaxByteCount() => 4;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt32(2);
        public static bool TryRead(ref PacketReader reader, out ThrowingBatchPacket packet)
        {
            packet = default;
            return reader.TryReadInt32(out _);
        }
    }

    private sealed class RejectAllDispatcher<TApp> : IPacketDispatcher<TApp>
    {
        public bool TryEnqueue(NetworkWorkItem<TApp> item) => false;
    }

    [Fact]
    public async Task ReplyAndEnableEncryption_ThrowingGetMaxByteCount_DoesNotWedgeCipherState()
    {
        var ct = TestContext.Current.CancellationToken;
        byte[] key = RandomNumberGenerator.GetBytes(32);
        byte[] salt = RandomNumberGenerator.GetBytes(12);
        var upgradedTcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var serverDisp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        var serverReg = new PacketRegistry<EmptyApp>()
            .RegisterCorrelated<UpgradeReq>((ref UpgradeReq req, DunePeer<EmptyApp> peer) =>
            {
                UpgradeReq reqCopy = req;
                using var failedCipher = new AesGcmPacketCipher(key, salt, CipherEndpointRole.Server);
                Assert.Throws<InvalidOperationException>(() =>
                    peer.ReplyAndEnableEncryption(in reqCopy, new ThrowInGetMaxByteCountResp(), failedCipher));

                Assert.False(peer.IsEncrypted);

                var goodCipher = new AesGcmPacketCipher(key, salt, CipherEndpointRole.Server);
                SendStatus st = peer.ReplyAndEnableEncryption(in reqCopy, new OkResp(), goodCipher);
                upgradedTcs.TrySetResult(st == SendStatus.Queued && peer.IsEncrypted);
            });

        await using var server = new DuneServer<EmptyApp>(EmptyApp.Instance, serverReg, serverDisp, new DuneServerOptions<EmptyApp>
        {
            BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
        });
        server.Start();

        await using var clientDisp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        var clientReg = new PacketRegistry<EmptyApp>().RegisterResponse<OkResp>();
        await using var client = new DuneClient<EmptyApp>(EmptyApp.Instance, clientReg, clientDisp, new DuneClientOptions<EmptyApp>
        {
            RemoteEndPoint = server.BoundEndPoint!,
            Reconnect = new ReconnectPolicy { Enabled = false },
        });

        Assert.True((await client.ConnectAsync(ct)).IsSuccess);
        CorrelationResult<OkResp> res = await client.SendRequestAsync<UpgradeReq, OkResp>(
            new UpgradeReq(),
            TimeSpan.FromSeconds(5),
            ct);

        Assert.True(res.IsSuccess);
        Assert.True(await upgradedTcs.Task.WaitAsync(TimeSpan.FromSeconds(3), ct));
    }

    [Fact]
    public async Task EncryptionUpgrade_CipherDisposedToctou_ReturnsClosedAndFalseWithoutThrowing()
    {
        var ct = TestContext.Current.CancellationToken;
        byte[] key = RandomNumberGenerator.GetBytes(32);
        byte[] salt = RandomNumberGenerator.GetBytes(12);

        await using var serverDisp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        await using var server = new DuneServer<EmptyApp>(EmptyApp.Instance, new PacketRegistry<EmptyApp>(), serverDisp, new DuneServerOptions<EmptyApp>
        {
            BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
        });
        server.Start();

        await using var clientDisp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        await using var client = new DuneClient<EmptyApp>(EmptyApp.Instance, new PacketRegistry<EmptyApp>(), clientDisp, new DuneClientOptions<EmptyApp>
        {
            RemoteEndPoint = server.BoundEndPoint!,
            Reconnect = new ReconnectPolicy { Enabled = false },
        });

        Assert.True((await client.ConnectAsync(ct)).IsSuccess);
        DunePeer<EmptyApp> peer = client.Peer!;

        // Simulate the exact TOCTOU window where IsConnected is still 1 but _cipherState is already CipherDisposed (3).
        FieldInfo cipherStateField = typeof(DunePeer<EmptyApp>).GetField("_cipherState", BindingFlags.NonPublic | BindingFlags.Instance)!;
        cipherStateField.SetValue(peer, 3);

        using var cipher1 = new AesGcmPacketCipher(key, salt, CipherEndpointRole.Client);
        using var cipher2 = new AesGcmPacketCipher(key, salt, CipherEndpointRole.Client);

        Assert.Equal(SendStatus.Closed, peer.ReplyAndEnableEncryption(new UpgradeReq(), new OkResp(), cipher1));
        Assert.False(peer.EnableEncryption(cipher2));

        // Caller retains ownership when Closed/false is returned; cipher must still be usable.
        Span<byte> buf = stackalloc byte[32];
        Assert.True(cipher1.TryEncryptInPlace(buf, 4, out _));
        Assert.True(cipher2.TryEncryptInPlace(buf, 4, out _));
    }

    [Fact]
    public async Task DuneClient_StateOrdering_DeferredFreeze_And_TeardownSafety()
    {
        var ct = TestContext.Current.CancellationToken;

        // 1. Deferred _registry.Freeze(): ConnectAsync on a disposed client throws without freezing registry.
        var unusedReg = new PacketRegistry<EmptyApp>();
        await using (var disp0 = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1))
        {
            var client0 = new DuneClient<EmptyApp>(EmptyApp.Instance, unusedReg, disp0, new DuneClientOptions<EmptyApp>
            {
                RemoteEndPoint = new IPEndPoint(IPAddress.Loopback, 1),
                Reconnect = new ReconnectPolicy { Enabled = false },
            });
            await client0.DisposeAsync();
            await Assert.ThrowsAsync<ObjectDisposedException>(() => client0.ConnectAsync(ct));
            Assert.False(unusedReg.IsFrozen);
        }

        // 2. DisconnectAsync signals only AFTER OnStateChanged(Disconnected), so reconnect sees Disconnected before Connected.
        await using var serverDisp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        await using var server = new DuneServer<EmptyApp>(EmptyApp.Instance, new PacketRegistry<EmptyApp>(), serverDisp, new DuneServerOptions<EmptyApp>
        {
            BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
        });
        server.Start();

        var states = new List<ClientConnectionState>();
        var statesLock = new Lock();

        await using var clientDisp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        await using var client = new DuneClient<EmptyApp>(EmptyApp.Instance, new PacketRegistry<EmptyApp>(), clientDisp, new DuneClientOptions<EmptyApp>
        {
            RemoteEndPoint = server.BoundEndPoint!,
            Reconnect = new ReconnectPolicy { Enabled = false },
            OnStateChanged = s =>
            {
                using (statesLock.EnterScope())
                {
                    states.Add(s);
                }
            },
        });

        Assert.True((await client.ConnectAsync(ct)).IsSuccess);
        await client.DisconnectAsync();

        using (statesLock.EnterScope())
        {
            Assert.Contains(ClientConnectionState.Disconnected, states);
            Assert.Equal(ClientConnectionState.Disconnected, states[^1]);
        }

        Assert.True((await client.ConnectAsync(ct)).IsSuccess);
        using (statesLock.EnterScope())
        {
            int disconnIdx = states.IndexOf(ClientConnectionState.Disconnected);
            int reconnIdx = states.LastIndexOf(ClientConnectionState.Connected);
            Assert.True(disconnIdx >= 0 && reconnIdx > disconnIdx,
                $"Unexpected state order: [{string.Join(", ", states)}]");
        }

        // 3. Concurrent ConnectAsync + DisconnectAsync + DisposeAsync must not hang or throw.
        await Task.WhenAll(client.DisconnectAsync(), client.DisposeAsync().AsTask());
        Assert.Equal(ClientConnectionState.Disposed, client.State);
    }

    [Fact]
    public async Task DuneClient_DisconnectWhileConnecting_And_DisposeDuringReconnect_AreSafe()
    {
        var ct = TestContext.Current.CancellationToken;
        // Connect to a port with a short timeout and immediately disconnect + dispose concurrently.
        await using var clientDisp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        var client = new DuneClient<EmptyApp>(EmptyApp.Instance, new PacketRegistry<EmptyApp>(), clientDisp, new DuneClientOptions<EmptyApp>
        {
            RemoteEndPoint = new IPEndPoint(IPAddress.Loopback, 1),
            ConnectTimeout = TimeSpan.FromSeconds(5),
            Reconnect = new ReconnectPolicy { Enabled = true, InitialDelay = TimeSpan.FromMilliseconds(10), MaxDelay = TimeSpan.FromMilliseconds(20) },
        });

        Task<ConnectResult> connectTask = client.ConnectAsync(ct);
        await Task.Delay(15, ct);
        await Task.WhenAll(client.DisconnectAsync(), client.DisposeAsync().AsTask());
        ConnectResult res = await connectTask;
        Assert.False(res.IsSuccess);
        Assert.Null(client.Peer);
    }

    [Fact]
    public async Task BoundedDispatcher_Rejection_DoesNotFireUnmatchedOnDisconnected()
    {
        var ct = TestContext.Current.CancellationToken;
        int serverConnected = 0;
        int serverDisconnected = 0;
        var serverRejectedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var server = new DuneServer<EmptyApp>(
            EmptyApp.Instance,
            new PacketRegistry<EmptyApp>(),
            new RejectAllDispatcher<EmptyApp>(),
            new DuneServerOptions<EmptyApp>
            {
                BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
                OnPeerConnected = _ => Interlocked.Increment(ref serverConnected),
                OnPeerDisconnected = (_, _) => Interlocked.Increment(ref serverDisconnected),
                OnPacketDropped = info =>
                {
                    if (info.Reason == PacketDropReason.DispatcherRejected)
                    {
                        serverRejectedTcs.TrySetResult();
                    }
                },
            });
        server.Start();

        int clientConnected = 0;
        int clientDisconnected = 0;
        var clientRejectedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var clientDisconnectedStateTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var client = new DuneClient<EmptyApp>(
            EmptyApp.Instance,
            new PacketRegistry<EmptyApp>(),
            new RejectAllDispatcher<EmptyApp>(),
            new DuneClientOptions<EmptyApp>
            {
                RemoteEndPoint = server.BoundEndPoint!,
                Reconnect = new ReconnectPolicy { Enabled = false },
                OnConnected = _ => Interlocked.Increment(ref clientConnected),
                OnDisconnected = (_, _) => Interlocked.Increment(ref clientDisconnected),
                OnPacketDropped = info =>
                {
                    if (info.Reason == PacketDropReason.DispatcherRejected)
                    {
                        clientRejectedTcs.TrySetResult();
                    }
                },
                OnStateChanged = s =>
                {
                    if (s == ClientConnectionState.Disconnected)
                    {
                        clientDisconnectedStateTcs.TrySetResult();
                    }
                },
            });

        _ = await client.ConnectAsync(ct);
        await Task.WhenAll(
            serverRejectedTcs.Task.WaitAsync(TimeSpan.FromSeconds(3), ct),
            clientRejectedTcs.Task.WaitAsync(TimeSpan.FromSeconds(3), ct),
            clientDisconnectedStateTcs.Task.WaitAsync(TimeSpan.FromSeconds(3), ct));

        await Task.Delay(50, ct);
        Assert.Equal(0, Volatile.Read(ref serverConnected));
        Assert.Equal(0, Volatile.Read(ref serverDisconnected));
        Assert.Equal(0, Volatile.Read(ref clientConnected));
        Assert.Equal(0, Volatile.Read(ref clientDisconnected));
    }

    [Fact]
    public void ServerAndClient_OptionValidation_RejectsInvalidMaxConnectionsAndSweepInterval()
    {
        using var disp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        var reg = new PacketRegistry<EmptyApp>();

        Assert.Throws<ArgumentOutOfRangeException>(() => new DuneServer<EmptyApp>(
            EmptyApp.Instance, reg, disp, new DuneServerOptions<EmptyApp>
            {
                Transport = new NetworkHostOptions { MaxConnections = -5 },
            }));

        Assert.Throws<ArgumentOutOfRangeException>(() => new DuneServer<EmptyApp>(
            EmptyApp.Instance, reg, disp, new DuneServerOptions<EmptyApp>
            {
                Transport = new NetworkHostOptions { MaxConnections = 0 },
            }));

        Assert.Throws<ArgumentOutOfRangeException>(() => new DuneServer<EmptyApp>(
            EmptyApp.Instance, reg, disp, new DuneServerOptions<EmptyApp>
            {
                CorrelationSweepInterval = TimeSpan.FromMilliseconds((double)uint.MaxValue),
            }));

        Assert.Throws<ArgumentOutOfRangeException>(() => new DuneClient<EmptyApp>(
            EmptyApp.Instance, reg, disp, new DuneClientOptions<EmptyApp>
            {
                RemoteEndPoint = new IPEndPoint(IPAddress.Loopback, 1),
                Transport = new NetworkHostOptions { MaxConnections = 0 },
            }));

        Assert.Throws<ArgumentOutOfRangeException>(() => new DuneClient<EmptyApp>(
            EmptyApp.Instance, reg, disp, new DuneClientOptions<EmptyApp>
            {
                RemoteEndPoint = new IPEndPoint(IPAddress.Loopback, 1),
                CorrelationSweepInterval = TimeSpan.FromMilliseconds((double)uint.MaxValue),
            }));

        using var server = new DuneServer<EmptyApp>(EmptyApp.Instance, reg, disp, new DuneServerOptions<EmptyApp>
        {
            BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
        });
        Assert.False(server.IsRunning);
        server.Start();
        Assert.True(server.IsRunning);
        server.Dispose();
        Assert.False(server.IsRunning);
    }

    [Fact]
    public async Task RequestCorrelator_InfiniteTimeout_NegativeRejection_ThrowingCallbackIsolation_And_ThrowingSerializerCleanup()
    {
        var ct = TestContext.Current.CancellationToken;
        var corr = new RequestCorrelator(16);

        // 1. Negative timeouts (other than Timeout.InfiniteTimeSpan) throw ArgumentOutOfRangeException.
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            corr.TryRegisterValueTask<OkResp>(TimeSpan.FromMilliseconds(-2), out _, out _, out _));
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            corr.TryRegisterCallback<OkResp>(TimeSpan.FromSeconds(-1), _ => { }, out _, out _, out _));

        // 2. Timeout.InfiniteTimeSpan never expires during SweepExpired.
        Assert.True(corr.TryRegisterValueTask<OkResp>(Timeout.InfiniteTimeSpan, out int infId, out PendingRequestNode<OkResp>? infNode, out _));
        corr.SweepExpired(long.MaxValue - 1);
        Assert.Equal(1, corr.PendingCount);
        Assert.True(corr.TryCompleteResponse(infId, new OkResp()));
        Assert.True((await new ValueTask<CorrelationResult<OkResp>>(infNode!, infNode!.Version)).IsSuccess);

        // 3. Throwing callback in SweepExpired does not orphan remaining entries (single & multiple).
        int cb2Called = 0;
        int cb3Called = 0;
        Assert.True(corr.TryRegisterCallback<OkResp>(TimeSpan.Zero, _ => throw new InvalidOperationException("cb1"), out _, out _, out _));
        Assert.True(corr.TryRegisterCallback<OkResp>(TimeSpan.Zero, _ => cb2Called++, out _, out _, out _));
        Assert.Throws<InvalidOperationException>(() => corr.SweepExpired(Stopwatch.GetTimestamp()));
        Assert.Equal(1, cb2Called);
        Assert.Equal(0, corr.PendingCount);

        Assert.True(corr.TryRegisterCallback<OkResp>(TimeSpan.FromMinutes(1), _ => throw new InvalidOperationException("f1"), out _, out _, out _));
        Assert.True(corr.TryRegisterCallback<OkResp>(TimeSpan.FromMinutes(1), _ => throw new ArgumentException("f2"), out _, out _, out _));
        Assert.True(corr.TryRegisterCallback<OkResp>(TimeSpan.FromMinutes(1), _ => cb3Called++, out _, out _, out _));
        AggregateException agg = Assert.Throws<AggregateException>(() => corr.FailAll(CorrelationFailure.ConnectionLost));
        Assert.Equal(2, agg.InnerExceptions.Count);
        Assert.Equal(1, cb3Called);
        Assert.Equal(0, corr.PendingCount);

        // 4. Throwing serializer in SendRequestAsync (with cancellable CT) & SendRequest cleans up pending entries and CTR.
        await using var serverDisp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        await using var server = new DuneServer<EmptyApp>(EmptyApp.Instance, new PacketRegistry<EmptyApp>(), serverDisp, new DuneServerOptions<EmptyApp>
        {
            BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
        });
        server.Start();

        await using var clientDisp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        await using var client = new DuneClient<EmptyApp>(EmptyApp.Instance, new PacketRegistry<EmptyApp>(), clientDisp, new DuneClientOptions<EmptyApp>
        {
            RemoteEndPoint = server.BoundEndPoint!,
            Reconnect = new ReconnectPolicy { Enabled = false },
            MaxPendingRequestsPerPeer = 1,
        });

        Assert.True((await client.ConnectAsync(ct)).IsSuccess);
        DunePeer<EmptyApp> peer = client.Peer!;

        using var cts = new CancellationTokenSource();
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await peer.SendRequestAsync<ThrowInRequestWrite, OkResp>(new ThrowInRequestWrite(), TimeSpan.FromSeconds(5), cts.Token));

        // Cancelling the CTS after the failed send must not throw or touch the failed node.
        await cts.CancelAsync();

        // With MaxPendingRequestsPerPeer = 1, a leaked entry would cause QueueFull on the next call.
        bool callbackInvoked = false;
        Assert.Throws<InvalidOperationException>(() =>
            peer.SendRequest<ThrowInRequestWrite, OkResp>(new ThrowInRequestWrite(), TimeSpan.FromSeconds(5), _ => callbackInvoked = true));
        Assert.True(callbackInvoked);

        // Confirm slot is still free (no QueueFull) by succeeding a normal SendRequestAsync registration.
        var okSend = peer.SendRequestAsync<UpgradeReq, OkResp>(new UpgradeReq(), TimeSpan.FromMilliseconds(50), ct);
        CorrelationResult<OkResp> okRes = await okSend;
        Assert.NotEqual(CorrelationFailure.QueueFull, okRes.Failure);
    }

    [Fact]
    public async Task XorPacketCipher_ConcurrentEncryptDecryptDispose_IsSafe()
    {
        var ct = TestContext.Current.CancellationToken;
        byte[] key = RandomNumberGenerator.GetBytes(16);

        for (int iter = 0; iter < 50; iter++)
        {
            using var cipher = new XorPacketCipher(key);
            using var start = new ManualResetEventSlim(false);

            Task[] tasks =
            [
                Task.Run(() =>
                {
                    start.Wait(ct);
                    byte[] buf = new byte[64];
                    for (int i = 0; i < 100; i++)
                    {
                        cipher.TryEncryptInPlace(buf, 32, out _);
                    }
                }, ct),
                Task.Run(() =>
                {
                    start.Wait(ct);
                    byte[] buf = new byte[64];
                    for (int i = 0; i < 100; i++)
                    {
                        cipher.TryDecryptInPlace(buf, out _);
                    }
                }, ct),
                Task.Run(() =>
                {
                    start.Wait(ct);
                    Thread.Yield();
                    cipher.Dispose();
                }, ct),
            ];

            start.Set();
            await Task.WhenAll(tasks);

            Assert.False(cipher.TryEncryptInPlace(new byte[16], 8, out _));
            Assert.False(cipher.TryDecryptInPlace(new byte[16], out _));
        }
    }

    [Fact]
    public async Task ShardedWorkerDispatcher_BatchHandlerException_ReportsFailingSubPacketId()
    {
        var ct = TestContext.Current.CancellationToken;
        var reportedTcs = new TaskCompletionSource<(ushort PacketId, Exception Ex)>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var serverDisp = new ShardedWorkerDispatcher<EmptyApp>(
            workerCount: 1,
            onHandlerException: (_, packetId, ex) => reportedTcs.TrySetResult((packetId, ex)),
            exceptionPolicy: HandlerExceptionPolicy.Continue);

        var serverReg = new PacketRegistry<EmptyApp>()
            .Register<BenignBatchPacket>(static (ref BenignBatchPacket _, DunePeer<EmptyApp> _) => { })
            .Register<ThrowingBatchPacket>(static (ref ThrowingBatchPacket _, DunePeer<EmptyApp> _) =>
                throw new InvalidOperationException("sub-packet-boom"));

        await using var server = new DuneServer<EmptyApp>(EmptyApp.Instance, serverReg, serverDisp, new DuneServerOptions<EmptyApp>
        {
            BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
        });
        server.Start();

        await using var clientDisp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        await using var client = new DuneClient<EmptyApp>(EmptyApp.Instance, new PacketRegistry<EmptyApp>(), clientDisp, new DuneClientOptions<EmptyApp>
        {
            RemoteEndPoint = server.BoundEndPoint!,
            Reconnect = new ReconnectPolicy { Enabled = false },
        });

        Assert.True((await client.ConnectAsync(ct)).IsSuccess);
        SendStatus st = client.SendBatch(64, static (ref PacketBatchWriter batch) =>
            batch.TryAdd(new BenignBatchPacket()) &&
            batch.TryAdd(new ThrowingBatchPacket()));
        Assert.Equal(SendStatus.Queued, st);

        (ushort reportedId, Exception reportedEx) = await reportedTcs.Task.WaitAsync(TimeSpan.FromSeconds(3), ct);
        Assert.Equal(ThrowingBatchPacket.PacketId, reportedId);
        Assert.NotEqual(PacketBatchWriter.BatchPacketId, reportedId);
        Assert.Equal("sub-packet-boom", reportedEx.Message);
    }
}
