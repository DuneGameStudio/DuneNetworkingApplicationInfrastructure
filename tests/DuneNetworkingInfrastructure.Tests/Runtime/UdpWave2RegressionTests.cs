using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using DuneNetworkingUDP;
using DuneNetworkingInfrastructure.Correlation;
using DuneNetworkingInfrastructure.Dispatch;
using DuneNetworkingInfrastructure.Packets;
using DuneNetworkingInfrastructure.Peers;
using DuneNetworkingInfrastructure.Security;

namespace DuneNetworkingInfrastructure.Tests.Runtime;

public sealed class UdpWave2RegressionTests
{
    private struct TagPacket : IPacketData<TagPacket>
    {
        public static ushort PacketId => 0x0701;
        public int Seq;
        public int GetMaxByteCount() => 4;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt32(Seq);
        public static bool TryRead(ref PacketReader reader, out TagPacket packet)
        {
            packet = default;
            return reader.TryReadInt32(out packet.Seq);
        }
    }

    private struct EchoPacket : IPacketData<EchoPacket>
    {
        public static ushort PacketId => 0x0702;
        public int Seq;
        public int GetMaxByteCount() => 4;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt32(Seq);
        public static bool TryRead(ref PacketReader reader, out EchoPacket packet)
        {
            packet = default;
            return reader.TryReadInt32(out packet.Seq);
        }
    }

    private struct ThrowingBatchSubPacket : IPacketData<ThrowingBatchSubPacket>
    {
        public static ushort PacketId => 0x0703;
        public int GetMaxByteCount() => 4;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt32(1);
        public static bool TryRead(ref PacketReader reader, out ThrowingBatchSubPacket packet)
        {
            packet = default;
            return reader.TryReadInt32(out _);
        }
    }

    private struct ReqPkt : ICorrelatedPacketData<ReqPkt>
    {
        public static ushort PacketId => 0x0710;
        public int CorrelationId { get; set; }
        public int Value;
        public int GetMaxByteCount() => 4;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt32(Value);
        public static bool TryRead(ref PacketReader reader, out ReqPkt packet)
        {
            packet = default;
            return reader.TryReadInt32(out packet.Value);
        }
    }

    private struct RespPkt : ICorrelatedPacketData<RespPkt>
    {
        public static ushort PacketId => 0x0711;
        public int CorrelationId { get; set; }
        public int Value;
        public int GetMaxByteCount() => 4;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt32(Value);
        public static bool TryRead(ref PacketReader reader, out RespPkt packet)
        {
            packet = default;
            return reader.TryReadInt32(out packet.Value);
        }
    }

    private struct ThrowMaxBytesResp : ICorrelatedPacketData<ThrowMaxBytesResp>
    {
        public static ushort PacketId => 0x0712;
        public int CorrelationId { get; set; }
        public int GetMaxByteCount() => throw new InvalidOperationException("max-bytes-boom");
        public bool TryWrite(ref PacketWriter writer) => true;
        public static bool TryRead(ref PacketReader reader, out ThrowMaxBytesResp packet)
        {
            packet = default;
            return true;
        }
    }

    private struct ThrowWriteReq : ICorrelatedPacketData<ThrowWriteReq>
    {
        public static ushort PacketId => 0x0713;
        public int CorrelationId { get; set; }
        public int GetMaxByteCount() => 4;
        public bool TryWrite(ref PacketWriter writer) => throw new InvalidOperationException("req-write-boom");
        public static bool TryRead(ref PacketReader reader, out ThrowWriteReq packet)
        {
            packet = default;
            return true;
        }
    }

    private sealed class RejectAllDispatcher : IPacketDispatcher<EmptyApp>
    {
        public bool TryEnqueue(NetworkWorkItem<EmptyApp> item) => false;
    }

    private sealed class ModeRecordingCipher(IPacketCipher inner, ConcurrentQueue<UdpDeliveryMode> modes) : IPacketCipher
    {
        public int OverheadBytes => inner.OverheadBytes;
        public bool TryEncryptInPlace(Span<byte> buffer, int plaintextLength, out int ciphertextLength) =>
            inner.TryEncryptInPlace(buffer, plaintextLength, out ciphertextLength);
        public bool TryDecryptInPlace(Span<byte> buffer, out int plaintextLength) =>
            inner.TryDecryptInPlace(buffer, out plaintextLength);
        public bool TryEncryptInPlace(Span<byte> buffer, int plaintextLength, UdpDeliveryMode mode, out int ciphertextLength)
        {
            modes.Enqueue(mode);
            return inner.TryEncryptInPlace(buffer, plaintextLength, mode, out ciphertextLength);
        }
        public bool TryDecryptInPlace(Span<byte> buffer, UdpDeliveryMode mode, out int plaintextLength) =>
            inner.TryDecryptInPlace(buffer, mode, out plaintextLength);
        public void Dispose() => inner.Dispose();
    }

    [Fact]
    public void DatagramAesGcmPacketCipher_SeparateDeliveryModeLanes_And_CrossLaneReplayRejected()
    {
        byte[] key = RandomNumberGenerator.GetBytes(32);
        byte[] salt = RandomNumberGenerator.GetBytes(12);
        using var client = new DatagramAesGcmPacketCipher(key, salt, CipherEndpointRole.Client);
        using var server = new DatagramAesGcmPacketCipher(key, salt, CipherEndpointRole.Server);

        var seqBuf = new byte[16 + DatagramAesGcmPacketCipher.TotalOverheadBytes];
        BinaryPrimitives.WriteInt32LittleEndian(seqBuf, 111);
        Assert.True(client.TryEncryptInPlace(seqBuf, 16, UdpDeliveryMode.UnreliableSequenced, out int seqLen));
        Assert.Equal(seqBuf.Length, seqLen);

        // Cross-lane replay MUST fail and must NOT poison Unreliable or UnreliableSequenced replay windows.
        byte[] crossLaneCopy = [.. seqBuf];
        Assert.False(server.TryDecryptInPlace(crossLaneCopy, UdpDeliveryMode.Unreliable, out _));

        // Legitimate decrypt on the matching lane still succeeds!
        Assert.True(server.TryDecryptInPlace(seqBuf, UdpDeliveryMode.UnreliableSequenced, out int pLen));
        Assert.Equal(16, pLen);
        Assert.Equal(111, BinaryPrimitives.ReadInt32LittleEndian(seqBuf));

        // Advance Unreliable lane > 64 packets ahead, then ensure UnreliableSequenced seq=1 still decrypts cleanly!
        var seq1Buf = new byte[16 + DatagramAesGcmPacketCipher.TotalOverheadBytes];
        BinaryPrimitives.WriteInt32LittleEndian(seq1Buf, 222);
        Assert.True(client.TryEncryptInPlace(seq1Buf, 16, UdpDeliveryMode.UnreliableSequenced, out _));

        var unrelBuf = new byte[16 + DatagramAesGcmPacketCipher.TotalOverheadBytes];
        for (int i = 0; i < 80; i++)
        {
            BinaryPrimitives.WriteInt32LittleEndian(unrelBuf, 1000 + i);
            Assert.True(client.TryEncryptInPlace(unrelBuf, 16, UdpDeliveryMode.Unreliable, out _));
            Assert.True(server.TryDecryptInPlace(unrelBuf, UdpDeliveryMode.Unreliable, out int uLen));
            Assert.Equal(16, uLen);
            Assert.Equal(1000 + i, BinaryPrimitives.ReadInt32LittleEndian(unrelBuf));
        }

        // UnreliableSequenced lane must remain completely unaffected by the 80 Unreliable packets.
        Assert.True(server.TryDecryptInPlace(seq1Buf, UdpDeliveryMode.UnreliableSequenced, out int s1Len));
        Assert.Equal(16, s1Len);
        Assert.Equal(222, BinaryPrimitives.ReadInt32LittleEndian(seq1Buf));
    }

    [Fact]
    public async Task EncryptedSession_MixesUnreliableAndUnreliableSequenced_OverMoreThan64Packets()
    {
        var ct = TestContext.Current.CancellationToken;
        byte[] key = RandomNumberGenerator.GetBytes(32);
        byte[] salt = RandomNumberGenerator.GetBytes(12);
        int decryptDrops = 0;
        var received = new ConcurrentBag<int>();

        var srvReg = new PacketRegistry<EmptyApp>()
            .Register<TagPacket>((ref TagPacket p, DunePeer<EmptyApp> _) => received.Add(p.Seq));

        await using var disp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 2);
        await using var server = new DuneServer<EmptyApp>(EmptyApp.Instance, srvReg, disp, new DuneServerOptions<EmptyApp>
        {
            BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
            CipherFactory = (_, role) => new DatagramAesGcmPacketCipher(key, salt, role),
            OnPacketDropped = d =>
            {
                if (d.Reason == PacketDropReason.DecryptFailed)
                {
                    Interlocked.Increment(ref decryptDrops);
                }
            },
        });
        server.Start();

        await using var client = new DuneClient<EmptyApp>(EmptyApp.Instance, new PacketRegistry<EmptyApp>(), disp, new DuneClientOptions<EmptyApp>
        {
            RemoteEndPoint = server.BoundEndPoint!,
            CipherFactory = (_, role) => new DatagramAesGcmPacketCipher(key, salt, role),
            Reconnect = new ReconnectPolicy { Enabled = false },
        });
        Assert.True((await client.ConnectAsync(ct)).IsSuccess);

        for (int i = 0; i < 120; i++)
        {
            UdpDeliveryMode mode = (i & 1) == 0 ? UdpDeliveryMode.Unreliable : UdpDeliveryMode.UnreliableSequenced;
            Assert.Equal(UdpSendStatus.Sent, client.Send(new TagPacket { Seq = i }, mode));
        }

        await WaitUntilAsync(() => received.Count == 120, timeoutMs: 5_000);
        Assert.Equal(0, Volatile.Read(ref decryptDrops));
        Assert.True(client.IsConnected);
    }

    [Fact]
    public async Task ForgedDatagram_WithDefaultDisconnectOnDecryptFailedFalse_DropsWithoutDisconnectingMigratingOrAdvancingReplay()
    {
        var ct = TestContext.Current.CancellationToken;
        byte[] key = RandomNumberGenerator.GetBytes(32);
        byte[] salt = RandomNumberGenerator.GetBytes(12);
        int decryptDrops = 0;
        var received = new ConcurrentQueue<int>();

        var srvReg = new PacketRegistry<EmptyApp>()
            .Register<TagPacket>((ref TagPacket p, DunePeer<EmptyApp> peer) =>
            {
                received.Enqueue(p.Seq);
                peer.Send(new EchoPacket { Seq = p.Seq });
            });

        await using var disp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        await using var server = new DuneServer<EmptyApp>(EmptyApp.Instance, srvReg, disp, new DuneServerOptions<EmptyApp>
        {
            BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
            Transport = new UdpNetworkHostOptions
            {
                MaxConnections = 4,
                RequireHandshakeCookie = false,
                AllowAddressMigration = true,
            },
            CipherFactory = (_, role) => new DatagramAesGcmPacketCipher(key, salt, role),
            OnPacketDropped = d =>
            {
                if (d.Reason == PacketDropReason.DecryptFailed)
                {
                    Interlocked.Increment(ref decryptDrops);
                }
            },
        });
        server.Start();

        using var legit = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        legit.ReceiveTimeout = 2_000;
        legit.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        ulong sid = Security.EncryptionUpgradeTests.PerformOneRttHandshake(legit, server.BoundEndPoint!);

        using var attacker = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        attacker.Bind(new IPEndPoint(IPAddress.Loopback, 0));

        using var cliCipher = new DatagramAesGcmPacketCipher(key, salt, CipherEndpointRole.Client);

        // 1. Legitimate encrypted packet with L1 wire seq = 1.
        SendRawEncrypted(legit, server.BoundEndPoint!, sid, 1U, UdpDeliveryMode.Unreliable, 10, cliCipher);
        byte[] echoBuf = new byte[128];
        EndPoint from = new IPEndPoint(IPAddress.Any, 0);
        Assert.True(legit.ReceiveFrom(echoBuf, ref from) > 13);

        // 2. Attacker sends forged packet with MUCH higher wire seq = 500 from attacker socket.
        byte[] forged = new byte[13 + 6 + DatagramAesGcmPacketCipher.TotalOverheadBytes];
        forged[0] = 0x05; // DataUnreliable
        BinaryPrimitives.WriteUInt64LittleEndian(forged.AsSpan(1), sid);
        BinaryPrimitives.WriteUInt32LittleEndian(forged.AsSpan(9), 500U);
        RandomNumberGenerator.Fill(forged.AsSpan(13));
        attacker.SendTo(forged, server.BoundEndPoint!);

        await WaitUntilAsync(() => Volatile.Read(ref decryptDrops) == 1);
        Assert.Equal(1, server.ActivePeerCount);

        // 3. Legitimate packet with wire seq = 2 (< 500 - 64!) MUST still be accepted (L1 replay window NOT poisoned)
        //    and server echo MUST return to legit socket (address NOT migrated to attacker!).
        SendRawEncrypted(legit, server.BoundEndPoint!, sid, 2U, UdpDeliveryMode.Unreliable, 20, cliCipher);
        int len2 = legit.ReceiveFrom(echoBuf, ref from);
        Assert.True(len2 > 13);
        Assert.Equal(0, attacker.Available);
        Assert.Equal([10, 20], received.ToArray());
    }

    [Fact]
    public async Task PeerEncryptionUpgrade_DisposedReturnsClosedOrFalse_And_ThrowingGetMaxByteCountLeavesStateClean()
    {
        var ct = TestContext.Current.CancellationToken;
        byte[] key = RandomNumberGenerator.GetBytes(32);
        byte[] salt = RandomNumberGenerator.GetBytes(12);
        bool upgradedAfterMaxBytesThrow = false;
        bool disposedReplyClosed = false;
        bool disposedEnableFalse = false;
        var doneTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var srvReg = new PacketRegistry<EmptyApp>()
            .RegisterCorrelated<ReqPkt>((ref ReqPkt req, DunePeer<EmptyApp> peer) =>
            {
                if (req.Value == 1)
                {
                    ReqPkt reqCopy = req;
                    using var bad = new DatagramAesGcmPacketCipher(key, salt, CipherEndpointRole.Server);
                    Assert.Throws<InvalidOperationException>(() =>
                        peer.ReplyAndEnableEncryption(in reqCopy, new ThrowMaxBytesResp(), bad));
                    Assert.False(peer.IsEncrypted);

                    var good = new DatagramAesGcmPacketCipher(key, salt, CipherEndpointRole.Server);
                    upgradedAfterMaxBytesThrow =
                        peer.ReplyAndEnableEncryption(in reqCopy, new RespPkt { Value = 99 }, good) == UdpSendStatus.Sent &&
                        peer.IsEncrypted;
                }
            });

        await using var disp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        await using var server = new DuneServer<EmptyApp>(EmptyApp.Instance, srvReg, disp, new DuneServerOptions<EmptyApp>
        {
            BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
            OnPeerDisconnected = (peer, _) =>
            {
                using var c1 = new DatagramAesGcmPacketCipher(key, salt, CipherEndpointRole.Server);
                using var c2 = new DatagramAesGcmPacketCipher(key, salt, CipherEndpointRole.Server);
                ReqPkt req = default;
                disposedReplyClosed = peer.ReplyAndEnableEncryption(in req, new RespPkt(), c1) == UdpSendStatus.Closed;
                disposedEnableFalse = !peer.EnableEncryption(c2);
                doneTcs.TrySetResult();
            },
        });
        server.Start();

        var cliReg = new PacketRegistry<EmptyApp>().RegisterResponse<RespPkt>();
        await using var client = new DuneClient<EmptyApp>(EmptyApp.Instance, cliReg, disp, new DuneClientOptions<EmptyApp>
        {
            RemoteEndPoint = server.BoundEndPoint!,
            Reconnect = new ReconnectPolicy { Enabled = false },
        });
        Assert.True((await client.ConnectAsync(ct)).IsSuccess);

        CorrelationResult<RespPkt> res = await client.SendRequestAsync<ReqPkt, RespPkt>(
            new ReqPkt { Value = 1 },
            TimeSpan.FromSeconds(5),
            cancellationToken: ct);
        Assert.True(res.IsSuccess && res.Response.Value == 99);
        Assert.True(upgradedAfterMaxBytesThrow);

        await client.DisconnectAsync();
        await doneTcs.Task.WaitAsync(TimeSpan.FromSeconds(3), ct);
        Assert.True(disposedReplyClosed);
        Assert.True(disposedEnableFalse);
    }

    [Fact]
    public async Task DuneClient_And_DuneServer_Validation_RegistryFreeze_StateOrder_And_ConnectedEnqueued()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var disp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);

        // MaxConnections < 1 and CorrelationSweepInterval > uint.MaxValue - 1 rejected cleanly.
        Assert.Throws<ArgumentOutOfRangeException>(() => new DuneServer<EmptyApp>(
            EmptyApp.Instance,
            new PacketRegistry<EmptyApp>(),
            disp,
            new DuneServerOptions<EmptyApp> { Transport = new UdpNetworkHostOptions { MaxConnections = 0 } }));

        Assert.Throws<ArgumentOutOfRangeException>(() => new DuneServer<EmptyApp>(
            EmptyApp.Instance,
            new PacketRegistry<EmptyApp>(),
            disp,
            new DuneServerOptions<EmptyApp> { CorrelationSweepInterval = TimeSpan.FromMilliseconds((double)uint.MaxValue) }));

        Assert.Throws<ArgumentOutOfRangeException>(() => new DuneClient<EmptyApp>(
            EmptyApp.Instance,
            new PacketRegistry<EmptyApp>(),
            disp,
            new DuneClientOptions<EmptyApp>
            {
                RemoteEndPoint = new IPEndPoint(IPAddress.Loopback, 7777),
                Transport = new UdpNetworkHostOptions { MaxConnections = 0 },
            }));

        Assert.Throws<ArgumentOutOfRangeException>(() => new DuneClient<EmptyApp>(
            EmptyApp.Instance,
            new PacketRegistry<EmptyApp>(),
            disp,
            new DuneClientOptions<EmptyApp>
            {
                RemoteEndPoint = new IPEndPoint(IPAddress.Loopback, 7777),
                CorrelationSweepInterval = TimeSpan.FromMilliseconds((double)uint.MaxValue),
            }));

        // Disposed DuneClient must NOT freeze caller's PacketRegistry on ConnectAsync.
        var unFrozenReg = new PacketRegistry<EmptyApp>();
        var disposedClient = new DuneClient<EmptyApp>(EmptyApp.Instance, unFrozenReg, disp, new DuneClientOptions<EmptyApp>
        {
            RemoteEndPoint = new IPEndPoint(IPAddress.Loopback, 7777),
            Reconnect = new ReconnectPolicy { Enabled = false },
        });
        await disposedClient.DisposeAsync();
        await Assert.ThrowsAsync<ObjectDisposedException>(() => disposedClient.ConnectAsync(ct));
        Assert.False(unFrozenReg.IsFrozen);
        unFrozenReg.Register<TagPacket>((ref TagPacket _, DunePeer<EmptyApp> _) => { });

        // DisconnectAsync awaits OnStateChanged(Disconnected) before returning.
        await using var server = new DuneServer<EmptyApp>(EmptyApp.Instance, new PacketRegistry<EmptyApp>(), disp, new DuneServerOptions<EmptyApp>
        {
            BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
        });
        server.Start();

        int sawDisconnectedBeforeReturn = 0;
        await using var client = new DuneClient<EmptyApp>(EmptyApp.Instance, new PacketRegistry<EmptyApp>(), disp, new DuneClientOptions<EmptyApp>
        {
            RemoteEndPoint = server.BoundEndPoint!,
            Reconnect = new ReconnectPolicy { Enabled = false },
            OnStateChanged = s =>
            {
                if (s == ClientConnectionState.Disconnected)
                {
                    Volatile.Write(ref sawDisconnectedBeforeReturn, 1);
                }
            },
        });
        Assert.True((await client.ConnectAsync(ct)).IsSuccess);
        await client.DisconnectAsync();
        Assert.Equal(1, Volatile.Read(ref sawDisconnectedBeforeReturn));

        // Dispatcher rejecting Connected must skip enqueueing Disconnected.
        int disconnectedCallbackCalls = 0;
        await using var rejectServer = new DuneServer<EmptyApp>(
            EmptyApp.Instance,
            new PacketRegistry<EmptyApp>(),
            new RejectAllDispatcher(),
            new DuneServerOptions<EmptyApp>
            {
                BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
                OnPeerDisconnected = (_, _) => Interlocked.Increment(ref disconnectedCallbackCalls),
            });
        rejectServer.Start();

        await using var client2 = new DuneClient<EmptyApp>(EmptyApp.Instance, new PacketRegistry<EmptyApp>(), disp, new DuneClientOptions<EmptyApp>
        {
            RemoteEndPoint = rejectServer.BoundEndPoint!,
            Reconnect = new ReconnectPolicy { Enabled = false },
        });
        _ = await client2.ConnectAsync(ct);
        await Task.Delay(100, ct);
        Assert.Equal(0, Volatile.Read(ref disconnectedCallbackCalls));
    }

    [Fact]
    public async Task RequestCorrelator_InfiniteTimeout_NegativeTimeout_ThrowingCallbacks_And_ThrowingSerializer()
    {
        var ct = TestContext.Current.CancellationToken;
        var correlator = new RequestCorrelator(16);

        // Negative timeout (other than InfiniteTimeSpan == -1 ms) throws ArgumentOutOfRangeException.
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            correlator.TryRegisterValueTask<RespPkt>(TimeSpan.FromMilliseconds(-2), out _, out _, out _));

        // InfiniteTimeSpan never expires during SweepExpired.
        Assert.True(correlator.TryRegisterValueTask<RespPkt>(Timeout.InfiniteTimeSpan, out int infId, out PendingRequestNode<RespPkt>? infNode, out _));
        correlator.SweepExpired(Stopwatch.GetTimestamp() + (Stopwatch.Frequency * 10_000));
        Assert.Equal(1, correlator.PendingCount);
        correlator.FailRegistration(infId, infNode!, CorrelationFailure.Cancelled, UdpSendStatus.Closed);
        _ = await new ValueTask<CorrelationResult<RespPkt>>(infNode!, infNode!.Version);

        // Throwing callback in FailAll / SweepExpired must still settle all remaining entries.
        int settledCount = 0;
        Assert.True(correlator.TryRegisterCallback<RespPkt>(TimeSpan.Zero, _ =>
        {
            Interlocked.Increment(ref settledCount);
            throw new InvalidOperationException("cb-1");
        }, out _, out _, out _));
        Assert.True(correlator.TryRegisterCallback<RespPkt>(TimeSpan.Zero, _ =>
        {
            Interlocked.Increment(ref settledCount);
        }, out _, out _, out _));
        Assert.Throws<InvalidOperationException>(() => correlator.SweepExpired(Stopwatch.GetTimestamp() + Stopwatch.Frequency));
        Assert.Equal(2, settledCount);
        Assert.Equal(0, correlator.PendingCount);

        settledCount = 0;
        Assert.True(correlator.TryRegisterCallback<RespPkt>(Timeout.InfiniteTimeSpan, _ =>
        {
            Interlocked.Increment(ref settledCount);
            throw new InvalidOperationException("failall-1");
        }, out _, out _, out _));
        Assert.True(correlator.TryRegisterCallback<RespPkt>(Timeout.InfiniteTimeSpan, _ =>
        {
            Interlocked.Increment(ref settledCount);
            throw new InvalidOperationException("failall-2");
        }, out _, out _, out _));
        Assert.Throws<AggregateException>(() => correlator.FailAll(CorrelationFailure.ConnectionLost));
        Assert.Equal(2, settledCount);
        Assert.Equal(0, correlator.PendingCount);

        // Throwing serializer in SendRequestAsync and SendRequest must not leak pending entries or CTRs.
        await using var disp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        await using var server = new DuneServer<EmptyApp>(EmptyApp.Instance, new PacketRegistry<EmptyApp>(), disp, new DuneServerOptions<EmptyApp>
        {
            BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
        });
        server.Start();

        await using var client = new DuneClient<EmptyApp>(
            EmptyApp.Instance,
            new PacketRegistry<EmptyApp>().RegisterResponse<RespPkt>(),
            disp,
            new DuneClientOptions<EmptyApp>
            {
                RemoteEndPoint = server.BoundEndPoint!,
                MaxPendingRequestsPerPeer = 1,
                Reconnect = new ReconnectPolicy { Enabled = false },
            });
        Assert.True((await client.ConnectAsync(ct)).IsSuccess);

        using var cts = new CancellationTokenSource();
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            client.SendRequestAsync<ThrowWriteReq, RespPkt>(new ThrowWriteReq(), TimeSpan.FromSeconds(5), cancellationToken: cts.Token).AsTask());

        Assert.Throws<InvalidOperationException>(() =>
            client.SendRequest<ThrowWriteReq, RespPkt>(new ThrowWriteReq(), TimeSpan.FromSeconds(5), _ => { }));

        // MaxPendingRequestsPerPeer = 1; if either throw leaked an entry, this next send would fail with QueueFull!
        CorrelationResult<RespPkt> timeoutRes = await client.SendRequestAsync<ReqPkt, RespPkt>(
            new ReqPkt { Value = 1 },
            TimeSpan.FromMilliseconds(50),
            cancellationToken: ct);
        Assert.Equal(CorrelationFailure.TimedOut, timeoutRes.Failure);
    }

    [Fact]
    public async Task XorPacketCipher_ConcurrentDispose_IsRaceFree()
    {
        for (int iter = 0; iter < 100; iter++)
        {
            var cipher = new XorPacketCipher([0x11, 0x22, 0x33, 0x44]);
            Task enc = Task.Run(() =>
            {
                byte[] buf = new byte[32];
                for (int i = 0; i < 500; i++)
                {
                    cipher.TryEncryptInPlace(buf, 32, out _);
                }
            }, TestContext.Current.CancellationToken);

            Task dec = Task.Run(() =>
            {
                byte[] buf = new byte[32];
                for (int i = 0; i < 500; i++)
                {
                    cipher.TryDecryptInPlace(buf, out _);
                }
            }, TestContext.Current.CancellationToken);

            cipher.Dispose();
            await Task.WhenAll(enc, dec);
        }
    }

    [Fact]
    public async Task Broadcast_HonorsPeerDefaultDeliveryMode_And_BatchExceptionReportsSubPacketId()
    {
        var ct = TestContext.Current.CancellationToken;
        byte[] key = RandomNumberGenerator.GetBytes(32);
        byte[] salt = RandomNumberGenerator.GetBytes(12);
        int decryptDrops = 0;
        ushort reportedPacketId = 0;
        var exTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var srvPeerTcs = new TaskCompletionSource<DunePeer<EmptyApp>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var clientGotBroadcast = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        int receivedCount = 0;
        var encryptedModes = new ConcurrentQueue<UdpDeliveryMode>();
        var srvReg = new PacketRegistry<EmptyApp>()
            .Register<TagPacket>(static (ref TagPacket _, DunePeer<EmptyApp> _) => { })
            .Register<ThrowingBatchSubPacket>(static (ref ThrowingBatchSubPacket _, DunePeer<EmptyApp> _) =>
                throw new InvalidOperationException("sub-boom"));

        await using var disp = new ShardedWorkerDispatcher<EmptyApp>(
            workerCount: 1,
            onHandlerException: (_, packetId, _) =>
            {
                reportedPacketId = packetId;
                exTcs.TrySetResult();
            });

        await using var server = new DuneServer<EmptyApp>(EmptyApp.Instance, srvReg, disp, new DuneServerOptions<EmptyApp>
        {
            BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
            DefaultDeliveryMode = UdpDeliveryMode.Unreliable,
            CipherFactory = (_, role) => new ModeRecordingCipher(new DatagramAesGcmPacketCipher(key, salt, role), encryptedModes),
            OnPeerConnected = p => srvPeerTcs.TrySetResult(p),
        });
        server.Start();

        var cliReg = new PacketRegistry<EmptyApp>()
            .Register<EchoPacket>((ref EchoPacket _, DunePeer<EmptyApp> _) =>
            {
                if (Interlocked.Increment(ref receivedCount) == 2)
                {
                    clientGotBroadcast.TrySetResult();
                }
            });

        await using var client = new DuneClient<EmptyApp>(EmptyApp.Instance, cliReg, disp, new DuneClientOptions<EmptyApp>
        {
            RemoteEndPoint = server.BoundEndPoint!,
            DefaultDeliveryMode = UdpDeliveryMode.Unreliable,
            CipherFactory = (_, role) => new DatagramAesGcmPacketCipher(key, salt, role),
            Reconnect = new ReconnectPolicy { Enabled = false },
            OnPacketDropped = d =>
            {
                if (d.Reason == PacketDropReason.DecryptFailed)
                {
                    Interlocked.Increment(ref decryptDrops);
                }
            },
        });
        Assert.True((await client.ConnectAsync(ct)).IsSuccess);
        DunePeer<EmptyApp> srvPeer = await srvPeerTcs.Task.WaitAsync(TimeSpan.FromSeconds(3), ct);

        // Broadcast via PeerSession and PeerTable with omitted deliveryMode (null) must honor peer's DefaultDeliveryMode (Unreliable).
        PeerSession<EmptyApp> room = server.Sessions.JoinSession(srvPeer, "unrel-room");
        var (roomSent, _) = room.Broadcast(new EchoPacket { Seq = 1 });
        Assert.Equal(1, roomSent);
        var (tableSent, _) = server.Peers.Broadcast(new EchoPacket { Seq = 2 });
        Assert.Equal(1, tableSent);
        await clientGotBroadcast.Task.WaitAsync(TimeSpan.FromSeconds(3), ct);
        Assert.Equal([UdpDeliveryMode.Unreliable, UdpDeliveryMode.Unreliable], encryptedModes.ToArray());
        Assert.Equal(0, Volatile.Read(ref decryptDrops));

        // Batched handler exception MUST report ThrowingBatchSubPacket.PacketId, NOT BatchPacketId (0xFFFF).
        Assert.Equal(UdpSendStatus.Sent, client.SendBatch(64, static (ref PacketBatchWriter b) =>
            b.TryAdd(new TagPacket { Seq = 1 }) &&
            b.TryAdd(new ThrowingBatchSubPacket())));

        await exTcs.Task.WaitAsync(TimeSpan.FromSeconds(3), ct);
        Assert.Equal(ThrowingBatchSubPacket.PacketId, reportedPacketId);
    }

    private static void SendRawEncrypted(
        Socket raw,
        EndPoint target,
        ulong sid,
        uint wireSeq,
        UdpDeliveryMode mode,
        int payloadSeq,
        DatagramAesGcmPacketCipher cipher)
    {
        byte[] buf = new byte[13 + 6 + DatagramAesGcmPacketCipher.TotalOverheadBytes];
        buf[0] = mode == UdpDeliveryMode.Unreliable ? (byte)0x05 : (byte)0x06;
        BinaryPrimitives.WriteUInt64LittleEndian(buf.AsSpan(1), sid);
        BinaryPrimitives.WriteUInt32LittleEndian(buf.AsSpan(9), wireSeq);
        BinaryPrimitives.WriteUInt16LittleEndian(buf.AsSpan(13), TagPacket.PacketId);
        BinaryPrimitives.WriteInt32LittleEndian(buf.AsSpan(15), payloadSeq);
        Assert.True(cipher.TryEncryptInPlace(buf.AsSpan(13), 6, mode, out int clen));
        Assert.Equal(6 + DatagramAesGcmPacketCipher.TotalOverheadBytes, clen);
        raw.SendTo(buf, target);
    }

    private static async Task WaitUntilAsync(Func<bool> condition, int timeoutMs = 3_000)
    {
        long deadline = Environment.TickCount64 + timeoutMs;
        while (!condition())
        {
            if (Environment.TickCount64 - deadline >= 0)
            {
                Assert.Fail("Condition timed out.");
            }

            await Task.Delay(5);
        }
    }
}
