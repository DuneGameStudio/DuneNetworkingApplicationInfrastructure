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

namespace DuneNetworkingInfrastructure.Tests.Runtime;

public sealed class UdpEdgeCaseTests
{
    private struct TagMsg : IPacketData<TagMsg>
    {
        public static ushort PacketId => 0x0060;
        public int Seq;
        public int GetMaxByteCount() => 4;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt32(Seq);
        public static bool TryRead(ref PacketReader reader, out TagMsg packet)
        {
            packet = default;
            return reader.TryReadInt32(out packet.Seq);
        }
    }

    private struct BlobMsg : IPacketData<BlobMsg>
    {
        public static ushort PacketId => 0x0061;
        public int Length;
        public int GetMaxByteCount() => Length;
        public bool TryWrite(ref PacketWriter writer)
        {
            if (writer.Remaining < Length)
            {
                return false;
            }

            for (int i = 0; i < Length; i++)
            {
                if (!writer.TryWriteByte((byte)(i & 0xFF)))
                {
                    return false;
                }
            }

            return true;
        }

        public static bool TryRead(ref PacketReader reader, out BlobMsg packet)
        {
            packet = new BlobMsg { Length = reader.Remaining };
            return true;
        }
    }

    private struct TooBigResp : ICorrelatedPacketData<TooBigResp>
    {
        public static ushort PacketId => 0x0062;
        public int CorrelationId { get; set; }
        public int Size;
        public int GetMaxByteCount() => Size;
        public bool TryWrite(ref PacketWriter writer)
        {
            for (int i = 0; i < Size; i++)
            {
                if (!writer.TryWriteByte(0xAB))
                {
                    return false;
                }
            }

            return true;
        }

        public static bool TryRead(ref PacketReader reader, out TooBigResp packet)
        {
            packet = new TooBigResp { Size = reader.Remaining };
            return true;
        }
    }

    private struct SimpleReq : ICorrelatedPacketData<SimpleReq>
    {
        public static ushort PacketId => 0x0063;
        public int CorrelationId { get; set; }
        public int Value;
        public int GetMaxByteCount() => 4;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt32(Value);
        public static bool TryRead(ref PacketReader reader, out SimpleReq packet)
        {
            packet = default;
            return reader.TryReadInt32(out packet.Value);
        }
    }

    private struct SimpleResp : ICorrelatedPacketData<SimpleResp>
    {
        public static ushort PacketId => 0x0064;
        public int CorrelationId { get; set; }
        public int Value;
        public int GetMaxByteCount() => 4;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt32(Value);
        public static bool TryRead(ref PacketReader reader, out SimpleResp packet)
        {
            packet = default;
            return reader.TryReadInt32(out packet.Value);
        }
    }

    private sealed class RejectDisconnectDispatcher : IPacketDispatcher<EmptyApp>
    {
        public bool TryEnqueue(NetworkWorkItem<EmptyApp> item)
        {
            if (item.Kind == NetworkWorkKind.Disconnected)
            {
                return false;
            }

            item.Execute();
            return true;
        }
    }

    [Fact]
    public async Task DisconnectOnInvalidInboundFalse_Survives_Spoofed_Corrupt_Encrypted_Datagrams()
    {
        var ct = TestContext.Current.CancellationToken;
        byte[] key = RandomNumberGenerator.GetBytes(32);
        byte[] salt = RandomNumberGenerator.GetBytes(12);
        int decryptDrops = 0;
        var validReceived = new ConcurrentQueue<int>();

        var srvReg = new PacketRegistry<EmptyApp>()
            .Register<TagMsg>((ref TagMsg msg, DunePeer<EmptyApp> _) => validReceived.Enqueue(msg.Seq));

        await using var disp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 2);
        await using var server = new DuneServer<EmptyApp>(
            EmptyApp.Instance,
            srvReg,
            disp,
            new DuneServerOptions<EmptyApp>
            {
                BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
                Transport = new UdpNetworkHostOptions { MaxConnections = 4, RequireHandshakeCookie = false, AllowAddressMigration = true },
                CipherFactory = (_, role) => new DatagramAesGcmPacketCipher(key, salt, role),
                DisconnectOnInvalidInbound = false,
                OnPacketDropped = d =>
                {
                    if (d.Reason == PacketDropReason.DecryptFailed)
                    {
                        Interlocked.Increment(ref decryptDrops);
                    }
                },
            });
        server.Start();

        using var raw = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        raw.ReceiveTimeout = 1_000;
        raw.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        ulong sid = Security.EncryptionUpgradeTests.PerformOneRttHandshake(raw, server.BoundEndPoint!);

        using var cliCipher = new DatagramAesGcmPacketCipher(key, salt, CipherEndpointRole.Client);

        // 1. Valid encrypted packet #1.
        SendEncryptedTag(raw, server.BoundEndPoint!, sid, 1, 100, cliCipher);

        // 2. Inject 10 corrupt/forged encrypted packets (must NOT disconnect or poison replay window!).
        for (uint seq = 2; seq <= 11; seq++)
        {
            byte[] bad = new byte[13 + 30];
            bad[0] = 0x06;
            BinaryPrimitives.WriteUInt64LittleEndian(bad.AsSpan(1), sid);
            BinaryPrimitives.WriteUInt32LittleEndian(bad.AsSpan(9), seq);
            RandomNumberGenerator.Fill(bad.AsSpan(13));
            raw.SendTo(bad, server.BoundEndPoint!);
        }

        // 3. Valid encrypted packet #2 still decrypts cleanly on the same surviving session!
        SendEncryptedTag(raw, server.BoundEndPoint!, sid, 12, 200, cliCipher);

        await WaitUntilAsync(() => validReceived.Count == 2 && Volatile.Read(ref decryptDrops) == 10);
        Assert.Equal(1, server.ActivePeerCount);
        Assert.Equal([100, 200], validReceived.ToArray());
        await server.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task Encrypted_DatagramAesGcm_Survives_Real_Loss_Reorder_And_Duplication()
    {
        var ct = TestContext.Current.CancellationToken;
        byte[] key = RandomNumberGenerator.GetBytes(32);
        byte[] salt = RandomNumberGenerator.GetBytes(12);
        int decryptFailures = 0;
        var seen = new ConcurrentQueue<int>();

        var srvReg = new PacketRegistry<EmptyApp>()
            .Register<TagMsg>((ref TagMsg msg, DunePeer<EmptyApp> _) => seen.Enqueue(msg.Seq));

        await using var srvDisp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 2);
        await using var server = new DuneServer<EmptyApp>(
            EmptyApp.Instance,
            srvReg,
            srvDisp,
            new DuneServerOptions<EmptyApp>
            {
                BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
                CipherFactory = (_, role) => new DatagramAesGcmPacketCipher(key, salt, role),
                OnPacketDropped = d =>
                {
                    if (d.Reason == PacketDropReason.DecryptFailed)
                    {
                        Interlocked.Increment(ref decryptFailures);
                    }
                },
            });
        server.Start();

        await using var proxy = new WanProxy(server.BoundEndPoint!, loss: 0.15, reorder: 0.30, dup: 0.15, seed: 777);

        await using var cliDisp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        await using var client = new DuneClient<EmptyApp>(
            EmptyApp.Instance,
            new PacketRegistry<EmptyApp>(),
            cliDisp,
            new DuneClientOptions<EmptyApp>
            {
                RemoteEndPoint = proxy.EndPoint,
                Transport = new UdpNetworkHostOptions { HandshakeRetryInterval = TimeSpan.FromMilliseconds(50) },
                CipherFactory = (_, role) => new DatagramAesGcmPacketCipher(key, salt, role),
                Reconnect = new ReconnectPolicy { Enabled = false },
            });

        Assert.True((await client.ConnectAsync(ct)).IsSuccess);

        for (int i = 1; i <= 200; i++)
        {
            Assert.Equal(UdpSendStatus.Sent, client.Send(new TagMsg { Seq = i }, UdpDeliveryMode.Unreliable));
        }

        await Task.Delay(500, ct);
        int[] received = seen.ToArray();
        Assert.Equal(0, Volatile.Read(ref decryptFailures));
        Assert.True(client.IsConnected);
        Assert.True(received.Length >= 100, $"Expected >= 100 packets through 15% loss, got {received.Length}");
        Assert.Equal(received.Length, received.Distinct().Count());
    }

    [Fact]
    public async Task ReplyAndEnableEncryption_RollsBack_On_SendFailure_And_DoubleEnable_Throws()
    {
        var ct = TestContext.Current.CancellationToken;
        byte[] key = RandomNumberGenerator.GetBytes(32);
        byte[] salt = RandomNumberGenerator.GetBytes(12);
        bool failedRolledBack = false;
        bool doubleThrew = false;

        var srvReg = new PacketRegistry<EmptyApp>()
            .RegisterCorrelated<SimpleReq>((ref SimpleReq req, DunePeer<EmptyApp> peer) =>
            {
                if (req.Value == 1)
                {
                    var badCipher = new DatagramAesGcmPacketCipher(key, salt, CipherEndpointRole.Server);
                    // Size = 5,000 fails serialization inside MTU 1,187 -> MUST roll back cipher state!
                    UdpSendStatus st = peer.ReplyAndEnableEncryption(in req, new TooBigResp { Size = 5_000 }, badCipher);
                    failedRolledBack = st == UdpSendStatus.InvalidWriterLength && !peer.IsEncrypted;
                    badCipher.Dispose();
                    peer.Reply(in req, new SimpleResp { Value = -1 });
                }
                else
                {
                    var goodCipher = new DatagramAesGcmPacketCipher(key, salt, CipherEndpointRole.Server);
                    Assert.Equal(UdpSendStatus.Sent, peer.ReplyAndEnableEncryption(in req, new SimpleResp { Value = 42 }, goodCipher));
                    try
                    {
                        using var second = new DatagramAesGcmPacketCipher(key, salt, CipherEndpointRole.Server);
                        peer.EnableEncryption(second);
                    }
                    catch (InvalidOperationException)
                    {
                        doubleThrew = true;
                    }
                }
            });

        await using var disp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 2);
        await using var server = new DuneServer<EmptyApp>(EmptyApp.Instance, srvReg, disp, new DuneServerOptions<EmptyApp>
        {
            BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
        });
        server.Start();

        var cliReg = new PacketRegistry<EmptyApp>()
            .RegisterResponse<SimpleResp>()
            .RegisterResponse<TooBigResp>();
        await using var client = new DuneClient<EmptyApp>(EmptyApp.Instance, cliReg, disp, new DuneClientOptions<EmptyApp>
        {
            RemoteEndPoint = server.BoundEndPoint!,
            Reconnect = new ReconnectPolicy { Enabled = false },
        });
        Assert.True((await client.ConnectAsync(ct)).IsSuccess);

        CorrelationResult<SimpleResp> r1 = await client.SendRequestAsync<SimpleReq, SimpleResp>(new SimpleReq { Value = 1 }, TimeSpan.FromSeconds(3), cancellationToken: ct);
        Assert.True(r1.IsSuccess && r1.Response.Value == -1);
        Assert.True(failedRolledBack);

        CorrelationResult<SimpleResp> r2 = await client.SendRequestAsync<SimpleReq, SimpleResp>(new SimpleReq { Value = 2 }, TimeSpan.FromSeconds(3), cancellationToken: ct);
        Assert.True(r2.IsSuccess && r2.Response.Value == 42);
        Assert.True(doubleThrew);
    }

    [Fact]
    public async Task ServerClient_LifecycleGuards_Endpoints_ExcludeBroadcast_MtuBatch_And_CorrelationTimeout()
    {
        var ct = TestContext.Current.CancellationToken;
        int gotCount = 0;

        await using var disp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 2);
        var srvReg = new PacketRegistry<EmptyApp>()
            .Register<BlobMsg>((ref BlobMsg msg, DunePeer<EmptyApp> _) => Interlocked.Increment(ref gotCount))
            .Register<TagMsg>((ref TagMsg _, DunePeer<EmptyApp> _) => { });

        await using var server = new DuneServer<EmptyApp>(EmptyApp.Instance, srvReg, disp, new DuneServerOptions<EmptyApp>
        {
            BindEndPoint = new IPEndPoint(IPAddress.IPv6Any, 0),
            CorrelationSweepInterval = TimeSpan.FromMilliseconds(25),
        });
        server.Start();
        Assert.Throws<InvalidOperationException>(() => server.Start());
        Assert.True(server.IsRunning);

        var cliReg = new PacketRegistry<EmptyApp>()
            .Register<TagMsg>((ref TagMsg _, DunePeer<EmptyApp> _) => Interlocked.Increment(ref gotCount))
            .RegisterResponse<SimpleResp>();
        cliReg.Freeze();

        // Disconnected client guards.
        await using var cV4 = new DuneClient<EmptyApp>(EmptyApp.Instance, cliReg, disp, new DuneClientOptions<EmptyApp>
        {
            RemoteEndPoint = new DnsEndPoint("127.0.0.1", server.BoundEndPoint!.Port),
            CorrelationSweepInterval = TimeSpan.FromMilliseconds(25),
            Reconnect = new ReconnectPolicy { Enabled = false },
        });
        Assert.Equal(UdpSendStatus.Closed, cV4.Send(new TagMsg()));
        Assert.Equal(UdpSendStatus.Closed, cV4.SendBatch(64, static (ref PacketBatchWriter _) => true));
        CorrelationResult<SimpleResp> closedCorr = await cV4.SendRequestAsync<SimpleReq, SimpleResp>(new SimpleReq(), TimeSpan.FromSeconds(1), cancellationToken: ct);
        Assert.Equal(CorrelationFailure.ConnectionLost, closedCorr.Failure);

        await using var cV6 = new DuneClient<EmptyApp>(EmptyApp.Instance, cliReg, disp, new DuneClientOptions<EmptyApp>
        {
            RemoteEndPoint = new IPEndPoint(IPAddress.IPv6Loopback, server.BoundEndPoint.Port),
            Reconnect = new ReconnectPolicy { Enabled = false },
        });

        Assert.True((await cV4.ConnectAsync(ct)).IsSuccess);
        Assert.True((await cV6.ConnectAsync(ct)).IsSuccess);
        await WaitUntilAsync(() => server.ActivePeerCount == 2);

        // Broadcast excluding cV4 sends strictly to 1 peer.
        var (sent, failed) = server.Broadcast(new TagMsg { Seq = 7 }, exclude: cV4.Peer!.Handle, deliveryMode: UdpDeliveryMode.Unreliable);
        Assert.Equal(1, sent);
        Assert.Equal(0, failed);

        // Verify correlation sweep timer fires real timeout.
        CorrelationResult<SimpleResp> timedOut = await cV4.SendRequestAsync<SimpleReq, SimpleResp>(
            new SimpleReq { Value = 1 },
            TimeSpan.FromMilliseconds(80),
            cancellationToken: ct);
        Assert.Equal(CorrelationFailure.TimedOut, timedOut.Failure);

        // Verify exact max plaintext batch fit inside 1,187 B MTU (4 B batch header + 2 B sublen + 2 B subId + 1,179 B body = 1,187 B).
        Assert.Equal(UdpSendStatus.Sent, cV4.SendBatch(1_183, static (ref PacketBatchWriter b) =>
            b.TryAdd(new BlobMsg { Length = 1_179 })));

        // Verify idempotent StopAsync.
        await server.StopAsync(TestContext.Current.CancellationToken);
        await server.StopAsync(TestContext.Current.CancellationToken);
        Assert.False(server.IsRunning);
        Assert.True(gotCount >= 1);
    }

    [Fact]
    public async Task RejectingDisconnectDispatcher_Still_FailsPendingCorrelations_And_ConcurrentEncryptedSends_Pass()
    {
        var ct = TestContext.Current.CancellationToken;
        byte[] key = RandomNumberGenerator.GetBytes(32);
        byte[] salt = RandomNumberGenerator.GetBytes(12);
        int serverReceived = 0;
        int decryptDrops = 0;

        var srvReg = new PacketRegistry<EmptyApp>()
            .Register<TagMsg>((ref TagMsg _, DunePeer<EmptyApp> _) => Interlocked.Increment(ref serverReceived));

        await using var srvDisp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 2);
        await using var server = new DuneServer<EmptyApp>(EmptyApp.Instance, srvReg, srvDisp, new DuneServerOptions<EmptyApp>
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

        await using var client = new DuneClient<EmptyApp>(
            EmptyApp.Instance,
            new PacketRegistry<EmptyApp>().RegisterResponse<SimpleResp>(),
            new RejectDisconnectDispatcher(),
            new DuneClientOptions<EmptyApp>
            {
                RemoteEndPoint = server.BoundEndPoint!,
                CipherFactory = (_, role) => new DatagramAesGcmPacketCipher(key, salt, role),
                Reconnect = new ReconnectPolicy { Enabled = false },
            });

        Assert.True((await client.ConnectAsync(ct)).IsSuccess);

        // 8 threads hammering encrypted peer.Send concurrently (tests _encryptLock + _sendOrderLock).
        DunePeer<EmptyApp> peer = client.Peer!;
        Task[] senders = Enumerable.Range(0, 8).Select(t => Task.Run(() =>
        {
            for (int i = 0; i < 100; i++)
            {
                Assert.Equal(UdpSendStatus.Sent, peer.Send(new TagMsg { Seq = t * 1_000 + i }));
            }
        }, ct)).ToArray();
        await Task.WhenAll(senders);
        await WaitUntilAsync(() => Volatile.Read(ref serverReceived) == 800, timeoutMs: 5_000);
        Assert.Equal(0, Volatile.Read(ref decryptDrops));

        // Server shutdown while dispatcher rejects Disconnected item MUST still fail pending correlation with ConnectionLost!
        ValueTask<CorrelationResult<SimpleResp>> pending = client.SendRequestAsync<SimpleReq, SimpleResp>(
            new SimpleReq { Value = 5 },
            TimeSpan.FromSeconds(10),
            cancellationToken: ct);
        await server.StopAsync(TestContext.Current.CancellationToken);

        CorrelationResult<SimpleResp> res = await pending;
        Assert.Equal(CorrelationFailure.ConnectionLost, res.Failure);
    }

    private static void SendEncryptedTag(Socket raw, EndPoint target, ulong sid, uint wireSeq, int payloadSeq, DatagramAesGcmPacketCipher cipher)
    {
        byte[] buf = new byte[13 + 6 + DatagramAesGcmPacketCipher.TotalOverheadBytes];
        buf[0] = 0x06;
        BinaryPrimitives.WriteUInt64LittleEndian(buf.AsSpan(1), sid);
        BinaryPrimitives.WriteUInt32LittleEndian(buf.AsSpan(9), wireSeq);
        BinaryPrimitives.WriteUInt16LittleEndian(buf.AsSpan(13), TagMsg.PacketId);
        BinaryPrimitives.WriteInt32LittleEndian(buf.AsSpan(15), payloadSeq);
        Assert.True(cipher.TryEncryptInPlace(buf.AsSpan(13), 6, out int clen));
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

    private sealed class WanProxy : IAsyncDisposable
    {
        private readonly Socket _sock;
        private readonly IPEndPoint _serverEp;
        private readonly CancellationTokenSource _cts = new();
        private readonly Task _loop;
        private readonly Random _rng;
        private readonly double _loss;
        private readonly double _reorder;
        private readonly double _dup;
        private IPEndPoint? _clientEp;

        public WanProxy(IPEndPoint serverEp, double loss, double reorder, double dup, int seed)
        {
            _serverEp = serverEp;
            _loss = loss;
            _reorder = reorder;
            _dup = dup;
            _rng = new Random(seed);
            _sock = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
            _sock.Bind(new IPEndPoint(IPAddress.Loopback, 0));
            EndPoint = (IPEndPoint)_sock.LocalEndPoint!;
            _loop = Task.Run(RunAsync, CancellationToken.None);
        }

        public IPEndPoint EndPoint { get; }

        private async Task RunAsync()
        {
            byte[] buf = new byte[2_048];
            EndPoint remote = new IPEndPoint(IPAddress.Any, 0);

            while (!_cts.IsCancellationRequested)
            {
                SocketReceiveFromResult res;
                try
                {
                    res = await _sock.ReceiveFromAsync(buf, SocketFlags.None, remote, _cts.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException) { break; }
                catch (ObjectDisposedException) { break; }

                var sender = (IPEndPoint)res.RemoteEndPoint;
                bool fromServer = sender.Equals(_serverEp);
                if (!fromServer)
                {
                    _clientEp = sender;
                }

                IPEndPoint? dest = fromServer ? _clientEp : _serverEp;
                if (dest is null)
                {
                    continue;
                }

                byte[] pkt = buf.AsSpan(0, res.ReceivedBytes).ToArray();
                bool isCtrl = pkt.Length > 0 && pkt[0] is 0x01 or 0x02 or 0x03 or 0x04;
                if (isCtrl)
                {
                    _sock.SendTo(pkt, dest);
                    continue;
                }

                if (_rng.NextDouble() < _loss)
                {
                    continue;
                }

                int copies = _rng.NextDouble() < _dup ? 2 : 1;
                for (int c = 0; c < copies; c++)
                {
                    if (c > 0 || _rng.NextDouble() < _reorder)
                    {
                        int ms = _rng.Next(5, 25);
                        _ = Task.Run(async () =>
                        {
                            try
                            {
                                await Task.Delay(ms, _cts.Token).ConfigureAwait(false);
                                _sock.SendTo(pkt, dest);
                            }
                            catch (OperationCanceledException) { }
                            catch (ObjectDisposedException) { }
                        }, CancellationToken.None);
                    }
                    else
                    {
                        _sock.SendTo(pkt, dest);
                    }
                }
            }
        }

        public async ValueTask DisposeAsync()
        {
            await _cts.CancelAsync().ConfigureAwait(false);
            _sock.Dispose();
            await _loop.ConfigureAwait(false);
            _cts.Dispose();
        }
    }
}
