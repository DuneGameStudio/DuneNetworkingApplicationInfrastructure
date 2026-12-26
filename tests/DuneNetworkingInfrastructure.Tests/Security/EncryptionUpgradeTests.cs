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

namespace DuneNetworkingInfrastructure.Tests.Security;

public sealed class EncryptionUpgradeTests
{
    private sealed class KeyApp
    {
        public byte[] SharedKey = RandomNumberGenerator.GetBytes(32);
        public byte[] SharedSalt = RandomNumberGenerator.GetBytes(12);
    }

    private struct HandshakeRequest : ICorrelatedPacket<HandshakeRequest, KeyApp>
    {
        public static ushort PacketId => 0x0010;
        public int CorrelationId { get; set; }
        public int ClientNonce;

        public int GetMaxByteCount() => 4;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt32(ClientNonce);

        public static bool TryRead(ref PacketReader reader, out HandshakeRequest packet)
        {
            packet = default;
            return reader.TryReadInt32(out packet.ClientNonce);
        }

        public void Execute(DunePeer<KeyApp> peer)
        {
            var serverCipher = new DatagramAesGcmPacketCipher(peer.App.SharedKey, peer.App.SharedSalt, CipherEndpointRole.Server);
            UdpSendStatus status = peer.ReplyAndEnableEncryption(
                in this,
                new HandshakeResponse { AckNonce = ClientNonce + 1 },
                serverCipher);
            Assert.Equal(UdpSendStatus.Sent, status);
            Assert.True(peer.IsEncrypted);
        }
    }

    private struct HandshakeResponse : ICorrelatedPacketData<HandshakeResponse>
    {
        public static ushort PacketId => 0x0011;
        public int CorrelationId { get; set; }
        public int AckNonce;

        public int GetMaxByteCount() => 4;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt32(AckNonce);

        public static bool TryRead(ref PacketReader reader, out HandshakeResponse packet)
        {
            packet = default;
            return reader.TryReadInt32(out packet.AckNonce);
        }
    }

    private struct SecretEchoRequest : ICorrelatedPacket<SecretEchoRequest, KeyApp>
    {
        public static ushort PacketId => 0x0012;
        public int CorrelationId { get; set; }
        public string? Secret;

        public int GetMaxByteCount() => PacketWriter.GetMaxStringByteCount(Secret);
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteString(Secret);

        public static bool TryRead(ref PacketReader reader, out SecretEchoRequest packet)
        {
            packet = default;
            return reader.TryReadString(out packet.Secret);
        }

        public void Execute(DunePeer<KeyApp> peer)
        {
            Assert.True(peer.IsEncrypted);
            peer.Reply(in this, new SecretEchoResponse { Echo = $"enc:{Secret}" });
        }
    }

    private struct SecretEchoResponse : ICorrelatedPacketData<SecretEchoResponse>
    {
        public static ushort PacketId => 0x0013;
        public int CorrelationId { get; set; }
        public string? Echo;

        public int GetMaxByteCount() => PacketWriter.GetMaxStringByteCount(Echo);
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteString(Echo);

        public static bool TryRead(ref PacketReader reader, out SecretEchoResponse packet)
        {
            packet = default;
            return reader.TryReadString(out packet.Echo);
        }
    }

    [Fact]
    public async Task PlaintextHandshake_UpgradesToDatagramAesGcmMidSession_AndEncryptsSubsequentTraffic()
    {
        var sharedApp = new KeyApp();
        await using var serverDisp = new ShardedWorkerDispatcher<KeyApp>(workerCount: 2);
        var serverReg = new PacketRegistry<KeyApp>()
            .RegisterCorrelated<HandshakeRequest>()
            .RegisterCorrelated<SecretEchoRequest>();

        await using var server = new DuneServer<KeyApp>(
            sharedApp,
            serverReg,
            serverDisp,
            new DuneServerOptions<KeyApp>
            {
                BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
                Transport = new UdpNetworkHostOptions { MaxConnections = 8 },
            });
        server.Start();

        await using var clientDisp = new ShardedWorkerDispatcher<KeyApp>(workerCount: 1);
        var clientReg = new PacketRegistry<KeyApp>()
            .RegisterResponse<HandshakeResponse>()
            .RegisterResponse<SecretEchoResponse>();

        await using var client = new DuneClient<KeyApp>(
            sharedApp,
            clientReg,
            clientDisp,
            new DuneClientOptions<KeyApp>
            {
                RemoteEndPoint = server.BoundEndPoint!,
                Reconnect = new ReconnectPolicy { Enabled = false },
            });

        Assert.True((await client.ConnectAsync(TestContext.Current.CancellationToken)).IsSuccess);
        Assert.False(client.Peer!.IsEncrypted);

        CorrelationResult<HandshakeResponse> hs = await client.SendRequestAsync<HandshakeRequest, HandshakeResponse>(
            new HandshakeRequest { ClientNonce = 41 },
            TimeSpan.FromSeconds(5),
            cancellationToken: TestContext.Current.CancellationToken);

        Assert.True(hs.IsSuccess);
        Assert.Equal(42, hs.Response.AckNonce);

        var clientCipher = new DatagramAesGcmPacketCipher(sharedApp.SharedKey, sharedApp.SharedSalt, CipherEndpointRole.Client);
        Assert.True(client.Peer.EnableEncryption(clientCipher));
        Assert.True(client.Peer.IsEncrypted);

        for (int i = 0; i < 20; i++)
        {
            CorrelationResult<SecretEchoResponse> res = await client.SendRequestAsync<SecretEchoRequest, SecretEchoResponse>(
                new SecretEchoRequest { Secret = $"msg-{i}" },
                TimeSpan.FromSeconds(5),
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.True(res.IsSuccess);
            Assert.Equal($"enc:msg-{i}", res.Response.Echo);
        }

        await client.DisconnectAsync();
        await server.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task CorruptEncryptedDatagram_ReportsDecryptFailedAndDisconnects()
    {
        byte[] key = RandomNumberGenerator.GetBytes(32);
        byte[] salt = RandomNumberGenerator.GetBytes(12);
        var drops = new ConcurrentBag<PacketDropInfo>();
        var disconnected = new TaskCompletionSource<UdpDisconnectReason>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var serverDisp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        await using var server = new DuneServer<EmptyApp>(
            EmptyApp.Instance,
            new PacketRegistry<EmptyApp>(),
            serverDisp,
            new DuneServerOptions<EmptyApp>
            {
                BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
                Transport = new UdpNetworkHostOptions { MaxConnections = 4, RequireHandshakeCookie = false },
                CipherFactory = (_, role) => new DatagramAesGcmPacketCipher(key, salt, role),
                DisconnectOnInvalidInbound = true,
                DisconnectOnDecryptFailed = true,
                OnPacketDropped = drops.Add,
                OnPeerDisconnected = (_, reason) => disconnected.TrySetResult(reason),
            });
        server.Start();

        using var raw = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        raw.ReceiveTimeout = 2_000;
        raw.Bind(new IPEndPoint(IPAddress.Loopback, 0));

        ulong sessionId = PerformOneRttHandshake(raw, server.BoundEndPoint!);

        // Send a 28-byte garbage UDP payload that cannot pass DatagramAesGcmPacketCipher verification.
        byte[] badDatagram = new byte[13 + 28];
        badDatagram[0] = 0x06; // DataSequenced
        BinaryPrimitives.WriteUInt64LittleEndian(badDatagram.AsSpan(1), sessionId);
        BinaryPrimitives.WriteUInt32LittleEndian(badDatagram.AsSpan(9), 1);
        RandomNumberGenerator.Fill(badDatagram.AsSpan(13));
        raw.SendTo(badDatagram, server.BoundEndPoint!);

        UdpDisconnectReason reason = await disconnected.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        Assert.Equal(UdpDisconnectReason.ProtocolError, reason);
        Assert.Contains(drops, d => d.Direction == PacketDirection.Inbound && d.Reason == PacketDropReason.DecryptFailed);

        await server.StopAsync(TestContext.Current.CancellationToken);
    }

    private struct PushNoticePacket : IPacketData<PushNoticePacket>
    {
        public static ushort PacketId => 0x0014;
        public int Seq;
        public int GetMaxByteCount() => 4;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt32(Seq);
        public static bool TryRead(ref PacketReader reader, out PushNoticePacket packet)
        {
            packet = default;
            return reader.TryReadInt32(out packet.Seq);
        }
    }

    [Fact]
    public async Task ConcurrentSends_During_ReplyAndEnableEncryption_NeverLeakPlaintextAfterUpgradeOnWire()
    {
        var sharedApp = new KeyApp();
        var serverPeerTcs = new TaskCompletionSource<DunePeer<KeyApp>>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var serverDisp = new ShardedWorkerDispatcher<KeyApp>(workerCount: 2);
        var serverReg = new PacketRegistry<KeyApp>()
            .RegisterCorrelated<HandshakeRequest>();

        await using var server = new DuneServer<KeyApp>(
            sharedApp,
            serverReg,
            serverDisp,
            new DuneServerOptions<KeyApp>
            {
                BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
                Transport = new UdpNetworkHostOptions { MaxConnections = 8, RequireHandshakeCookie = false },
                OnPeerConnected = p => serverPeerTcs.TrySetResult(p),
            });
        server.Start();

        using var raw = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        raw.ReceiveBufferSize = 4 * 1024 * 1024;
        raw.ReceiveTimeout = 500;
        raw.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        ulong sessionId = PerformOneRttHandshake(raw, server.BoundEndPoint!);

        DunePeer<KeyApp> serverPeer = await serverPeerTcs.Task.WaitAsync(TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);

        // Start 4 threads hammering serverPeer.Send concurrently across the exact ReplyAndEnableEncryption transition.
        using var stopHammer = new CancellationTokenSource();
        Task[] hammers = Enumerable.Range(0, 4).Select(t => Task.Run(() =>
        {
            int seq = 0;
            while (!stopHammer.IsCancellationRequested)
            {
                serverPeer.Send(new PushNoticePacket { Seq = (t * 100_000) + (++seq) });
                Thread.Yield();
            }
        }, CancellationToken.None)).ToArray();

        // Collect raw wire datagrams continuously while sending the correlated HandshakeRequest.
        var wireFrames = new List<(uint Seq, byte[] Payload)>(4_096);
        int hsObserved = 0;
        int afterHsCount = 0;
        Task reader = Task.Run(() =>
        {
            byte[] buf = new byte[256];
            EndPoint from = new IPEndPoint(IPAddress.Any, 0);
            long deadline = Environment.TickCount64 + 3_000;
            while (Environment.TickCount64 - deadline < 0)
            {
                try
                {
                    int len = raw.ReceiveFrom(buf, ref from);
                    if (len > 13 && buf[0] == 0x06)
                    {
                        uint seq = BinaryPrimitives.ReadUInt32LittleEndian(buf.AsSpan(9));
                        byte[] payload = buf.AsSpan(13, len - 13).ToArray();
                        wireFrames.Add((seq, payload));

                        if (payload.Length == 10 &&
                            BinaryPrimitives.ReadUInt16LittleEndian(payload) == HandshakeResponse.PacketId)
                        {
                            Volatile.Write(ref hsObserved, 1);
                        }
                        else if (Volatile.Read(ref hsObserved) != 0 && ++afterHsCount >= 200)
                        {
                            break;
                        }
                    }
                }
                catch (SocketException)
                {
                    if (Volatile.Read(ref hsObserved) != 0)
                    {
                        break;
                    }
                }
            }
        }, CancellationToken.None);

        await Task.Delay(15, TestContext.Current.CancellationToken);

        // Send plaintext correlated HandshakeRequest (PacketId=0x0010, CorrelationId=1, ClientNonce=77).
        byte[] hsReq = new byte[13 + 10];
        hsReq[0] = 0x06; // DataSequenced
        BinaryPrimitives.WriteUInt64LittleEndian(hsReq.AsSpan(1), sessionId);
        BinaryPrimitives.WriteUInt32LittleEndian(hsReq.AsSpan(9), 1U);
        BinaryPrimitives.WriteUInt16LittleEndian(hsReq.AsSpan(13), HandshakeRequest.PacketId);
        BinaryPrimitives.WriteInt32LittleEndian(hsReq.AsSpan(15), 1);
        BinaryPrimitives.WriteInt32LittleEndian(hsReq.AsSpan(19), 77);
        raw.SendTo(hsReq, server.BoundEndPoint!);

        await reader;
        await stopHammer.CancelAsync();
        await Task.WhenAll(hammers);

        wireFrames.Sort(static (a, b) => a.Seq.CompareTo(b.Seq));

        int hsIdx = wireFrames.FindIndex(static f =>
            f.Payload.Length == 10 &&
            BinaryPrimitives.ReadUInt16LittleEndian(f.Payload) == HandshakeResponse.PacketId);

        Assert.True(hsIdx >= 0, $"HandshakeResponse not found in {wireFrames.Count} captured wire frames.");
        uint hsSeq = wireFrames[hsIdx].Seq;
        Assert.Equal(78, BinaryPrimitives.ReadInt32LittleEndian(wireFrames[hsIdx].Payload.AsSpan(6)));

        using var clientCipher = new DatagramAesGcmPacketCipher(sharedApp.SharedKey, sharedApp.SharedSalt, CipherEndpointRole.Client);
        int plaintextBefore = 0;
        int encryptedAfter = 0;

        for (int i = 0; i < wireFrames.Count; i++)
        {
            (uint seq, byte[] payload) = wireFrames[i];
            if (seq < hsSeq)
            {
                // Every packet sent before HandshakeResponse MUST be valid 6-byte plaintext PushNoticePacket.
                Assert.Equal(6, payload.Length);
                Assert.Equal(PushNoticePacket.PacketId, BinaryPrimitives.ReadUInt16LittleEndian(payload));
                plaintextBefore++;
            }
            else if (seq > hsSeq)
            {
                // Every packet sent after HandshakeResponse MUST be valid encrypted PushNoticePacket (0 plaintext leaks!).
                Assert.Equal(6 + DatagramAesGcmPacketCipher.TotalOverheadBytes, payload.Length);
                Assert.True(clientCipher.TryDecryptInPlace(payload, out int plainLen));
                Assert.Equal(6, plainLen);
                Assert.Equal(PushNoticePacket.PacketId, BinaryPrimitives.ReadUInt16LittleEndian(payload));
                encryptedAfter++;
            }
        }

        Assert.True(encryptedAfter > 0, $"Expected encrypted frames after upgrade (before={plaintextBefore}, after={encryptedAfter}).");
        await server.StopAsync(TestContext.Current.CancellationToken);
    }

    internal static ulong PerformOneRttHandshake(Socket raw, EndPoint target)
    {
        byte[] hello = new byte[128];
        hello[0] = 0x01; // Hello
        BinaryPrimitives.WriteUInt64LittleEndian(hello.AsSpan(13), 42UL);
        hello[21] = 0x01; // ProtocolVersion
        BinaryPrimitives.WriteUInt16LittleEndian(hello.AsSpan(22), 1_187);
        raw.SendTo(hello, target);

        byte[] acc = new byte[64];
        EndPoint from = new IPEndPoint(IPAddress.Any, 0);
        int len = raw.ReceiveFrom(acc, ref from);
        Assert.Equal(23, len);
        Assert.Equal(0x04, acc[0]); // Accept
        return BinaryPrimitives.ReadUInt64LittleEndian(acc.AsSpan(1));
    }
}
