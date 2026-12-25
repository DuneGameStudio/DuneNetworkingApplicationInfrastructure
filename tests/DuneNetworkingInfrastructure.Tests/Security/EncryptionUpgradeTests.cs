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
            var serverCipher = new AesGcmPacketCipher(peer.App.SharedKey, peer.App.SharedSalt, CipherEndpointRole.Server);
            SendStatus status = peer.ReplyAndEnableEncryption(
                in this,
                new HandshakeResponse { AckNonce = ClientNonce + 1 },
                serverCipher);
            Assert.Equal(SendStatus.Queued, status);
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
    public async Task PlaintextHandshake_UpgradesToAesGcmMidConnection_AndEncryptsSubsequentTraffic()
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
                Transport = new NetworkHostOptions { MaxConnections = 8 },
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

        // Step 1: Plaintext handshake request/response.
        CorrelationResult<HandshakeResponse> hs = await client.SendRequestAsync<HandshakeRequest, HandshakeResponse>(
            new HandshakeRequest { ClientNonce = 41 },
            TimeSpan.FromSeconds(5),
            TestContext.Current.CancellationToken);

        Assert.True(hs.IsSuccess);
        Assert.Equal(42, hs.Response.AckNonce);

        // Step 2: Client activates matching AesGcmPacketCipher.
        var clientCipher = new AesGcmPacketCipher(sharedApp.SharedKey, sharedApp.SharedSalt, CipherEndpointRole.Client);
        Assert.True(client.Peer.EnableEncryption(clientCipher));
        Assert.True(client.Peer.IsEncrypted);

        // Step 3: Encrypted traffic flows cleanly in both directions.
        for (int i = 0; i < 20; i++)
        {
            CorrelationResult<SecretEchoResponse> res = await client.SendRequestAsync<SecretEchoRequest, SecretEchoResponse>(
                new SecretEchoRequest { Secret = $"msg-{i}" },
                TimeSpan.FromSeconds(5),
                TestContext.Current.CancellationToken);

            Assert.True(res.IsSuccess);
            Assert.Equal($"enc:msg-{i}", res.Response.Echo);
        }

        await client.DisconnectAsync();
        await server.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task CorruptEncryptedFrame_ReportsDecryptFailedAndAlwaysDisconnects()
    {
        byte[] key = RandomNumberGenerator.GetBytes(32);
        byte[] salt = RandomNumberGenerator.GetBytes(12);
        var drops = new ConcurrentBag<PacketDropInfo>();
        var disconnected = new TaskCompletionSource<DisconnectReason>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var serverDisp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        var serverReg = new PacketRegistry<EmptyApp>();

        await using var server = new DuneServer<EmptyApp>(
            EmptyApp.Instance,
            serverReg,
            serverDisp,
            new DuneServerOptions<EmptyApp>
            {
                BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
                Transport = new NetworkHostOptions { MaxConnections = 4 },
                CipherFactory = (_, role) => new AesGcmPacketCipher(key, salt, role),
                DisconnectOnInvalidInbound = false, // DecryptFailed MUST still disconnect to avoid nonce desync!
                OnPacketDropped = drops.Add,
                OnPeerDisconnected = (_, reason) => disconnected.TrySetResult(reason),
            });
        server.Start();

        using var rawClient = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        await rawClient.ConnectAsync(server.BoundEndPoint!, TestContext.Current.CancellationToken);

        // Send a 20-byte garbage frame that cannot pass AES-GCM authentication.
        byte[] badFrame = new byte[22];
        badFrame[0] = 20;
        badFrame[1] = 0;
        RandomNumberGenerator.Fill(badFrame.AsSpan(2));
        await rawClient.SendAsync(badFrame, SocketFlags.None, TestContext.Current.CancellationToken);

        DisconnectReason reason = await disconnected.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        Assert.Equal(DisconnectReason.ProtocolError, reason);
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
                Transport = new NetworkHostOptions { MaxConnections = 8, SendBufferBytes = 262_144 },
                OnPeerConnected = p => serverPeerTcs.TrySetResult(p),
            });
        server.Start();

        using var raw = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        await raw.ConnectAsync(server.BoundEndPoint!, TestContext.Current.CancellationToken);

        DunePeer<KeyApp> serverPeer = await serverPeerTcs.Task.WaitAsync(TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);

        // Hammer serverPeer.Send from 4 threads across the exact ReplyAndEnableEncryption transition!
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

        // Read every length-prefixed TCP frame in exact wire order until we capture HandshakeResponse + 200 encrypted frames.
        var wireFrames = new List<byte[]>(2_048);
        Task reader = Task.Run(async () =>
        {
            byte[] header = new byte[2];
            bool sawHandshake = false;
            int afterHs = 0;

            while (afterHs < 200)
            {
                if (!await ReadExactAsync(raw, header, TestContext.Current.CancellationToken))
                {
                    break;
                }

                int frameLen = BinaryPrimitives.ReadUInt16LittleEndian(header);
                byte[] payload = new byte[frameLen];
                if (!await ReadExactAsync(raw, payload, TestContext.Current.CancellationToken))
                {
                    break;
                }

                wireFrames.Add(payload);
                if (!sawHandshake &&
                    payload.Length == 10 &&
                    BinaryPrimitives.ReadUInt16LittleEndian(payload) == HandshakeResponse.PacketId)
                {
                    sawHandshake = true;
                }
                else if (sawHandshake)
                {
                    afterHs++;
                }
            }
        }, TestContext.Current.CancellationToken);

        await Task.Delay(15, TestContext.Current.CancellationToken);

        // Send 2-byte length-prefixed plaintext HandshakeRequest (PacketId=0x0010, CorrelationId=1, ClientNonce=77).
        byte[] hsReq = new byte[2 + 10];
        BinaryPrimitives.WriteUInt16LittleEndian(hsReq, 10);
        BinaryPrimitives.WriteUInt16LittleEndian(hsReq.AsSpan(2), HandshakeRequest.PacketId);
        BinaryPrimitives.WriteInt32LittleEndian(hsReq.AsSpan(4), 1);
        BinaryPrimitives.WriteInt32LittleEndian(hsReq.AsSpan(8), 77);
        await raw.SendAsync(hsReq, SocketFlags.None, TestContext.Current.CancellationToken);

        await reader.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        await stopHammer.CancelAsync();
        await Task.WhenAll(hammers);

        int hsIdx = wireFrames.FindIndex(static f =>
            f.Length == 10 &&
            BinaryPrimitives.ReadUInt16LittleEndian(f) == HandshakeResponse.PacketId);

        Assert.True(hsIdx >= 0, $"HandshakeResponse not found in {wireFrames.Count} TCP frames.");
        Assert.Equal(78, BinaryPrimitives.ReadInt32LittleEndian(wireFrames[hsIdx].AsSpan(6)));

        using var clientCipher = new AesGcmPacketCipher(sharedApp.SharedKey, sharedApp.SharedSalt, CipherEndpointRole.Client);

        // Every frame BEFORE HandshakeResponse must be valid 6-byte plaintext PushNoticePacket.
        for (int i = 0; i < hsIdx; i++)
        {
            Assert.Equal(6, wireFrames[i].Length);
            Assert.Equal(PushNoticePacket.PacketId, BinaryPrimitives.ReadUInt16LittleEndian(wireFrames[i]));
        }

        // Every frame AFTER HandshakeResponse must decrypt strictly in sequence via AesGcmPacketCipher (0 plaintext leaks!).
        int encryptedAfter = 0;
        for (int i = hsIdx + 1; i < wireFrames.Count; i++)
        {
            byte[] payload = wireFrames[i];
            Assert.Equal(6 + AesGcmPacketCipher.TagSizeBytes, payload.Length);
            Assert.True(clientCipher.TryDecryptInPlace(payload, out int plainLen), $"Failed to decrypt frame #{i - hsIdx} after upgrade.");
            Assert.Equal(6, plainLen);
            Assert.Equal(PushNoticePacket.PacketId, BinaryPrimitives.ReadUInt16LittleEndian(payload));
            encryptedAfter++;
        }

        Assert.Equal(200, encryptedAfter);
        await server.StopAsync(TestContext.Current.CancellationToken);
    }

    private static async Task<bool> ReadExactAsync(Socket socket, byte[] buffer, CancellationToken ct)
    {
        int read = 0;
        while (read < buffer.Length)
        {
            int n = await socket.ReceiveAsync(buffer.AsMemory(read), SocketFlags.None, ct);
            if (n <= 0)
            {
                return false;
            }

            read += n;
        }

        return true;
    }
}
