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
}
