using System;
using System.Net;
using System.Net.Sockets;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneApplication.Pipeline;
using DunePresentation.Packet;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer.Interfaces;
using DuneTransport.BufferManager;
using Xunit;
using DuneClientApp = global::DuneClient.DuneClient;
using DuneClientPipelineApp = global::DuneClient.DuneClientPipeline;

namespace DuneServer.Tests
{
    // Exercises the full carrier flow over real loopback sockets after the correlation
    // removal: client sends a packet, the server's packet handler runs and answers via
    // EnqueueSerialize, and the client's pipeline delivers the answer to its handler.
    public class CarrierEndToEndTests
    {
        private sealed class PingPacket : IPacket
        {
            public const ushort Id = 0x0100;
            public byte[] Payload { get; set; } = new byte[4];
            public Segment Segment { get; set; }
            public int PacketSize { get; set; }
            public ushort PacketId => Id;
            public void WriteFieldsToBuffer(Span<byte> buffer, out int bytesWritten)
            {
                Payload.CopyTo(buffer);
                bytesWritten = Payload.Length;
            }
            public bool ReadFieldsFromBuffer(ReadOnlySpan<byte> buffer, int length)
            {
                if (length < Payload.Length) return false;
                buffer.Slice(0, Payload.Length).CopyTo(Payload);
                return true;
            }
        }

        private sealed class PongPacket : IPacket
        {
            public const ushort Id = 0x0101;
            public byte[] Payload { get; set; } = new byte[4];
            public Segment Segment { get; set; }
            public int PacketSize { get; set; }
            public ushort PacketId => Id;
            public void WriteFieldsToBuffer(Span<byte> buffer, out int bytesWritten)
            {
                Payload.CopyTo(buffer);
                bytesWritten = Payload.Length;
            }
            public bool ReadFieldsFromBuffer(ReadOnlySpan<byte> buffer, int length)
            {
                if (length < Payload.Length) return false;
                buffer.Slice(0, Payload.Length).CopyTo(Payload);
                return true;
            }
        }

        private sealed class EchoServer : DuneServer
        {
            public TaskCompletionSource<PingPacket> PingSeen { get; } =
                new TaskCompletionSource<PingPacket>(TaskCreationOptions.RunContinuationsAsynchronously);

            public int ConnectionsAccepted;

            public EchoServer(PacketRegistry registry) : base(registry) { }

            protected override void OnServerPeerConnected(IPeer peer)
            {
                System.Threading.Interlocked.Increment(ref ConnectionsAccepted);
                base.OnServerPeerConnected(peer);
            }

            protected override bool HandlePacket(Guid peerId, IPacket packet)
            {
                if (packet is PingPacket ping)
                {
                    PingSeen.TrySetResult(ping);
                    EnqueueResponse(peerId, new PongPacket { Payload = ping.Payload });
                    return true;
                }
                return false;
            }
        }

        private static int GetFreePort()
        {
            var probe = new TcpListener(IPAddress.Loopback, 0);
            probe.Start();
            var port = ((IPEndPoint)probe.LocalEndpoint).Port;
            probe.Stop();
            return port;
        }

        [Fact]
        public async Task RoundTrip_ClientPing_ServerHandlerEcho_ClientPipelineHandler()
        {
            var port = GetFreePort();

            var serverRegistry = new PacketRegistry();
            serverRegistry.RegisterHandler<PingPacket>(PingPacket.Id, null!, _ => _ => { });

            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var server = new EchoServer(serverRegistry);
            server.StartPipeline();
            Assert.True(server.TryStartListening("127.0.0.1", port, out var listenError),
                $"listen failed: {listenError}");

            var clientRegistry = new PacketRegistry();
            clientRegistry.RegisterHandler<PongPacket>(PongPacket.Id, null!, _ => _ => { });

            var pongReceived = new TaskCompletionSource<PongPacket>(TaskCreationOptions.RunContinuationsAsynchronously);
            var connected = new TaskCompletionSource<IManagedPeer>(TaskCreationOptions.RunContinuationsAsynchronously);

            var client = new DuneClientApp(clientRegistry);
            var pipeline = new DuneClientPipelineApp();
            pipeline.PacketHandler = p => { if (p is PongPacket pong) pongReceived.TrySetResult(pong); };
            client.Pipeline = pipeline;
            client.PeerConnected += peer => connected.TrySetResult(peer);

            var serverDrops = 0;
            var clientDrops = 0;
            server.Pipeline.PacketDropped += _ => System.Threading.Interlocked.Increment(ref serverDrops);
            pipeline.PacketDropped += _ => System.Threading.Interlocked.Increment(ref clientDrops);

            try
            {
                Assert.True(client.Connect("127.0.0.1", port));

                var peer = await connected.Task.WaitAsync(cts.Token);

                var managed = (DuneManagedPeer)peer;
                var ping = new PingPacket { Payload = new byte[] { 1, 2, 3, 4 } };
                var (segment, error) = managed.Peer.SerializeAndEncrypt(ping);
                Assert.NotNull(segment);
                Assert.True(managed.EnqueueSend(ping, segment!.Value, ping.PacketSize));

                // One-shot probe: on stall, dump the client send-state-machine internals
                // to identify where the first packet is swallowed.
                try { await server.PingSeen.Task.WaitAsync(TimeSpan.FromSeconds(8)); }
                catch (TimeoutException)
                {
                    var t = typeof(DuneManagedPeer);
                    string Field(string name) => t.GetField(name, System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)?.GetValue(managed)?.ToString() ?? "?";
                    Assert.Fail(
                        $"ping never reached HandlePacket. clientState={client.State} peerLive={managed.IsConnected} " +
                        $"serverConns={server.ConnectionsAccepted} serverDrops={serverDrops} clientDrops={clientDrops} " +
                        $"SendArmed={managed.Peer.Connection.Transport.SendArmed} " +
                        $"_sendState={Field("_sendState")} _retryCount={Field("_retryCount")} " +
                        $"_currentItem.segmentIndex={Field("_currentItem")}");
                }

                var serverSaw = await server.PingSeen.Task;
                Assert.Equal(new byte[] { 1, 2, 3, 4 }, serverSaw.Payload);

                var pong = await pongReceived.Task.WaitAsync(cts.Token);
                Assert.Equal(new byte[] { 1, 2, 3, 4 }, pong.Payload);

                // Stress: 30 sequential round-trips with a distinct payload each.
                // A mid-stream loss reproduces the swallowed-first-packet signature
                // and names the round where it happens.
                for (int round = 1; round <= 30; round++)
                {
                    var seq = (byte)round;
                    var pongRound = new TaskCompletionSource<PongPacket>(TaskCreationOptions.RunContinuationsAsynchronously);
                    pipeline.PacketHandler = p => { if (p is PongPacket pp2 && pp2.Payload[0] == seq) pongRound.TrySetResult(pp2); };

                    var pReq = new PingPacket { Payload = new byte[] { seq, seq, seq, seq } };
                    var (segR, _) = managed.Peer.SerializeAndEncrypt(pReq);
                    Assert.NotNull(segR);
                    Assert.True(managed.EnqueueSend(pReq, segR!.Value, pReq.PacketSize), $"round {round}: enqueue failed");

                    try
                    {
                        var pongR = await pongRound.Task.WaitAsync(TimeSpan.FromSeconds(8));
                        Assert.Equal(new byte[] { seq, seq, seq, seq }, pongR.Payload);
                    }
                    catch (TimeoutException)
                    {
                        var tt = typeof(DuneManagedPeer);
                        string F(string name) => tt.GetField(name, System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)?.GetValue(managed)?.ToString() ?? "?";
                        Assert.Fail($"round {round} lost. SendArmed={managed.Peer.Connection.Transport.SendArmed} " +
                            $"recvArmed={managed.Peer.Connection.Transport.ReceiveArmed} _sendState={F("_sendState")} " +
                            $"_retryCount={F("_retryCount")} clientDrops={clientDrops} serverDrops={serverDrops} " +
                            $"peerLive={managed.IsConnected} clientState={client.State}");
                    }
                }
            }
            finally
            {
                client.Disconnect();
                await client.DisposeAsync();
                server.Stop();
                await server.DisposeAsync();
            }
        }

        /// <summary>
        /// The property the whole library rests on: after real traffic in both directions
        /// and a real disconnect, every pooled segment is back in its pool. A slot lost
        /// anywhere in the stack — serialize, enqueue, send completion, deserialize, the
        /// drop paths, or teardown — shrinks a connection's buffers forever, and nothing
        /// else in a test suite would ever show it.
        /// </summary>
        [Fact]
        public async Task RoundTrip_LeavesEveryPooledSegmentFree()
        {
            var port = GetFreePort();

            var serverRegistry = new PacketRegistry();
            serverRegistry.RegisterHandler<PingPacket>(PingPacket.Id, null!, _ => _ => { });

            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var server = new EchoServer(serverRegistry);
            server.StartPipeline();
            Assert.True(server.TryStartListening("127.0.0.1", port, out var listenError), listenError.ToString());

            var clientRegistry = new PacketRegistry();
            clientRegistry.RegisterHandler<PongPacket>(PongPacket.Id, null!, _ => _ => { });

            var client = new DuneClientApp(clientRegistry);
            var pipeline = new DuneClientPipelineApp();
            var pongCount = 0;
            pipeline.PacketHandler = p => { if (p is PongPacket) Interlocked.Increment(ref pongCount); };
            client.Pipeline = pipeline;

            var connected = new TaskCompletionSource<IManagedPeer>(TaskCreationOptions.RunContinuationsAsynchronously);
            client.PeerConnected += peer => connected.TrySetResult(peer);

            var serverPeer = new TaskCompletionSource<DuneManagedPeer>(TaskCreationOptions.RunContinuationsAsynchronously);
            server.PeerManager.PeerConnected += p => serverPeer.TrySetResult((DuneManagedPeer)p);

            try
            {
                Assert.True(client.Connect("127.0.0.1", port));
                var managed = (DuneManagedPeer)await connected.Task.WaitAsync(cts.Token);
                var serverSide = await serverPeer.Task.WaitAsync(cts.Token);

                var clientTransport = managed.Peer.Connection.Transport;
                var serverTransport = serverSide.Peer.Connection.Transport;

                for (int round = 0; round < 50; round++)
                {
                    var payload = new byte[] { (byte)round, 3, 3, 7 };
                    var ping = new PingPacket { Payload = payload };
                    var (segment, error) = managed.Peer.SerializeAndEncrypt(ping);
                    Assert.True(segment.HasValue, $"serialize failed: {error}");
                    Assert.True(managed.EnqueueSend(ping, segment!.Value, ping.PacketSize), $"round {round} refused");

                    var deadline = DateTime.UtcNow.AddSeconds(5);
                    while (Volatile.Read(ref pongCount) < round + 1 && DateTime.UtcNow < deadline)
                        await Task.Delay(2);
                    Assert.True(Volatile.Read(ref pongCount) >= round + 1, $"round {round} never came back");
                }

                // Both directions, both ends, while the connection is live.
                //
                // The send pool must be completely free: every packet proved answered, so
                // no send can still hold a slot. The receive pool legitimately holds ONE
                // slot — the armed receive is reading into it — so the honest statement is
                // "one leased, the rest home". Anything beyond that is a leak.
                Assert.True(FreeSlots(clientTransport, "_sendBuffer") == PoolSize(clientTransport, "_sendBuffer"),
                    $"client send pool leaked: {PoolSize(clientTransport, "_sendBuffer") - FreeSlots(clientTransport, "_sendBuffer")} slot(s) still leased");
                Assert.True(FreeSlots(serverTransport, "_sendBuffer") == PoolSize(serverTransport, "_sendBuffer"),
                    $"server send pool leaked: {PoolSize(serverTransport, "_sendBuffer") - FreeSlots(serverTransport, "_sendBuffer")} slot(s) still leased");
                Assert.True(PoolSize(clientTransport, "_receiveBuffer") - FreeSlots(clientTransport, "_receiveBuffer") <= 1,
                    $"client receive pool leaked: {PoolSize(clientTransport, "_receiveBuffer") - FreeSlots(clientTransport, "_receiveBuffer")} slots leased, at most the one armed receive may be");
                Assert.True(PoolSize(serverTransport, "_receiveBuffer") - FreeSlots(serverTransport, "_receiveBuffer") <= 1,
                    $"server receive pool leaked: {PoolSize(serverTransport, "_receiveBuffer") - FreeSlots(serverTransport, "_receiveBuffer")} slots leased, at most the one armed receive may be");

                client.Disconnect();
                await client.DisposeAsync();

                // Teardown is the second half of the property: disposal must hand back the
                // slot the armed receive was holding. A segment that survives disposal is
                // gone from the pool for good, and this is the only place that would show.
                Assert.True(FreeSlots(clientTransport, "_receiveBuffer") == PoolSize(clientTransport, "_receiveBuffer"),
                    $"the armed receive's slot survived disposal: {PoolSize(clientTransport, "_receiveBuffer") - FreeSlots(clientTransport, "_receiveBuffer")} still leased");
                Assert.True(FreeSlots(clientTransport, "_sendBuffer") == PoolSize(clientTransport, "_sendBuffer"),
                    "a send slot survived disposal");
            }
            finally
            {
                server.Stop();
                await server.DisposeAsync();
            }
        }

        /// <summary>Free slots in one of a transport's pools (leased = the difference).</summary>
        private static int FreeSlots(object transport, string poolName)
        {
            var pool = Pool(transport, poolName);
            return (int)pool.GetType().GetProperty("FreeCount")!.GetValue(pool)!;
        }

        private static int PoolSize(object transport, string poolName)
        {
            var pool = Pool(transport, poolName);
            return (int)pool.GetType().GetProperty("SegmentCount")!.GetValue(pool)!;
        }

        private static object Pool(object transport, string poolName)
            => transport.GetType()
                .GetProperty(poolName, BindingFlags.NonPublic | BindingFlags.Instance)!
                .GetValue(transport)!;

        [Fact]
        public async Task UnregisteredInboundType_IsDroppedAndReported_NotDelivered()
        {
            // The carrier contract: unknown types never reach handlers. The server
            // registers only Ping; the client sends Pong; the server must stay alive,
            // drop it, and the client must not hang.
            var port = GetFreePort();

            var serverRegistry = new PacketRegistry();
            serverRegistry.RegisterHandler<PingPacket>(PingPacket.Id, null!, _ => _ => { });

            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var server = new EchoServer(serverRegistry);
            server.StartPipeline();
            Assert.True(server.TryStartListening("127.0.0.1", port, out var listenError),
                $"listen failed: {listenError}");

            // The "Reported" half of the contract: the unknown type must surface on
            // the server's drop stream as a Rejected carrying the library's
            // RegistryError — the pipeline-level report is observable end to end.
            var rejected = new TaskCompletionSource<PacketDropInfo>(TaskCreationOptions.RunContinuationsAsynchronously);
            server.Pipeline.PacketDropped += d =>
            {
                if (d.Reason == PacketDropReason.Rejected && d.LibraryError == PacketError.RegistryError)
                    rejected.TrySetResult(d);
            };

            var clientRegistry = new PacketRegistry();
            clientRegistry.RegisterHandler<PongPacket>(PongPacket.Id, null!, _ => _ => { });

            var connected = new TaskCompletionSource<IManagedPeer>(TaskCreationOptions.RunContinuationsAsynchronously);
            var client = new DuneClientApp(clientRegistry);
            client.Pipeline = new DuneClientPipelineApp();
            client.PeerConnected += peer => connected.TrySetResult(peer);

            try
            {
                Assert.True(client.Connect("127.0.0.1", port));
                var peer = await connected.Task.WaitAsync(cts.Token);

                var managed = (DuneManagedPeer)peer;
                var unregistered = new PongPacket();
                var (segment, _) = managed.Peer.SerializeAndEncrypt(unregistered);
                Assert.NotNull(segment);
                Assert.True(managed.EnqueueSend(unregistered, segment!.Value, unregistered.PacketSize));

                // The server is still serving: a registered Ping now round-trips.
                var ping = new PingPacket { Payload = new byte[] { 9, 8, 7, 6 } };
                var (seg2, _) = managed.Peer.SerializeAndEncrypt(ping);
                Assert.NotNull(seg2);
                Assert.True(managed.EnqueueSend(ping, seg2!.Value, ping.PacketSize));

                var serverSaw = await server.PingSeen.Task.WaitAsync(cts.Token);
                Assert.Equal(new byte[] { 9, 8, 7, 6 }, serverSaw.Payload);

                // The drop was reported with its library error (contract asserted
                // above via the TCS filter; here the shape details).
                var drop = await rejected.Task.WaitAsync(cts.Token);
                Assert.Equal(PacketDropDirection.Inbound, drop.Direction);
                Assert.Null(drop.Packet);
            }
            finally
            {
                client.Disconnect();
                await client.DisposeAsync();
                server.Stop();
                await server.DisposeAsync();
            }
        }
    }
}
