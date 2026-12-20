using System;
using System.Net;
using System.Net.Sockets;
using System.Reflection;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DunePresentation.Encryption.Interface;
using DunePresentation.Packet;
using DunePresentation.Peer;
using DunePresentation.Peer.Interfaces;
using DuneSession.SocketConnectors;
using DuneTestingHelpers;
using DuneTransport.Transport;
using Moq;
using Xunit;

namespace DuneServer.Tests
{
    public class ServerWiringTests
    {

        [Fact]
        public void SetupPeer_VisiblePeerIsWired()
        {
            var server = new TestableDuneServer();
            var managed = TestFactory.CreateManagedPeer(connected: true);

            server.SetupPeerForTest(managed);

            Assert.Same(managed, server.WaitForVisible(managed.PeerId));
            Assert.True(server.DefaultSession.ContainsPeer(managed.PeerId));
            Assert.True(managed.IsPipelineWired);

            server.Dispose();
        }

        [Fact]
        public void OnServerPeerConnected_VisiblePeerIsWired()
        {
            var server = new TestableDuneServer();
            var peer = TestFactory.CreateMockPeer(connected: true);
            server.StartPipeline();
            server.RaisePeerConnected(peer.Object);

            var sw = System.Diagnostics.Stopwatch.StartNew();
            while (server.PeerManager.FindByPredicate(p => p.Peer == peer.Object) == null
                && sw.Elapsed < TimeSpan.FromSeconds(5))
                Thread.Sleep(5);

            var managed = Assert.Single(server.PeerManager.Peers);
            Assert.True(((DuneManagedPeer)managed).IsPipelineWired);

            server.Dispose();
        }


        [Fact]
        public void SetupPeer_PeerAlreadyDisconnected_DisposesWithoutVisibility()
        {
            var server = new TestableDuneServer();
            var mockPeer = TestFactory.CreateMockPeer(connected: false);
            var managed = new DuneManagedPeer(mockPeer.Object);

            server.SetupPeerForTest(managed);

            Assert.Null(server.WaitForVisible(managed.PeerId, expected: false, timeoutMs: 200));
            Assert.False(server.DefaultSession.ContainsPeer(managed.PeerId));
            Assert.False(managed.IsPipelineWired);
            mockPeer.Verify(p => p.Dispose(), Times.Once());

            server.Dispose();
        }

        [Fact]
        public void SetupPeer_AfterStop_DisposesWithoutVisibility()
        {
            var server = new TestableDuneServer();
            server.Stop();

            var mockPeer = TestFactory.CreateMockPeer(connected: true);
            var managed = new DuneManagedPeer(mockPeer.Object);

            server.SetupPeerForTest(managed);

            Assert.Null(server.WaitForVisible(managed.PeerId, expected: false, timeoutMs: 200));
            Assert.False(server.DefaultSession.ContainsPeer(managed.PeerId));
            Assert.False(managed.IsPipelineWired);
            mockPeer.Verify(p => p.Dispose(), Times.Once());
        }

        [Fact]
        public void SetupPeer_RemoteDisconnect_HandlerTearsDownAndFiresDisconnected()
        {
            var server = new TestableDuneServer();

            var transport = TestFactory.CreateMockTransport(connected: true);
            var connection = TestFactory.CreateMockConnection(transport.Object);
            var mockPeer = new Mock<IPeer>();
            mockPeer.Setup(p => p.IsConnected).Returns(true);
            mockPeer.Setup(p => p.Connection).Returns(connection.Object);

            var managed = new DuneManagedPeer(mockPeer.Object);
            int connectedFired = 0;
            int disconnectedFired = 0;
            server.PeerManager.PeerConnected += _ => Interlocked.Increment(ref connectedFired);
            server.PeerManager.PeerDisconnected += (_, _) => Interlocked.Increment(ref disconnectedFired);

            server.SetupPeerForTest(managed);

            Assert.NotNull(server.WaitForVisible(managed.PeerId));
            Assert.Equal(1, Volatile.Read(ref connectedFired));
            Assert.Equal(0, Volatile.Read(ref disconnectedFired));

            transport.Raise(t => t.OnPacketReceiveFailed += null, transport.Object, TransportError.SocketDisconnected);

            Assert.Null(server.WaitForVisible(managed.PeerId, expected: false, timeoutMs: 200));
            Assert.False(server.DefaultSession.ContainsPeer(managed.PeerId));
            Assert.Equal(1, Volatile.Read(ref disconnectedFired));
            mockPeer.Verify(p => p.Dispose(), Times.Once());

            server.Dispose();
        }


        [Fact]
        public async Task SetupPeer_HardReset_EndToEnd_PeerIsCleanedUp()
        {
            var listener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            listener.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.ReuseAddress, 1);
            listener.Bind(new IPEndPoint(IPAddress.Loopback, 0));
            listener.Listen(1);
            int port = ((IPEndPoint)listener.LocalEndPoint!).Port;

            var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            client.Connect(new IPEndPoint(IPAddress.Loopback, port));
            var remote = listener.Accept();
            listener.Close();

            var server = new TestableDuneServer();
            var connection = new Connection(client);
            var peer = new Peer(connection, new PacketRegistry());
            var managed = new DuneManagedPeer(peer);
            int disconnectedFired = 0;
            server.PeerManager.PeerDisconnected += (_, _) => Interlocked.Increment(ref disconnectedFired);

            server.SetupPeerForTest(managed);
            Assert.NotNull(server.WaitForVisible(managed.PeerId));

            remote.LingerState = new LingerOption(true, 0);
            remote.Close();

            var tcs = new TaskCompletionSource<DisconnectReason>(TaskCreationOptions.RunContinuationsAsynchronously);
            server.PeerManager.PeerDisconnected += (p, reason) => tcs.TrySetResult(reason);

            DisconnectReason reason;
            try
            {
                reason = await tcs.Task.WaitAsync(TimeSpan.FromSeconds(15));
            }
            catch (TimeoutException)
            {
                throw new TimeoutException(
                    $"disconnect-event timeout: manager="
                    + $"{(server.PeerManager.GetPeer(managed.PeerId) == null ? "empty" : "present")} "
                    + $"session={server.DefaultSession.ContainsPeer(managed.PeerId)} "
                    + $"counter={Volatile.Read(ref disconnectedFired)}");
            }

            Assert.Equal(DisconnectReason.RemoteDisconnect, reason);
            Assert.Null(server.WaitForVisible(managed.PeerId, expected: false, timeoutMs: 200));
            Assert.False(server.DefaultSession.ContainsPeer(managed.PeerId));
            Assert.Equal(1, Volatile.Read(ref disconnectedFired));

            server.Dispose();
            client.Close();
            remote.Close();
        }


        [Fact]
        public async Task GracefulClose_TransportReport_TearsDownPeerWithRemoteDisconnect()
        {
            var listener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            listener.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.ReuseAddress, 1);
            listener.Bind(new IPEndPoint(IPAddress.Loopback, 0));
            listener.Listen(1);
            int port = ((IPEndPoint)listener.LocalEndPoint!).Port;

            var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            client.Connect(new IPEndPoint(IPAddress.Loopback, port));
            var remote = listener.Accept();
            listener.Close();

            var server = new TestableDuneServer();
            var connection = new Connection(remote);
            var peer = new Peer(connection, new PacketRegistry());
            var managed = new DuneManagedPeer(peer);
            var tcs = new TaskCompletionSource<DisconnectReason>(TaskCreationOptions.RunContinuationsAsynchronously);
            server.PeerManager.PeerDisconnected += (p, reason) => tcs.TrySetResult(reason);

            server.SetupPeerForTest(managed);
            Assert.NotNull(server.WaitForVisible(managed.PeerId));

            client.Shutdown(SocketShutdown.Both);
            client.Close();

            DisconnectReason reason;
            try
            {
                reason = await tcs.Task.WaitAsync(TimeSpan.FromSeconds(15));
            }
            catch (TimeoutException)
            {
                throw new TimeoutException(
                    $"graceful-close timeout: manager="
                    + $"{(server.PeerManager.GetPeer(managed.PeerId) == null ? "empty" : "present")} "
                    + $"session={server.DefaultSession.ContainsPeer(managed.PeerId)}");
            }

            Assert.Equal(DisconnectReason.RemoteDisconnect, reason);
            Assert.False(server.DefaultSession.ContainsPeer(managed.PeerId));
            Assert.True(IsDisposed(managed), "the torn-down peer must be disposed");

            server.Dispose();
            client.Close();
            remote.Close();
        }


        [Fact]
        public async Task HardReset_TransportReport_TearsDownPeerWithRemoteDisconnect()
        {
            var listener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            listener.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.ReuseAddress, 1);
            listener.Bind(new IPEndPoint(IPAddress.Loopback, 0));
            listener.Listen(1);
            int port = ((IPEndPoint)listener.LocalEndPoint!).Port;

            var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            client.Connect(new IPEndPoint(IPAddress.Loopback, port));
            var remote = listener.Accept();
            listener.Close();

            var server = new TestableDuneServer();
            var connection = new Connection(client);
            var peer = new Peer(connection, new PacketRegistry());
            var managed = new DuneManagedPeer(peer);
            var tcs = new TaskCompletionSource<DisconnectReason>(TaskCreationOptions.RunContinuationsAsynchronously);
            server.PeerManager.PeerDisconnected += (p, reason) => tcs.TrySetResult(reason);

            server.SetupPeerForTest(managed);
            Assert.NotNull(server.WaitForVisible(managed.PeerId));

            remote.LingerState = new LingerOption(true, 0);
            remote.Close();

            var reason = await tcs.Task.WaitAsync(TimeSpan.FromSeconds(15));
            Assert.Equal(DisconnectReason.RemoteDisconnect, reason);
            Assert.False(server.DefaultSession.ContainsPeer(managed.PeerId));
            Assert.True(IsDisposed(managed), "the torn-down peer must be disposed");

            server.Dispose();
            client.Close();
            remote.Close();
        }


        private static bool IsDisposed(DuneManagedPeer managed)
        {
            var field = typeof(DuneManagedPeer).GetField("_disposed", BindingFlags.NonPublic | BindingFlags.Instance)!;
            return (int)field.GetValue(managed)! == 1;
        }


        [Fact]
        public void OnServerPeerConnected_MaxPeersCountsQueuedPeers()
        {
            var server = new TestableDuneServer(maxPeers: 4);
            int queued = QueuePeers(server, 4);
            Assert.Equal(4, queued);

            var peer = BuildMockPeer(out _);
            server.RaisePeerConnected(peer.Object);

            Assert.Equal(0, server.PeerManager.PeerCount);
            peer.Verify(p => p.Dispose(), Times.Once());
            Assert.Equal(4, GetSetupChannel(server).Reader.Count);

            server.Dispose();
        }

        [Fact]
        public void OnServerPeerConnected_ChannelFull_DisposesManagedPeer()
        {
            var server = new TestableDuneServer(maxPeers: 2048);
            int queued = QueuePeers(server, int.MaxValue);
            Assert.True(queued >= 1);

            var peer = BuildMockPeer(out var connection);
            server.RaisePeerConnected(peer.Object);

            Assert.Equal(0, server.PeerManager.PeerCount);
            peer.Verify(p => p.Dispose(), Times.Once());
            Assert.Equal(queued, GetSetupChannel(server).Reader.Count);

            server.Dispose();
        }


        private static Mock<IPeer> BuildMockPeer(out Mock<global::DuneSession.SocketConnectors.Interface.IConnection> connection)
        {
            var transport = TestFactory.CreateMockTransport(connected: true);
            connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = new Mock<IPeer>();
            peer.Setup(p => p.IsConnected).Returns(true);
            peer.Setup(p => p.Connection).Returns(connection.Object);
            return peer;
        }

        private static int QueuePeers(DuneServer server, int max)
        {
            var channel = GetSetupChannel(server);
            int queued = 0;
            while (queued < max && channel.Writer.TryWrite(TestFactory.CreateMockManagedPeer().Object))
                queued++;
            return queued;
        }

        private static Channel<IManagedPeer> GetSetupChannel(DuneServer server)
        {
            var field = typeof(DuneServer).GetField("_setupChannel", BindingFlags.NonPublic | BindingFlags.Instance)
                ?? throw new InvalidOperationException("_setupChannel not found");
            return (Channel<IManagedPeer>)field.GetValue(server)!;
        }

        private class TestableDuneServer : DuneServer
        {
            public TestableDuneServer(PacketRegistry? registry = null, Func<IPacketEncryptor>? encryptorFactory = null,
                int maxPeers = int.MaxValue)
                : base(registry ?? new PacketRegistry(), encryptorFactory, maxPeers)
            {
            }

            public void RaisePeerConnected(IPeer peer) => OnServerPeerConnected(peer);

            public void SetupPeerForTest(IManagedPeer managedPeer) => SetupPeer(managedPeer);

            /// <summary>
            /// Setup is settled by the pipeline's setup loop, so visibility is a
            /// hand-off, not a synchronous write. Asserting it on the next line races
            /// the loop — it holds on a hot cache and fails under load. Wait for the
            /// hand-off, then assert once with a real message.
            /// </summary>
            public IManagedPeer? WaitForVisible(Guid peerId, bool expected = true, int timeoutMs = 5000)
            {
                var deadline = DateTime.UtcNow.AddMilliseconds(timeoutMs);
                IManagedPeer? peer = null;
                while (true)
                {
                    peer = PeerManager.GetPeer(peerId);
                    if ((peer != null) == expected) break;
                    if (DateTime.UtcNow >= deadline)
                        throw new TimeoutException($"peer visibility did not become {expected} within {timeoutMs} ms "
                            + $"(manager has {PeerManager.PeerCount}, session contains: {DefaultSession.ContainsPeer(peerId)})");
                    Thread.Sleep(1);
                }
                var settle = DateTime.UtcNow.AddMilliseconds(50);
                while (!DefaultSession.ContainsPeer(peerId) && DateTime.UtcNow < settle && expected) Thread.Sleep(1);
                return peer;
            }
        }

        [Fact]
        public void WirePeer_InboundSegment_WhenPeerDisconnected_ReleasedNotEnqueued()
        {
            var server = new TestableDuneServer();
            var peerMock = TestFactory.CreateMockPeer(connected: true);
            var managed = new DuneManagedPeer(peerMock.Object);
            server.SetupPeerForTest(managed);

            peerMock.Setup(p => p.IsConnected).Returns(false);

            var transport = peerMock.Object.Connection.Transport;
            var tracker = new bool[1];
            Mock.Get(transport).Raise(t => t.OnPacketReceived += null, transport,
                TestFactory.CreateSegment(new byte[64], tracker));

            Assert.True(tracker[0], "late segment must be released");

            var channel = (Channel<ValueTuple<Guid, DunePresentation.Packet.Interfaces.IPacket, Action<DunePresentation.Packet.Interfaces.IPacket>>>?)null;
            var deserialize = typeof(DuneServerPipeline)
                .GetField("_deserializeChannel", BindingFlags.NonPublic | BindingFlags.Instance)!
                .GetValue(server.Pipeline)
                as System.Threading.Channels.Channel<ValueTuple<Guid, DuneTransport.BufferManager.Segment>>;
            Assert.NotNull(deserialize);
            Assert.False(deserialize!.Reader.TryRead(out _), "nothing may be queued for a dead peer");

            server.Dispose();
            managed.Dispose();
        }

        [Fact]
        public void WirePeer_TransientReceiveFailure_Rearms_AndKeepsPeerRegistered()
        {
            var server = new TestableDuneServer();
            var peerMock = TestFactory.CreateMockPeer(connected: true);
            var managed = new DuneManagedPeer(peerMock.Object);

            var disconnects = 0;
            server.PeerManager.PeerDisconnected += (p, r) => Interlocked.Increment(ref disconnects);

            server.SetupPeerForTest(managed);

            var transport = peerMock.Object.Connection.Transport;
            Mock.Get(transport).Raise(t => t.OnPacketReceiveFailed += null, transport, TransportError.PoolExhausted);

            Mock.Get(transport).Verify(t => t.ReceiveAsync(), Times.AtLeast(2));
            Assert.NotNull(server.WaitForVisible(managed.PeerId));
            Assert.Equal(0, Volatile.Read(ref disconnects));

            server.Dispose();
            managed.Dispose();
        }



        [Fact]
        public void WirePeer_ProtocolError_TearsDownPeer_WithProtocolViolationReason()
        {
            var server = new TestableDuneServer();
            var peerMock = TestFactory.CreateMockPeer(connected: true);
            var managed = new DuneManagedPeer(peerMock.Object);

            DisconnectReason? got = null;
            server.PeerManager.PeerDisconnected += (p, r) => got = r;

            server.SetupPeerForTest(managed);

            var transport = peerMock.Object.Connection.Transport;
            Mock.Get(transport).Raise(t => t.OnPacketReceiveFailed += null, transport,
                TransportError.ProtocolError);

            Assert.Null(server.WaitForVisible(managed.PeerId, expected: false, timeoutMs: 200));
            Assert.Equal(DisconnectReason.ProtocolViolation, got);

            server.Dispose();
            managed.Dispose();
        }

        [Fact]
        public async System.Threading.Tasks.Task SetupLoop_Shutdown_DisposesPendingPeers()
        {
            var server = new TestableDuneServer();
            var peerMock = TestFactory.CreateMockPeer(connected: true);
            var managed = new DuneManagedPeer(peerMock.Object);

            var setupChannel = (typeof(DuneServer)
                .GetField("_setupChannel", BindingFlags.NonPublic | BindingFlags.Instance)!
                .GetValue(server)) as System.Threading.Channels.Channel<IManagedPeer>;
            Assert.NotNull(setupChannel);
            Assert.True(setupChannel!.Writer.TryWrite(managed));

            using var cts = new CancellationTokenSource();
            cts.Cancel();
            var runLoop = typeof(DuneServer)
                .GetMethod("SetupRunLoop", BindingFlags.NonPublic | BindingFlags.Instance)!;
            await ((System.Threading.Tasks.Task)runLoop.Invoke(server, new object[] { cts.Token })!)
                .WaitAsync(TimeSpan.FromSeconds(5));

            peerMock.Verify(p => p.Dispose(), Times.AtLeastOnce);
            server.Dispose();
        }



        /// <summary>
        /// Stopping must take the port with it. Before this, Stop unhooked the peer events
        /// and left the listener open, so the server kept accepting connections it could
        /// never serve — work performed, resources touched, and clients told the server is
        /// alive when it has already stopped.
        /// </summary>
        [Fact]
        public void Stop_ClosesTheListener_SoNoFurtherConnectionIsAccepted()
        {
            var real = new TestableDuneServer();

            real.StartPipeline();

            Assert.True(real.TryStartListening("127.0.0.1", 0, out var listenError), listenError.ToString());
            var port = ((System.Net.IPEndPoint)FirstListenerEndPoint(real)).Port;

            real.Stop();

            using var probe = new System.Net.Sockets.TcpClient();
            var refused = false;
            try
            {
                probe.Connect(System.Net.IPAddress.Loopback, port);
            }
            catch (System.Net.Sockets.SocketException)
            {
                refused = true;
            }

            Assert.True(refused, "the port still accepted a connection after Stop()");

            real.Dispose();
        }

        private static object FirstListenerEndPoint(DuneServer server)
        {
            var peerServer = typeof(DuneServer).GetField("_peerServer", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!.GetValue(server)!;
            var connector = peerServer.GetType().GetField("_serverConnector", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!.GetValue(peerServer)!;
            var socket = connector.GetType().GetField("_socket", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!.GetValue(connector)!;
            return ((System.Net.Sockets.Socket)socket).LocalEndPoint!;
        }
    }
}
