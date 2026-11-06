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

            Assert.Same(managed, server.PeerManager.GetPeer(managed.PeerId));
            Assert.True(server.DefaultSession.ContainsPeer(managed.PeerId));
            Assert.True(managed.IsPipelineWired);

            server.Dispose();
        }

        [Fact]
        public void OnServerPeerConnected_VisiblePeerIsWired()
        {
            var server = new TestableDuneServer();
            var peer = TestFactory.CreateMockPeer(connected: true);

            server.RaisePeerConnected(peer.Object);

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

            Assert.Null(server.PeerManager.GetPeer(managed.PeerId));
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

            Assert.Null(server.PeerManager.GetPeer(managed.PeerId));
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

            // The peer is connected during setup, so it is announced.
            server.SetupPeerForTest(managed);

            Assert.NotNull(server.PeerManager.GetPeer(managed.PeerId));
            Assert.Equal(1, Volatile.Read(ref connectedFired));
            Assert.Equal(0, Volatile.Read(ref disconnectedFired));

            // The peer is then discovered to have died (a remote FIN): its transport
            // reports SocketDisconnected, and the receive-failed handler — wired in
            // WirePeerCallbacks before ArmReceive — owns the teardown; SetupPeer no longer
            // pre-empts it with a liveness re-check.
            transport.Raise(t => t.OnPacketReceiveFailed += null, transport.Object, TransportError.SocketDisconnected);

            Assert.Null(server.PeerManager.GetPeer(managed.PeerId));
            Assert.False(server.DefaultSession.ContainsPeer(managed.PeerId));
            Assert.Equal(1, Volatile.Read(ref disconnectedFired));
            mockPeer.Verify(p => p.Dispose(), Times.Once());

            server.Dispose();
        }


        [Fact]
        public void SetupPeer_HardReset_EndToEnd_PeerIsCleanedUp()
        {
            // Real end-to-end hard reset — the fix verified on the actual production path,
            // with no mock standing in for it: a real Connection over a real socket pair, a
            // real Peer/DuneManagedPeer, registered on a real server. We force an RST (not a
            // graceful FIN) and verify the whole chain cleans the peer up: the peer's
            // transport reports SocketError, and the receive-failed handler (wired in
            // WirePeerCallbacks) tears the peer down.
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
            Assert.NotNull(server.PeerManager.GetPeer(managed.PeerId));

            // Force an RST: the client sends data the far end never reads, then the far end
            // closes. Closing a socket that still has unread data in its receive buffer makes
            // the TCP stack send RST (an abort) instead of a graceful FIN.
            client.Send(new byte[] { 1, 2, 3 });
            Thread.Sleep(50); // ensure the bytes are buffered at the far end before it aborts
            remote.Close();

            // The background receive armed by SetupPeer's ArmReceive catches the RST; the
            // disconnect handler then runs on the receive-completion thread. Poll for the
            // teardown to finish rather than using a fixed sleep that could be too short.
            var tcs = new TaskCompletionSource<DisconnectReason>(TaskCreationOptions.RunContinuationsAsynchronously);
            server.PeerManager.PeerDisconnected += (p, reason) => tcs.TrySetResult(reason);

            var stopWatch = System.Diagnostics.Stopwatch.StartNew();
            while (server.PeerManager.GetPeer(managed.PeerId) != null
                && !tcs.Task.IsCompleted
                && stopWatch.Elapsed < TimeSpan.FromSeconds(5))
                Thread.Sleep(25);

            // Wait for the event, not the manager removal: the teardown removes the peer
            // from the manager and then, through the PeerDisconnected event, from the
            // session (the server's own handler runs before this subscription, so the
            // event completing means the session removal is done). Polling the manager
            // removal alone could land in the window between the two.
            DisconnectReason reason;
            try
            {
                reason = tcs.Task.WaitAsync(TimeSpan.FromSeconds(5)).GetAwaiter().GetResult();
            }
            catch (TimeoutException)
            {
                // Diagnostics for a recurrence: which side of the teardown did we observe?
                System.Console.WriteLine($"disconnect-event timeout: manager={(server.PeerManager.GetPeer(managed.PeerId) == null ? "empty" : "present")} session={server.DefaultSession.ContainsPeer(managed.PeerId)} counter={Volatile.Read(ref disconnectedFired)}");
                throw;
            }

            // The peer is fully cleaned up: deregistered, removed from the session, and
            // exactly one disconnect event fired (RemoteDisconnect — not the old blanket None).
            Assert.Equal(DisconnectReason.RemoteDisconnect, reason);
            Assert.Null(server.PeerManager.GetPeer(managed.PeerId));
            Assert.False(server.DefaultSession.ContainsPeer(managed.PeerId));
            Assert.Equal(1, Volatile.Read(ref disconnectedFired));

            server.Dispose();
            client.Close();
            remote.Close();
        }


        [Fact]
        public void GracefulClose_TransportReport_TearsDownPeerWithRemoteDisconnect()
        {
            // Real loopback: the client side closes gracefully (FIN). The server-side
            // transport reports SocketDisconnected on its in-flight read and the per-peer
            // teardown (wired in WirePeerCallbacks from that report) runs: the peer is
            // removed from the manager and the session, exactly one PeerDisconnected fires
            // with RemoteDisconnect, and the managed peer is disposed.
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
            Assert.NotNull(server.PeerManager.GetPeer(managed.PeerId));

            // Graceful close: Shutdown sends a clean FIN (no RST).
            client.Shutdown(SocketShutdown.Both);
            client.Close();

            // The background receive armed by SetupPeer's ArmReceive catches the FIN; poll
            // for the teardown to finish rather than using a fixed sleep.
            var stopWatch = System.Diagnostics.Stopwatch.StartNew();
            while (server.PeerManager.GetPeer(managed.PeerId) != null
                && !tcs.Task.IsCompleted && stopWatch.Elapsed < TimeSpan.FromSeconds(5))
                Thread.Sleep(25);

            Assert.True(tcs.Task.IsCompleted, "the PeerDisconnected event should have fired");
            Assert.Equal(DisconnectReason.RemoteDisconnect, tcs.Task.Result);
            Assert.False(server.DefaultSession.ContainsPeer(managed.PeerId));
            Assert.True(IsDisposed(managed), "the torn-down peer must be disposed");

            server.Dispose();
            client.Close();
            remote.Close();
        }


        [Fact]
        public void HardReset_TransportReport_TearsDownPeerWithRemoteDisconnect()
        {
            // Real loopback: the client side aborts with an RST (it closes while unread data
            // is buffered). The server-side transport reports SocketError on its in-flight
            // read and the same teardown runs as a graceful close: peer removed from the
            // manager and the session, exactly one PeerDisconnected with RemoteDisconnect,
            // managed peer disposed.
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
            // Same topology as SetupPeer_HardReset_EndToEnd_PeerIsCleanedUp: the server's
            // Connection wraps the connecting socket, so the RST (sent by the far end) lands
            // on the socket the server is reading.
            var connection = new Connection(client);
            var peer = new Peer(connection, new PacketRegistry());
            var managed = new DuneManagedPeer(peer);
            var tcs = new TaskCompletionSource<DisconnectReason>(TaskCreationOptions.RunContinuationsAsynchronously);
            server.PeerManager.PeerDisconnected += (p, reason) => tcs.TrySetResult(reason);

            server.SetupPeerForTest(managed);
            Assert.NotNull(server.PeerManager.GetPeer(managed.PeerId));

            // Force an RST: the server's own socket sends data the far end never reads, then
            // the far end closes. Closing a socket that still has unread data in its receive
            // buffer makes the TCP stack send RST (an abort) instead of a graceful FIN.
            client.Send(new byte[] { 1, 2, 3 });
            Thread.Sleep(50); // ensure the bytes are buffered at the far end before it aborts
            remote.Close();

            var stopWatch = System.Diagnostics.Stopwatch.StartNew();
            while (server.PeerManager.GetPeer(managed.PeerId) != null && stopWatch.Elapsed < TimeSpan.FromSeconds(5))
                Thread.Sleep(25);

            var reason = tcs.Task.WaitAsync(TimeSpan.FromSeconds(5)).GetAwaiter().GetResult();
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
            SetSetupThreadIdle(server); 
            int queued = QueuePeers(server, 4);
            Assert.Equal(4, queued);

            var peer = BuildMockPeer(out var connection);
            server.RaisePeerConnected(peer.Object);

            Assert.Equal(0, server.PeerManager.PeerCount);
            connection.Verify(c => c.Dispose(), Times.Once());
            Assert.Equal(4, GetSetupChannel(server).Reader.Count);

            server.Dispose();
        }

        [Fact]
        public void OnServerPeerConnected_ChannelFull_DisposesManagedPeer()
        {
            var server = new TestableDuneServer(maxPeers: 2048);
            SetSetupThreadIdle(server);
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

        private static void SetSetupThreadIdle(DuneServer server)
        {
            var field = typeof(DuneServer).GetField("_setupTask", BindingFlags.NonPublic | BindingFlags.Instance)
                ?? throw new InvalidOperationException("_setupTask not found");
            field.SetValue(server, Task.CompletedTask);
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
        }
    }
}
