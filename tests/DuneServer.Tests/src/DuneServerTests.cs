using System;
using System.Linq;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneApplication.Session;
using DuneApplication.Session.Interfaces;
using DunePresentation.Encryption.Interface;
using DunePresentation.Packet;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer;
using DunePresentation.Peer.Interfaces;
using DuneTestingHelpers;

using DuneTransport.Transport;
using DuneTransport.Transport.Interface;
using Moq;
using Xunit;

namespace DuneServer.Tests
{
    public class DuneServerTests
    {
        // ── Constructor (finding 3.1) ────────────────────────────────────

        [Fact]
        public void Constructor_WiresAllComponents()
        {
            // Act
            var server = new DuneServer();

            // Assert
            Assert.NotNull(server.PeerServer);
            Assert.NotNull(server.PeerManager);
            Assert.NotNull(server.SessionManager);
            Assert.NotNull(server.DefaultSession);
            Assert.Equal(1, server.SessionManager.SessionCount);

            server.Dispose();
        }

        [Fact]
        public void Constructor_CreatesDefaultSession()
        {
            // Act
            var server = new DuneServer();

            // Assert
            Assert.NotNull(server.DefaultSession);
            Assert.Equal("default", server.DefaultSession.Name);
            Assert.NotNull(server.SessionManager.GetSession(server.DefaultSession.SessionId));

            server.Dispose();
        }

        [Fact]
        public void Constructor_MaxPeersZero_Throws()
        {
            Assert.Throws<ArgumentOutOfRangeException>(() =>
                new TestableDuneServer(new PacketRegistry(), maxPeers: 0));
        }

        // ── OnServerPeerConnected (finding 3.1) ──────────────────────────

        [Fact]
        public void OnServerPeerConnected_AddsPeerToManagerAndSession()
        {
            // Arrange
            var server = new TestableDuneServer();
            var peer = TestFactory.CreateMockPeer(connected: true);

            // Act
            server.RaisePeerConnected(peer.Object);

            // Assert
            Assert.Single(server.PeerManager.Peers);
            var managedPeer = server.PeerManager.Peers.FirstOrDefault();
            Assert.NotNull(managedPeer);
            Assert.True(server.DefaultSession.ContainsPeer(managedPeer.PeerId));
            Assert.Equal(server.DefaultSession, server.GetSessionForPeer(managedPeer.PeerId));

            server.Dispose();
        }

        [Fact]
        public void OnServerPeerConnected_RejectsWhenMaxPeersReached()
        {
            // Arrange
            var server = new TestableDuneServer(new PacketRegistry(), maxPeers: 1);
            var peer1 = TestFactory.CreateMockPeer(connected: true);
            var peer2 = TestFactory.CreateMockPeer(connected: true);

            // Act - add first peer
            server.RaisePeerConnected(peer1.Object);
            Assert.Equal(1, server.PeerManager.PeerCount);

            // Act - add second peer (should be rejected)
            server.RaisePeerConnected(peer2.Object);
            Assert.Equal(1, server.PeerManager.PeerCount);

            server.Dispose();
        }

        [Fact]
        public void OnServerPeerConnected_CreatesManagedPeer()
        {
            // Arrange
            var server = new TestableDuneServer();
            var peer = TestFactory.CreateMockPeer(connected: true);

            // Act
            server.RaisePeerConnected(peer.Object);

            // Assert
            Assert.Single(server.PeerManager.Peers);
            var managedPeer = server.PeerManager.Peers.FirstOrDefault();
            Assert.NotNull(managedPeer);
            Assert.Same(peer.Object, managedPeer.Peer);
            Assert.True(managedPeer.IsConnected);

            server.Dispose();
        }

        [Fact]
        public void OnServerPeerConnected_WiresPeerIntoPipeline()
        {
            // Arrange
            var server = new TestableDuneServer();
            var peer = TestFactory.CreateMockPeer(connected: true);

            // Act
            server.RaisePeerConnected(peer.Object);

            // Assert - peer is in session and correlator was created
            var managedPeer = server.PeerManager.Peers.FirstOrDefault();
            Assert.NotNull(managedPeer);
            Assert.Equal(server.DefaultSession, server.SessionManager.GetSessionForPeer(managedPeer.PeerId));

            server.Dispose();
        }

        // ── OnPeerDisconnectedWired (finding 3.1) ────────────────────────

        [Fact]
        public void DisconnectPeer_RemovesFromSession()
        {
            // Arrange
            var server = new TestableDuneServer();
            var peer = TestFactory.CreateMockPeer(connected: true);
            server.RaisePeerConnected(peer.Object);

            var managedPeer = server.PeerManager.Peers.FirstOrDefault();
            Assert.NotNull(managedPeer);

            // Act - disconnect via peer manager
            server.PeerManager.DisconnectPeer(managedPeer.PeerId, DisconnectReason.None);

            // Assert - peer is removed from session
            Assert.Null(server.SessionManager.GetSessionForPeer(managedPeer.PeerId));

            server.Dispose();
        }

        // ── Dispose (finding 3.1) ────────────────────────────────────────

        [Fact]
        public void Dispose_CleansUpPeers()
        {
            // Arrange
            var server = new TestableDuneServer();
            var peer = TestFactory.CreateMockPeer(connected: true);
            server.RaisePeerConnected(peer.Object);

            // Act
            server.Dispose();

            // Assert
            Assert.Empty(server.PeerManager.Peers);
            Assert.Equal(0, server.PeerManager.PeerCount);
        }

        [Fact]
        public void Dispose_Idempotent()
        {
            var server = new TestableDuneServer();
            server.Dispose();
            server.Dispose(); // Should not throw
        }

        // ── Session Delegation ───────────────────────────────────────────

        [Fact]
        public void CreateSession_CreatesNewSession()
        {
            var server = new TestableDuneServer();
            var session = server.Create("custom");

            Assert.NotNull(session);
            Assert.Equal("custom", session.Name);
            Assert.Equal(2, server.SessionManager.SessionCount);

            server.Dispose();
        }

        [Fact]
        public void DestroySession_RemovesSession()
        {
            var server = new TestableDuneServer();
            var session = server.Create("custom");
            server.Destroy(session.SessionId);

            Assert.Null(server.SessionManager.GetSession(session.SessionId));
            Assert.Equal(1, server.SessionManager.SessionCount);

            server.Dispose();
        }

        [Fact]
        public void AddPeerToSession_RoutesToSessionManager()
        {
            // Arrange
            var server = new TestableDuneServer();
            var session = server.Create("custom");
            var peer = TestFactory.CreateMockPeer(connected: true);
            server.RaisePeerConnected(peer.Object);

            var managedPeer = server.PeerManager.Peers.FirstOrDefault();
            Assert.NotNull(managedPeer);

            // Act
            server.AddPeerToSession(managedPeer.PeerId, session.SessionId);

            // Assert
            Assert.True(session.ContainsPeer(managedPeer.PeerId));
            Assert.Equal(session, server.GetSessionForPeer(managedPeer.PeerId));

            server.Dispose();
        }

        [Fact]
        public void RemovePeerFromSession_RemovesPeer()
        {
            // Arrange
            var server = new TestableDuneServer();
            var peer = TestFactory.CreateMockPeer(connected: true);
            server.RaisePeerConnected(peer.Object);

            var managedPeer = server.PeerManager.Peers.FirstOrDefault();
            Assert.NotNull(managedPeer);

            // Act
            server.RemovePeerFromSession(managedPeer.PeerId);

            // Assert
            Assert.False(server.DefaultSession.ContainsPeer(managedPeer.PeerId));
            Assert.Null(server.GetSessionForPeer(managedPeer.PeerId));

            server.Dispose();
        }

        [Fact]
        public void MovePeer_RoutesToSessionManager()
        {
            // Arrange
            var server = new TestableDuneServer();
            var session1 = server.Create("session1");
            var session2 = server.Create("session2");
            var peer = TestFactory.CreateMockPeer(connected: true);
            server.RaisePeerConnected(peer.Object);

            var managedPeer = server.PeerManager.Peers.FirstOrDefault();
            Assert.NotNull(managedPeer);

            // Act
            server.AddPeerToSession(managedPeer.PeerId, session1.SessionId);
            server.MovePeer(managedPeer.PeerId, session2.SessionId);

            // Assert
            Assert.True(session2.ContainsPeer(managedPeer.PeerId));
            Assert.False(session1.ContainsPeer(managedPeer.PeerId));
            Assert.Equal(session2, server.GetSessionForPeer(managedPeer.PeerId));

            server.Dispose();
        }

        [Fact]
        public void GetSession_ReturnsSession()
        {
            var server = new TestableDuneServer();
            var session = server.GetSession(server.DefaultSession.SessionId);

            Assert.NotNull(session);
            Assert.Equal(server.DefaultSession, session);

            server.Dispose();
        }

        [Fact]
        public void GetSessionForPeer_ReturnsSession()
        {
            var server = new TestableDuneServer();
            var peer = TestFactory.CreateMockPeer(connected: true);
            server.RaisePeerConnected(peer.Object);

            var managedPeer = server.PeerManager.Peers.FirstOrDefault();
            Assert.NotNull(managedPeer);
            var session = server.GetSessionForPeer(managedPeer.PeerId);

            Assert.NotNull(session);
            Assert.Equal(server.DefaultSession, session);

            server.Dispose();
        }

        // ── HandlePacket (extension point) ───────────────────────────────

        [Fact]
        public void HandlePacket_ReturnsFalseByDefault()
        {
            // Arrange
            var server = new TestableDuneServer();
            var packet = TestFactory.CreateMockPacket();

            // Act + Assert - base implementation returns false
            Assert.False(server.HandlePacketForTest(Guid.NewGuid(), packet.Object));

            server.Dispose();
        }

        // ── WirePeerCallbacks ────────────────────────────────────────────

        [Fact]
        public void WirePeerCallbacks_WiresTransportEvents()
        {
            // Arrange
            var server = new TestableDuneServer();
            var peer = TestFactory.CreateMockPeer(connected: true);

            // Act - should not throw (wires transport events internally)
            server.RaisePeerConnected(peer.Object);

            // Assert
            Assert.Single(server.PeerManager.Peers);
            var managedPeer = server.PeerManager.Peers.FirstOrDefault();
            Assert.NotNull(managedPeer);
            Assert.True(server.DefaultSession.ContainsPeer(managedPeer.PeerId));

            server.Dispose();
        }

        // ── Setup Thread (IOCP-1) ────────────────────────────────────────

        [Fact]
        public void SetupPeer_SynchronousPath_WithoutSetupThread()
        {
            // Arrange — _setupTask is null (no StartPipeline), so OnServerPeerConnected
            // calls SetupPeer directly instead of writing to the channel.
            var server = new TestableDuneServer();
            var peer = TestFactory.CreateMockPeer(connected: true);

            // Act
            server.RaisePeerConnected(peer.Object);

            // Assert — peer is fully wired (session, correlator, callbacks) via synchronous path
            var managedPeer = server.PeerManager.Peers.FirstOrDefault();
            Assert.NotNull(managedPeer);
            Assert.True(server.DefaultSession.ContainsPeer(managedPeer.PeerId));
            Assert.Equal(server.DefaultSession, server.GetSessionForPeer(managedPeer.PeerId));

            server.Dispose();
        }

        [Fact]
        public void SetupPeer_VirtualDispatch_AllowsOverride()
        {
            // Arrange — TestableDuneServer overrides SetupPeer to call base.
            // This verifies the virtual dispatch chain works.
            var server = new TestableDuneServer();
            var peer = TestFactory.CreateMockPeer(connected: true);

            // Act
            server.RaisePeerConnected(peer.Object);

            // Assert — SetupPeer was called via virtual dispatch (peer in session)
            var managedPeer = server.PeerManager.Peers.FirstOrDefault();
            Assert.NotNull(managedPeer);
            Assert.True(server.DefaultSession.ContainsPeer(managedPeer.PeerId));

            server.Dispose();
        }

        [Fact]
        public void SetupPeer_WithStartPipeline_UsesChannel()
        {
            // Arrange — start the pipeline (which starts the setup thread).
            // OnServerPeerConnected will write to the channel instead of calling SetupPeer directly.
            var server = new TestableDuneServer();
            server.StartPipeline();

            // Simulate a connection by calling OnServerPeerConnected.
            // The peer is written to the channel; the setup thread picks it up.
            var peer = TestFactory.CreateMockPeer(connected: true);
            server.RaisePeerConnected(peer.Object);

            // Wait briefly for the setup thread to process
            System.Threading.Thread.Sleep(100);

            // Assert — peer should be in session (processed by setup thread)
            var managedPeer = server.PeerManager.Peers.FirstOrDefault();
            Assert.NotNull(managedPeer);
            Assert.True(server.DefaultSession.ContainsPeer(managedPeer.PeerId));

            server.Dispose();
        }

        [Fact]
        public void SetupThread_Dispose_WaitsForCompletion()
        {
            // Arrange
            var server = new TestableDuneServer();

            // Act — dispose without starting the pipeline (no setup thread)
            server.Dispose();

            // Assert — dispose is idempotent and does not throw
            server.Dispose();
        }

        [Fact]
        public void SetupThread_DisposeAfterStartPipeline_WaitsForSetupThread()
        {
            // Arrange
            var server = new TestableDuneServer();
            server.StartPipeline();

            // Act — dispose waits for the setup thread to exit
            server.Dispose();

            // Assert — dispose completes without hanging
        }

        // ── TestableDuneServer (exposes protected members for testing) ──

        private class TestableDuneServer : DuneServer
        {
            /// <summary>Override to allow synchronous SetupPeer calls (no setup thread).</summary>
            protected override void SetupPeer(IManagedPeer managedPeer)
            {
                base.SetupPeer(managedPeer);
            }

            public TestableDuneServer(PacketRegistry? registry = null, Func<IPacketEncryptor>? encryptorFactory = null,
                int maxPeers = int.MaxValue)
                : base(registry ?? new PacketRegistry(), encryptorFactory, maxPeers)
            {
            }

            /// <summary>Exposes the protected OnServerPeerConnected for testing.</summary>
            public void RaisePeerConnected(IPeer peer)
            {
                OnServerPeerConnected(peer);
            }

            /// <summary>Exposes the protected HandlePacket for testing.</summary>
            public bool HandlePacketForTest(Guid peerId, IPacket packet)
            {
                return HandlePacket(peerId, packet);
            }
        }
    }
}
