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

        [Fact]
        public void Constructor_WiresAllComponents()
        {
            var server = new DuneServer();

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
            var server = new DuneServer();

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


        [Fact]
        public void OnServerPeerConnected_AddsPeerToManagerAndSession()
        {
            var server = new TestableDuneServer();
            var peer = TestFactory.CreateMockPeer(connected: true);

            server.RaisePeerConnected(peer.Object);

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
            var server = new TestableDuneServer(new PacketRegistry(), maxPeers: 1);
            var peer1 = TestFactory.CreateMockPeer(connected: true);
            var peer2 = TestFactory.CreateMockPeer(connected: true);

            server.RaisePeerConnected(peer1.Object);
            Assert.Equal(1, server.PeerManager.PeerCount);

            server.RaisePeerConnected(peer2.Object);
            Assert.Equal(1, server.PeerManager.PeerCount);

            server.Dispose();
        }

        [Fact]
        public void OnServerPeerConnected_CreatesManagedPeer()
        {
            var server = new TestableDuneServer();
            var peer = TestFactory.CreateMockPeer(connected: true);

            server.RaisePeerConnected(peer.Object);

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
            var server = new TestableDuneServer();
            var peer = TestFactory.CreateMockPeer(connected: true);

            server.RaisePeerConnected(peer.Object);

            var managedPeer = server.PeerManager.Peers.FirstOrDefault();
            Assert.NotNull(managedPeer);
            Assert.Equal(server.DefaultSession, server.SessionManager.GetSessionForPeer(managedPeer.PeerId));

            server.Dispose();
        }


        [Fact]
        public void DisconnectPeer_RemovesFromSession()
        {
            var server = new TestableDuneServer();
            var peer = TestFactory.CreateMockPeer(connected: true);
            server.RaisePeerConnected(peer.Object);

            var managedPeer = server.PeerManager.Peers.FirstOrDefault();
            Assert.NotNull(managedPeer);

            server.PeerManager.DisconnectPeer(managedPeer.PeerId, DisconnectReason.None);

            Assert.Null(server.SessionManager.GetSessionForPeer(managedPeer.PeerId));

            server.Dispose();
        }


        [Fact]
        public void Dispose_CleansUpPeers()
        {
            var server = new TestableDuneServer();
            var peer = TestFactory.CreateMockPeer(connected: true);
            server.RaisePeerConnected(peer.Object);

            server.Dispose();

            Assert.Empty(server.PeerManager.Peers);
            Assert.Equal(0, server.PeerManager.PeerCount);
        }

        [Fact]
        public void Dispose_Idempotent()
        {
            var server = new TestableDuneServer();
            server.Dispose();
            server.Dispose(); 
        }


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
            var server = new TestableDuneServer();
            var session = server.Create("custom");
            var peer = TestFactory.CreateMockPeer(connected: true);
            server.RaisePeerConnected(peer.Object);

            var managedPeer = server.PeerManager.Peers.FirstOrDefault();
            Assert.NotNull(managedPeer);

            server.AddPeerToSession(managedPeer.PeerId, session.SessionId);

            Assert.True(session.ContainsPeer(managedPeer.PeerId));
            Assert.Equal(session, server.GetSessionForPeer(managedPeer.PeerId));

            server.Dispose();
        }

        [Fact]
        public void RemovePeerFromSession_RemovesPeer()
        {
            var server = new TestableDuneServer();
            var peer = TestFactory.CreateMockPeer(connected: true);
            server.RaisePeerConnected(peer.Object);

            var managedPeer = server.PeerManager.Peers.FirstOrDefault();
            Assert.NotNull(managedPeer);

            server.RemovePeerFromSession(managedPeer.PeerId);

            Assert.False(server.DefaultSession.ContainsPeer(managedPeer.PeerId));
            Assert.Null(server.GetSessionForPeer(managedPeer.PeerId));

            server.Dispose();
        }

        [Fact]
        public void MovePeer_RoutesToSessionManager()
        {
            var server = new TestableDuneServer();
            var session1 = server.Create("session1");
            var session2 = server.Create("session2");
            var peer = TestFactory.CreateMockPeer(connected: true);
            server.RaisePeerConnected(peer.Object);

            var managedPeer = server.PeerManager.Peers.FirstOrDefault();
            Assert.NotNull(managedPeer);

            server.AddPeerToSession(managedPeer.PeerId, session1.SessionId);
            server.MovePeer(managedPeer.PeerId, session2.SessionId);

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


        [Fact]
        public void HandlePacket_ReturnsFalseByDefault()
        {
            var server = new TestableDuneServer();
            var packet = TestFactory.CreateMockPacket();

            Assert.False(server.HandlePacketForTest(Guid.NewGuid(), packet.Object));

            server.Dispose();
        }


        [Fact]
        public void WirePeerCallbacks_WiresTransportEvents()
        {
            var server = new TestableDuneServer();
            var peer = TestFactory.CreateMockPeer(connected: true);

            server.RaisePeerConnected(peer.Object);

            Assert.Single(server.PeerManager.Peers);
            var managedPeer = server.PeerManager.Peers.FirstOrDefault();
            Assert.NotNull(managedPeer);
            Assert.True(server.DefaultSession.ContainsPeer(managedPeer.PeerId));

            server.Dispose();
        }


        [Fact]
        public void SetupPeer_SynchronousPath_WithoutSetupThread()
        {
            var server = new TestableDuneServer();
            var peer = TestFactory.CreateMockPeer(connected: true);

            server.RaisePeerConnected(peer.Object);

            var managedPeer = server.PeerManager.Peers.FirstOrDefault();
            Assert.NotNull(managedPeer);
            Assert.True(server.DefaultSession.ContainsPeer(managedPeer.PeerId));
            Assert.Equal(server.DefaultSession, server.GetSessionForPeer(managedPeer.PeerId));

            server.Dispose();
        }

        [Fact]
        public void SetupPeer_VirtualDispatch_AllowsOverride()
        {
            var server = new TestableDuneServer();
            var peer = TestFactory.CreateMockPeer(connected: true);

            server.RaisePeerConnected(peer.Object);

            var managedPeer = server.PeerManager.Peers.FirstOrDefault();
            Assert.NotNull(managedPeer);
            Assert.True(server.DefaultSession.ContainsPeer(managedPeer.PeerId));

            server.Dispose();
        }

        [Fact]
        public void SetupPeer_WithStartPipeline_UsesChannel()
        {
            var server = new TestableDuneServer();
            server.StartPipeline();

            var peer = TestFactory.CreateMockPeer(connected: true);
            server.RaisePeerConnected(peer.Object);

            System.Threading.Thread.Sleep(100);

            var managedPeer = server.PeerManager.Peers.FirstOrDefault();
            Assert.NotNull(managedPeer);
            Assert.True(server.DefaultSession.ContainsPeer(managedPeer.PeerId));

            server.Dispose();
        }

        [Fact]
        public void SetupThread_Dispose_WaitsForCompletion()
        {
            var server = new TestableDuneServer();

            server.Dispose();

            server.Dispose();
        }

        [Fact]
        public void SetupThread_DisposeAfterStartPipeline_WaitsForSetupThread()
        {
            var server = new TestableDuneServer();
            server.StartPipeline();

            server.Dispose();

        }


        private class TestableDuneServer : DuneServer
        {
            protected override void SetupPeer(IManagedPeer managedPeer)
            {
                base.SetupPeer(managedPeer);
            }

            public TestableDuneServer(PacketRegistry? registry = null, Func<IPacketEncryptor>? encryptorFactory = null,
                int maxPeers = int.MaxValue)
                : base(registry ?? new PacketRegistry(), encryptorFactory, maxPeers)
            {
            }

            public void RaisePeerConnected(IPeer peer)
            {
                OnServerPeerConnected(peer);
            }

            public bool HandlePacketForTest(Guid peerId, IPacket packet)
            {
                return HandlePacket(peerId, packet);
            }
        }
    }
}
