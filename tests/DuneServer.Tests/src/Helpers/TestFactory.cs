using System;
using System.Collections.Generic;
using System.Threading;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneApplication.Session.Interfaces;
using DunePresentation.Packet;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer;
using DunePresentation.Peer.Interfaces;
using DuneSession.SocketConnectors.Interface;
using DuneTransport.BufferManager;
using DuneTransport.Transport;
using DuneTransport.Transport.Interface;
using Moq;

namespace DuneTestingHelpers
{
    /// <summary>
    /// Factory methods for creating pre-configured mocks and fixtures for server tests.
    /// </summary>
    public static class TestFactory
    {
        // ── IPeer ──────────────────────────────────────────────────────────

        /// <summary>Creates a mock IPeer with a mock IConnection and ITransport.</summary>
        public static Mock<IPeer> CreateMockPeer(bool connected = true)
        {
            var transport = CreateMockTransport(connected);
            var connection = CreateMockConnection(transport.Object);
            var mock = new Mock<IPeer>();
            mock.Setup(p => p.IsConnected).Returns(connected);
            mock.Setup(p => p.Connection).Returns(connection.Object);
            return mock;
        }

        /// <summary>Creates a mock IPeer configured for serialization.</summary>
        public static Mock<IPeer> CreateMockPeerWithSerialization(bool connected = true)
        {
            var peer = CreateMockPeer(connected);
            var segment = CreateSegment(new byte[256]);
            peer.Setup(p => p.SerializeAndEncrypt(It.IsAny<IPacket>())).Returns(segment);
            return peer;
        }

        // ── IConnection ───────────────────────────────────────────────────

        /// <summary>Creates a mock IConnection with a mock ITransport.</summary>
        public static Mock<global::DuneSession.SocketConnectors.Interface.IConnection> CreateMockConnection(ITransport? transport = null)
        {
            var mock = new Mock<global::DuneSession.SocketConnectors.Interface.IConnection>();
            mock.Setup(c => c.IsConnected).Returns(true);
            if (transport != null)
                mock.Setup(c => c.Transport).Returns(transport);
            return mock;
        }

        // ── ITransport ────────────────────────────────────────────────────

        /// <summary>Creates a mock ITransport with default behavior.</summary>
        public static Mock<ITransport> CreateMockTransport(bool connected = true)
        {
            var mock = new Mock<ITransport>();
            mock.Setup(t => t.IsConnected).Returns(connected);
            mock.Setup(t => t.IsDisposed).Returns(false);
            mock.Setup(t => t.ReceiveArmed).Returns(false);
            mock.Setup(t => t.SendArmed).Returns(false);

            var segment = CreateSegment(new byte[256]);
            mock.Setup(t => t.TryReserveSendPacket(out segment)).Returns(true);
            return mock;
        }

        // ── Segment ───────────────────────────────────────────────────────

        /// <summary>Creates a real Segment from raw bytes with a release tracker.</summary>
        public static Segment CreateSegment(byte[] data, bool[] tracker, int segmentIndex = 1)
        {
            var memory = new Memory<byte>(data);
            var callback = new Action<int>(_ => tracker[0] = true);
            return new Segment(segmentIndex, memory, callback);
        }

        /// <summary>Creates a real Segment from raw bytes without a release tracker.</summary>
        public static Segment CreateSegment(byte[] data, int segmentIndex = 1)
        {
            var memory = new Memory<byte>(data);
            return new Segment(segmentIndex, memory, null!);
        }

        // ── IPacket ───────────────────────────────────────────────────────

        /// <summary>Creates a mock IPacket with the given PacketId.</summary>
        public static Mock<IPacket> CreateMockPacket(ushort packetId = 1)
        {
            var mock = new Mock<IPacket>();
            mock.Setup(p => p.PacketId).Returns(packetId);
            return mock;
        }

        // ── IManagedPeer ──────────────────────────────────────────────────

        /// <summary>Creates a mock IManagedPeer with default behavior.</summary>
        public static Mock<IManagedPeer> CreateMockManagedPeer(bool connected = true)
        {
            var mock = new Mock<IManagedPeer>();
            var peerId = Guid.NewGuid();
            mock.Setup(p => p.PeerId).Returns(peerId);
            mock.Setup(p => p.IsConnected).Returns(connected);
            mock.Setup(p => p.ConnectedAt).Returns(DateTime.UtcNow);
            mock.Setup(p => p.Uptime).Returns(connected ? TimeSpan.FromSeconds(1) : TimeSpan.Zero);
            mock.Setup(p => p.DisconnectReason).Returns(DisconnectReason.None);

            return mock;
        }

        // ── DuneManagedPeer ───────────────────────────────────────────────

        /// <summary>Creates a real DuneManagedPeer with a mock IPeer.</summary>
        public static DuneManagedPeer CreateManagedPeer(bool connected = true)
        {
            var mockPeer = CreateMockPeer(connected);
            return new DuneManagedPeer(mockPeer.Object);
        }

        // ── IPeerManager ─────────────────────────────────────────────────

        /// <summary>Creates a mock IPeerManager.</summary>
        public static Mock<IPeerManager> CreateMockPeerManager()
        {
            var mock = new Mock<IPeerManager>();
            mock.Setup(p => p.PeerCount).Returns(0);
            mock.Setup(p => p.Peers).Returns(new List<IManagedPeer>());
            return mock;
        }

        // ── ISessionManager ──────────────────────────────────────────────

        /// <summary>Creates a mock ISessionManager.</summary>
        public static Mock<ISessionManager> CreateMockSessionManager()
        {
            var mock = new Mock<ISessionManager>();
            mock.Setup(s => s.SessionCount).Returns(0);
            return mock;
        }

        // ── ISession ─────────────────────────────────────────────────────

        /// <summary>Creates a mock ISession.</summary>
        public static Mock<ISession> CreateMockSession(string name = "test")
        {
            var mock = new Mock<ISession>();
            var sessionId = Guid.NewGuid();
            mock.Setup(s => s.SessionId).Returns(sessionId);
            mock.Setup(s => s.Name).Returns(name);
            mock.Setup(s => s.PeerCount).Returns(0);
            return mock;
        }

        // ── PeerServer ───────────────────────────────────────────────────

        /// <summary>Creates a mock IServerConnector for PeerServer tests.</summary>
        public static Mock<IServerConnector> CreateMockServerConnector()
        {
            var mock = new Mock<IServerConnector>();
            mock.Setup(s => s.IsListening).Returns(false);
            return mock;
        }

        /// <summary>
        /// Creates a real PeerServer with a mocked IServerConnector.
        /// Useful for tests that need a PeerServer but not real sockets.
        /// </summary>
        public static PeerServer CreatePeerServerWithMockConnector(
            PacketRegistry? registry = null,
            Mock<IServerConnector>? connector = null)
        {
            if (registry == null)
                registry = new PacketRegistry();

            if (connector == null)
                connector = CreateMockServerConnector();

            return new PeerServer(registry, server: connector.Object);
        }

        // ── IPeerServer ──────────────────────────────────────────────────

        /// <summary>Creates a mock IPeerServer.</summary>
        public static Mock<IPeerServer> CreateMockPeerServer(bool listening = false)
        {
            var mock = new Mock<IPeerServer>();
            mock.Setup(p => p.IsListening).Returns(listening);
            return mock;
        }
    }
}
