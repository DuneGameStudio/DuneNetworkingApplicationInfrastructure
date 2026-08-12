using System;
using System.Collections.Generic;
using System.Threading;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer.Interfaces;
using DuneTransport.BufferManager;
using DuneTransport.Transport;
using DuneTransport.Transport.Interface;
using DuneSession.SocketConnectors.Interface;
using Moq;

namespace DuneTestingHelpers
{
    /// <summary>
    /// Factory methods for creating pre-configured mocks used across test classes.
    /// </summary>
    public static class TestFactory
    {
        // ── IPeer ──────────────────────────────────────────────────────────

        /// <summary>Creates a mock IPeer with a mock IConnection and ITransport.</summary>
        /// <param name="connected">Whether the peer appears connected.</param>
        /// <param name="connection">Optional pre-configured mock connection. If null, a fresh one is created.</param>
        /// <param name="transport">Optional pre-configured mock transport. If null, a fresh one is created.</param>
        public static Mock<IPeer> CreateMockPeer(bool connected = true, Mock<IConnection>? connection = null, Mock<ITransport>? transport = null)
        {
            if (transport == null)
                transport = CreateMockTransport(connected);

            if (connection == null)
                connection = CreateMockConnection(transport.Object);

            var mock = new Mock<IPeer>();
            mock.Setup(p => p.IsConnected).Returns(connected);
            mock.Setup(p => p.Connection).Returns(connection.Object);
            return mock;
        }

        /// <summary>Creates a mock IPeer configured for serialization (returns a valid segment from SerializeAndEncrypt).</summary>
        public static Mock<IPeer> CreateMockPeerWithSerialization(bool connected = true)
        {
            var peer = CreateMockPeer(connected);
            var segment = CreateSegment(new byte[256]);
            peer.Setup(p => p.SerializeAndEncrypt(It.IsAny<IPacket>())).Returns(segment);
            return peer;
        }

        // ── IConnection ───────────────────────────────────────────────────

        /// <summary>Creates a mock IConnection with a mock ITransport.</summary>
        public static Mock<IConnection> CreateMockConnection(ITransport? transport = null)
        {
            var mock = new Mock<IConnection>();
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
        /// <param name="data">The byte data for the segment.</param>
        /// <param name="tracker">A single-element bool array — set to true when the segment is released.</param>
        /// <param name="segmentIndex">The segment index (1-based, 0 means default/unset).</param>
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

        // ── DuneManagedPeer ───────────────────────────────────────────────

        /// <summary>Creates a real DuneManagedPeer with a mock IPeer.</summary>
        public static DuneManagedPeer CreateManagedPeer(bool connected = true)
        {
            var mockPeer = CreateMockPeer(connected);
            return new DuneManagedPeer(mockPeer.Object);
        }

        // ── IManagedPeer (mock) ──────────────────────────────────────────

        /// <summary>Creates a mock IManagedPeer with default behavior.</summary>
        public static Mock<IManagedPeer> CreateMockManagedPeer(bool connected = true)
        {
            var mock = new Mock<IManagedPeer>();
            mock.Setup(p => p.PeerId).Returns(Guid.NewGuid());
            mock.Setup(p => p.IsConnected).Returns(connected);
            mock.Setup(p => p.ConnectedAt).Returns(DateTime.UtcNow);
            mock.Setup(p => p.Uptime).Returns(connected ? TimeSpan.FromSeconds(1) : TimeSpan.Zero);
            mock.Setup(p => p.DisconnectReason).Returns(DisconnectReason.None);

            return mock;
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

        // ── Cancellation Tokens ──────────────────────────────────────────

        /// <summary>Returns a non-cancelled CancellationToken.</summary>
        public static CancellationToken NonCancelledToken() => CancellationToken.None;

        /// <summary>Returns a cancelled CancellationToken.</summary>
        public static CancellationToken CancelledToken() => new CancellationToken(canceled: true);
    }
}
