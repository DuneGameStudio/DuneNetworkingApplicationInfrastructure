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
    public static class TestFactory
    {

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

        public static Mock<IPeer> CreateMockPeerWithSerialization(bool connected = true)
        {
            var peer = CreateMockPeer(connected);
            var segment = CreateSegment(new byte[256]);
            peer.Setup(p => p.SerializeAndEncrypt(It.IsAny<IPacket>())).Returns((segment, default(DunePresentation.Packet.PacketError)));
            return peer;
        }


        public static Mock<IConnection> CreateMockConnection(ITransport? transport = null)
        {
            var mock = new Mock<IConnection>();
            mock.Setup(c => c.IsConnected).Returns(true);
            if (transport != null)
                mock.Setup(c => c.Transport).Returns(transport);
            return mock;
        }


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


        public static Segment CreateSegment(byte[] data, bool[] tracker, int segmentIndex = 1)
        {
            var memory = new Memory<byte>(data);
            var callback = new Action<int>(_ => tracker[0] = true);
            return new Segment(segmentIndex, memory, callback);
        }

        public static Segment CreateSegment(byte[] data, int segmentIndex = 1)
        {
            var memory = new Memory<byte>(data);
            return new Segment(segmentIndex, memory, null!);
        }


        public static Mock<IPacket> CreateMockPacket(ushort packetId = 1)
        {
            var mock = new Mock<IPacket>();
            mock.Setup(p => p.PacketId).Returns(packetId);
            return mock;
        }


        public static DuneManagedPeer CreateManagedPeer(bool connected = true)
        {
            var mockPeer = CreateMockPeer(connected);
            return new DuneManagedPeer(mockPeer.Object);
        }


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


        public static Mock<IPeerManager> CreateMockPeerManager()
        {
            var mock = new Mock<IPeerManager>();
            mock.Setup(p => p.PeerCount).Returns(0);
            mock.Setup(p => p.Peers).Returns(new List<IManagedPeer>());
            return mock;
        }


        public static CancellationToken NonCancelledToken() => CancellationToken.None;

        public static CancellationToken CancelledToken() => new CancellationToken(canceled: true);
    }
}
