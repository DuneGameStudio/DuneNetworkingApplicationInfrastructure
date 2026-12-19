using System;
using System.Collections.Generic;
using System.Reflection;
using System.Threading;
using DuneApplication.Peer;
using DuneApplication.Pipeline;
using DuneClient;
using DunePresentation.Packet;
using DunePresentation.Peer.Interfaces;
using DuneTransport.BufferManager;
using DuneTransport.Transport;
using DuneTransport.Transport.Interface;
using DuneTestingHelpers;
using Moq;
using Xunit;

namespace DuneClient.Tests
{
    /// <summary>
    /// A packet the connection's send engine discards reaches the application's drop event.
    /// </summary>
    /// <remarks>
    /// The engine reports, the pipeline publishes, and the client is what joins them — the join is
    /// one line, and a line nobody tests is a line that can quietly be missing. This walks the real
    /// path: a connection completion creates the managed peer, the peer loses a packet, and the
    /// pipeline's <c>PacketDropped</c> is where the application is told.
    /// </remarks>
    public class SendDropWiringTests
    {
        [Fact]
        public void ARefusedSend_OnTheClientsConnection_ReachesThePipelinesDropEvent()
        {
            var client = new DuneClient(new PacketRegistry());
            var pipeline = new DuneClientPipeline();
            client.Pipeline = pipeline;

            var drops = new List<PacketDropInfo>();
            pipeline.PacketDropped += info => { lock (drops) drops.Add(info); };

            var peer = TestFactory.CreateMockPeer(connected: true);
            peer.Setup(p => p.Send(It.IsAny<Segment>(), It.IsAny<int>()))
                .Returns(TransportError.PacketTooLarge);

            // A completion with an attempt outstanding, which is the state that takes the peer.
            typeof(DuneClient).GetField("_state", BindingFlags.NonPublic | BindingFlags.Instance)!
                .SetValue(client, ConnectionState.Connecting);
            typeof(DuneClient).GetMethod("OnPeerConnected", BindingFlags.NonPublic | BindingFlags.Instance)!
                .Invoke(client, new object[] { peer.Object });

            Assert.NotNull(client.CurrentPeer);

            var segment = new Segment(1, new Memory<byte>(new byte[64]), _ => { });
            client.CurrentPeer!.EnqueueSend(TestFactory.CreateMockPacket().Object, segment, 64);

            var deadline = DateTime.UtcNow.AddSeconds(2);
            while (DateTime.UtcNow < deadline)
            {
                lock (drops) if (drops.Count > 0) break;
                Thread.Sleep(5);
            }

            lock (drops)
            {
                Assert.NotEmpty(drops);
                var drop = drops[0];
                Assert.Equal(PacketDropReason.SendDeclined, drop.Reason);
                Assert.Equal(TransportError.PacketTooLarge, drop.TransportFailure);
                Assert.Equal(PacketDropDirection.Outbound, drop.Direction);
                Assert.Equal(client.CurrentPeer!.PeerId, drop.PeerId);
            }

            pipeline.Dispose();
            client.Dispose();
        }
    }
}
