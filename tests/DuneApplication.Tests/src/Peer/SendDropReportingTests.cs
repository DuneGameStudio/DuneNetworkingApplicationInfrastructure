using System;
using System.Collections.Concurrent;
using System.Reflection;
using System.Threading;
using DuneApplication.Peer;
using DuneApplication.Pipeline;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer.Interfaces;
using DuneTransport.BufferManager;
using DuneTransport.Transport;
using DuneTransport.Transport.Interface;
using DuneTestingHelpers;
using Moq;
using Xunit;

namespace DuneApplication.Tests.Peer
{
    /// <summary>
    /// The send engine announces every packet it discards.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The library's promise about dropped traffic is that none of it is silent: every packet that
    /// never reaches the application's logic is reported with a direction and a reason. The enqueue
    /// stages honour that — a full queue, a stopped pipeline, an unavailable peer all report — but the
    /// engine at the end of the chain had two exits with no report at all: a send the transport
    /// declined in the call, and a send it accepted and then reported failed. Both released the
    /// buffer and moved on, and the application was left waiting for a packet that had already been
    /// freed.
    /// </para>
    /// <para>
    /// One of those losses now has no other channel. A peer that goes away is announced as a
    /// disconnect, so a packet lost with it is at least explained; a packet refused for being larger
    /// than the connection can frame is not — the connection is fine and stays up, and without a drop
    /// report the packet simply stops existing.
    /// </para>
    /// </remarks>
    public class SendDropReportingTests
    {
        private static void WaitFor(Func<bool> condition, string because, int timeoutMs = 2000)
        {
            var deadline = DateTime.UtcNow.AddMilliseconds(timeoutMs);
            while (!condition())
            {
                if (DateTime.UtcNow >= deadline)
                    throw new TimeoutException("condition not met within " + timeoutMs + " ms: " + because);
                Thread.Sleep(1);
            }
        }

        private static int SendState(DuneManagedPeer managed)
            => (int)managed.GetType()
                .GetField("_sendState", BindingFlags.NonPublic | BindingFlags.Instance)!
                .GetValue(managed)!;

        private static (DuneManagedPeer Managed, Mock<ITransport> Transport, Mock<IPeer> Peer,
            ConcurrentQueue<PacketDropInfo> Drops, int[] Releases) Build(
                TransportError decline, Action<PacketDropInfo>? sink = null)
        {
            var transport = TestFactory.CreateMockTransport(connected: true);
            var peer = TestFactory.CreateMockPeer(connected: true, transport: transport);
            peer.Setup(p => p.Send(It.IsAny<Segment>(), It.IsAny<int>())).Returns(decline);

            var drops = new ConcurrentQueue<PacketDropInfo>();
            var managed = new DuneManagedPeer(peer.Object, sink ?? (info => drops.Enqueue(info)));
            managed.ConfigurePipeline(CancellationToken.None);

            var releases = new int[1];
            var segment = new Segment(1, new Memory<byte>(new byte[64]), _ => Interlocked.Increment(ref releases[0]));
            managed.EnqueueSend(TestFactory.CreateMockPacket().Object, segment, 64);
            return (managed, transport, peer, drops, releases);
        }

        [Fact]
        public void ADeclinedSend_ReportsThePacketItRefused()
        {
            var (managed, _, _, drops, releases) = Build(TransportError.PacketTooLarge);

            WaitFor(() => !drops.IsEmpty, "a send the transport refused must still account for its packet");
            Assert.True(drops.TryPeek(out var drop), "the drop must still be there to inspect");

            Assert.Equal(PacketDropDirection.Outbound, drop.Direction);
            Assert.Equal(PacketDropReason.SendDeclined, drop.Reason);
            Assert.Equal(TransportError.PacketTooLarge, drop.TransportFailure);
            Assert.NotEqual(Guid.Empty, drop.PeerId);
            Assert.NotNull(drop.Packet);

            // Reported and released: the report is the announcement, the release is the cleanup, and
            // neither replaces the other.
            WaitFor(() => releases[0] == 1, "the refused packet's buffer must go back to its pool");
            WaitFor(() => SendState(managed) == 0, "the engine must return to Idle after a refusal");
            managed.Dispose();
        }

        [Fact]
        public void AFailedSend_ReportsWhatTheTransportToldIt()
        {
            var transport = TestFactory.CreateMockTransport(connected: true);
            var peer = TestFactory.CreateMockPeer(connected: true, transport: transport);
            var drops = new ConcurrentQueue<PacketDropInfo>();
            var managed = new DuneManagedPeer(peer.Object, info => drops.Enqueue(info));
            managed.ConfigurePipeline(CancellationToken.None);

            var releases = new int[1];
            var segment = new Segment(1, new Memory<byte>(new byte[64]), _ => Interlocked.Increment(ref releases[0]));
            managed.EnqueueSend(TestFactory.CreateMockPacket().Object, segment, 64);

            // The transport took the packet, so the engine cannot see what happened to it except
            // through this report — which is also the only place the reason can be captured.
            transport.Raise(t => t.OnPacketSendFailed += null, transport.Object, segment,
                TransportError.SocketDisconnected);

            WaitFor(() => !drops.IsEmpty, "a send the transport failed must be reported as a dropped packet");
            Assert.True(drops.TryPeek(out var drop), "the drop must still be there to inspect");
            Assert.Equal(PacketDropReason.SendFailed, drop.Reason);
            Assert.Equal(TransportError.SocketDisconnected, drop.TransportFailure);
            Assert.Equal(PacketDropDirection.Outbound, drop.Direction);
            WaitFor(() => releases[0] == 1, "the failed send's buffer comes back once");
            managed.Dispose();
        }

        [Fact]
        public void ARefusalThatNamesNoConnectionLoss_StillLeavesThePeerServing()
        {
            // PacketTooLarge is the case where the disconnect path says nothing, because nothing is
            // wrong with the connection. The engine has to survive the refusal and take the next
            // packet — otherwise one oversized message ends a working connection's outbound.
            var transport = TestFactory.CreateMockTransport(connected: true);
            var peer = TestFactory.CreateMockPeer(connected: true, transport: transport);
            var drops = new ConcurrentQueue<PacketDropInfo>();
            var managed = new DuneManagedPeer(peer.Object, info => drops.Enqueue(info));
            managed.ConfigurePipeline(CancellationToken.None);

            var first = new Segment(1, new Memory<byte>(new byte[64]), _ => { });
            peer.Setup(p => p.Send(It.IsAny<Segment>(), It.IsAny<int>())).Returns(TransportError.PacketTooLarge);
            managed.EnqueueSend(TestFactory.CreateMockPacket().Object, first, 64);
            WaitFor(() => drops.Count == 1, "the oversized packet must be reported");

            peer.Setup(p => p.Send(It.IsAny<Segment>(), It.IsAny<int>())).Returns(TransportError.None);
            var second = new Segment(2, new Memory<byte>(new byte[64]), _ => { });
            managed.EnqueueSend(TestFactory.CreateMockPacket().Object, second, 64);

            WaitFor(() => SendState(managed) == 2, "the next packet must still be sent after a refusal");
            Assert.True(managed.IsConnected, "a refusal is about a packet, not about the connection");
            managed.Dispose();
        }

        [Fact]
        public void AThrowingDropSink_CannotBreakTheEngine()
        {
            // The report goes out on the send pump, and an observer that throws must not cost the
            // peer its outbound traffic — the report is about a packet already lost.
            var (managed, _, _, _, releases) = Build(TransportError.PacketTooLarge,
                _ => throw new InvalidOperationException("observer blew up"));

            WaitFor(() => releases[0] == 1, "the buffer must be released even when the observer throws");
            WaitFor(() => SendState(managed) == 0, "the engine must settle despite the throwing observer");
            managed.Dispose();
        }

        [Fact]
        public void APeerNobodyIsWatching_DropsInSilenceWithoutFailing()
        {
            // The sink is optional. Null has to mean "nobody is listening", not a null reference on
            // the first packet that goes wrong.
            var transport = TestFactory.CreateMockTransport(connected: true);
            var peer = TestFactory.CreateMockPeer(connected: true, transport: transport);
            peer.Setup(p => p.Send(It.IsAny<Segment>(), It.IsAny<int>())).Returns(TransportError.ObjectDisposed);
            var managed = new DuneManagedPeer(peer.Object);
            managed.ConfigurePipeline(CancellationToken.None);

            var releases = new int[1];
            var segment = new Segment(1, new Memory<byte>(new byte[64]), _ => Interlocked.Increment(ref releases[0]));
            managed.EnqueueSend(TestFactory.CreateMockPacket().Object, segment, 64);

            WaitFor(() => releases[0] == 1, "the packet is released whether or not anyone hears about it");
            managed.Dispose();
        }
    }
}
