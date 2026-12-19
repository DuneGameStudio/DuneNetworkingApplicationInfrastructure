using System;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer.Interfaces;
using DuneSession.SocketConnectors.Interface;
using DuneTransport.BufferManager;
using DuneTransport.Transport;
using DuneTransport.Transport.Interface;
using DuneTestingHelpers;
using Moq;
using Xunit;

namespace DuneApplication.Tests.Peer
{
    public class ManagedPeerSendOwnershipTests
    {
        /// <summary>
        /// Spins until <paramref name="condition"/> holds — and FAILS the test if it
        /// never does. Returning quietly on timeout (as this helper used to) turned
        /// every call site into a gate a broken product could walk straight
        /// through: the assertions after it ran against a state that never arrived,
        /// and anything also true at the start passed.
        /// </summary>
        private static void WaitFor(Func<bool> condition, string because = "", int timeoutMs = 2000)
        {
            var deadline = DateTime.UtcNow.AddMilliseconds(timeoutMs);
            while (!condition())
            {
                if (DateTime.UtcNow >= deadline)
                    throw new TimeoutException("condition not met within " + timeoutMs + " ms"
                        + (because.Length > 0 ? ": " + because : ""));
                Thread.Sleep(1);
            }
        }

        private static int SendState(DuneManagedPeer managed)
        {
            var field = managed.GetType().GetField("_sendState", BindingFlags.NonPublic | BindingFlags.Instance);
            return (int)field!.GetValue(managed)!;
        }

        private static void InvokeRacingCompletion(DuneManagedPeer managed, string handlerName, params object[] args)
        {
            var method = managed.GetType().GetMethod(handlerName, BindingFlags.NonPublic | BindingFlags.Instance)
                ?? throw new InvalidOperationException($"{handlerName} not found");
            method.Invoke(managed, args);
        }

        private static (DuneManagedPeer managed, Mock<ITransport> transport, int[] releases, Segment segment) BuildPeerInFlight()
        {
            var transport = TestFactory.CreateMockTransport(connected: true);
            var connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = TestFactory.CreateMockPeer(connected: true, connection: connection, transport: transport);
            var managed = new DuneManagedPeer(peer.Object);
            managed.ConfigurePipeline(CancellationToken.None);

            var releases = new int[1];
            var segment = new Segment(1, new Memory<byte>(new byte[100]), _ => Interlocked.Increment(ref releases[0]));
            managed.EnqueueSend(TestFactory.CreateMockPacket().Object, segment, 100);
            WaitFor(() => SendState(managed) == 2 && DuneManagedPeerTests.CurrentSegmentIndex(managed) != 0);
            return (managed, transport, releases, segment);
        }

        [Fact]
        public void Dispose_InFlight_DoesNotRelease_TransportSweepDoes()
        {
            var (managed, transport, releases, segment) = BuildPeerInFlight();
            transport.Setup(t => t.SendArmed).Returns(true);

            managed.Dispose();

            Assert.Equal(0, releases[0]);
            segment.Release();
            Assert.Equal(1, releases[0]);
        }

                [Fact]
        public void SendFailed_ThenDispose_ReleasesExactlyOnce()
        {
            // A failed send hands its segment back once and the machine returns to Idle
            // holding nothing, so Dispose has no item of its own to settle and must not
            // release a second time. (This is the case the old "held across a retry
            // backoff" state guarded; with no retry state the double release is
            // impossible by construction rather than by bookkeeping — the assertion
            // stays, because impossible-by-construction is exactly what should be pinned.)
            var (managed, transport, releases, segment) = BuildPeerInFlight();

            transport.Raise(t => t.OnPacketSendFailed += null, transport.Object, segment, TransportError.SocketError);
            WaitFor(() => releases[0] == 1, "a failed send must return its segment here");
            WaitFor(() => SendState(managed) == 0, "the machine returns to Idle after a failure");

            managed.Dispose();

            Assert.Equal(1, releases[0]);
            Thread.Sleep(100);
            Assert.True(object.Equals(1, releases[0]), "Dispose must not release what the failure already released");;
        }


        [Fact]
        public void Completion_RacingDispose_OnPacketSent_NoDoubleRelease()
        {
            var (managed, transport, releases, segment) = BuildPeerInFlight();
            transport.Setup(t => t.SendArmed).Returns(true);

            managed.Dispose();
            Assert.Equal(0, releases[0]); 

            InvokeRacingCompletion(managed, "OnPacketSent", transport.Object);

            Assert.Equal(0, releases[0]);
            segment.Release();
            Assert.Equal(1, releases[0]);
        }

        [Fact]
        public void Completion_RacingDispose_TerminalFailure_ReleasedOnceByEvent()
        {
            var (managed, transport, releases, segment) = BuildPeerInFlight();
            transport.Setup(t => t.SendArmed).Returns(true);

            managed.Dispose();
            Assert.Equal(0, releases[0]);

            InvokeRacingCompletion(managed, "OnPacketSendFailed", transport.Object, segment, TransportError.SocketError);

            Assert.Equal(1, releases[0]);
        }

                [Fact]
        public void Completion_RacingDispose_SendFailure_ReleasedOnce_AndStaysDead()
        {
            // The transport completed after this peer let go: the report still has to
            // return the segment (nobody else owns it), and it must not resurrect the
            // machine — a late completion on a Dead state stays Dead.
            var (managed, transport, releases, segment) = BuildPeerInFlight();
            transport.Setup(t => t.SendArmed).Returns(true);

            managed.Dispose();
            Assert.Equal(0, releases[0]);

            InvokeRacingCompletion(managed, "OnPacketSendFailed", transport.Object, segment, TransportError.SocketError);

            Assert.Equal(1, releases[0]);
            Assert.Equal(3, SendState(managed)); // Dead
        }


                [Fact]
        public void SendDeclined_IsReleasedHere_EvenWhileTheTransportReportsArmed()
        {
            // The answer comes from the call, not from a flag read afterwards. The armed
            // state describes the attempt already in flight, so consulting it after a
            // decline would leave this segment unreleased (and the old code did exactly
            // that whenever the flags disagreed).
            var transport = TestFactory.CreateMockTransport(connected: true);
            var connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = TestFactory.CreateMockPeer(connected: true, connection: connection, transport: transport);
            var managed = new DuneManagedPeer(peer.Object);
            managed.ConfigurePipeline(CancellationToken.None);
            transport.Setup(t => t.SendArmed).Returns(true);

            var releases = new int[1];
            var segment = new Segment(1, new Memory<byte>(new byte[100]), _ => Interlocked.Increment(ref releases[0]));
            var sendCalled = new bool[1];
            peer.Setup(p => p.Send(It.IsAny<Segment>(), It.IsAny<int>()))
                .Callback<Segment, int>((s, sz) => sendCalled[0] = true)
                .Returns(TransportError.SocketDisconnected);

            Assert.True(managed.EnqueueSend(TestFactory.CreateMockPacket().Object, segment, 100));
            WaitFor(() => sendCalled[0]);
            WaitFor(() => releases[0] == 1, "a declined send must be released by this peer");
            WaitFor(() => SendState(managed) == 0);

            Assert.Equal(1, releases[0]);
        }


                [Fact]
        public void SendDeclined_ReleasesEachPacket_AndNeverRetries()
        {
            // Two packets, both declined: each is released exactly once, the machine keeps
            // working through the queue, and nothing is resent. A decline always names a
            // socket that cannot take the packet, so a retry would only delay the
            // disconnect the application is about to be told — and a resend of
            // "already pending" would spin the loop.
            var transport = TestFactory.CreateMockTransport(connected: true);
            var connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = TestFactory.CreateMockPeer(connected: true, connection: connection, transport: transport);
            var managed = new DuneManagedPeer(peer.Object);
            managed.ConfigurePipeline(CancellationToken.None);

            var releases = new int[1];
            var first = new Segment(1, new Memory<byte>(new byte[100]), _ => Interlocked.Increment(ref releases[0]));
            var second = new Segment(2, new Memory<byte>(new byte[100]), _ => Interlocked.Increment(ref releases[0]));

            var sendCount = new int[1];
            peer.Setup(p => p.Send(It.IsAny<Segment>(), It.IsAny<int>()))
                .Callback<Segment, int>((s, sz) => Interlocked.Increment(ref sendCount[0]))
                .Returns(TransportError.SendAlreadyPending);

            Assert.True(managed.EnqueueSend(TestFactory.CreateMockPacket().Object, first, 100));
            Assert.True(managed.EnqueueSend(TestFactory.CreateMockPacket().Object, second, 100));

            WaitFor(() => releases[0] == 2, "both declined packets must come back to the pool");
            WaitFor(() => SendState(managed) == 0);

            var sent = Volatile.Read(ref sendCount[0]);
            Thread.Sleep(150);
            Assert.Equal(2, releases[0]);
            Assert.True(object.Equals(sent, Volatile.Read(ref sendCount[0])), "a decline must not schedule a retry");;
            Assert.True(object.Equals(2, Volatile.Read(ref sendCount[0])), "each queued packet is attempted once");;
        }


        [Fact]
        public void ArmSend_PipelineTokenCancelled_ReleasesHeldItem()
        {
            var transport = TestFactory.CreateMockTransport(connected: true);
            var connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = TestFactory.CreateMockPeer(connected: true, connection: connection, transport: transport);
            var managed = new DuneManagedPeer(peer.Object);
            var cts = new CancellationTokenSource();
            managed.ConfigurePipeline(cts.Token);

            var releases = new int[1];
            var segment = new Segment(1, new Memory<byte>(new byte[100]), _ => Interlocked.Increment(ref releases[0]));
            var sendCount = new int[1];
            peer.Setup(p => p.Send(It.IsAny<Segment>(), It.IsAny<int>()))
                .Callback<Segment, int>((s, sz) => Interlocked.Increment(ref sendCount[0]));

            cts.Cancel();

            managed.EnqueueSend(TestFactory.CreateMockPacket().Object, segment, 100);

            Assert.Equal(1, releases[0]);
            Assert.Equal(0, sendCount[0]);
            Assert.Equal(0, SendState(managed));
        }

        [Fact]
        public void Dispose_MixedState_InFlightNotReleased_QueueDrained_OldItemsGone()
        {
            var (managed, transport, releases, segment) = BuildPeerInFlight();

            // The in-flight segment belongs to the transport (it armed it), so Dispose
            // must not release it — only the queue drains.
            transport.Setup(t => t.SendArmed).Returns(true);

            var releases2 = new int[1];
            var seg2 = new Segment(2, new Memory<byte>(new byte[100]), _ => Interlocked.Increment(ref releases2[0]));
            managed.EnqueueSend(TestFactory.CreateMockPacket().Object, seg2, 100); 

            managed.Dispose();

            Assert.Equal(1, releases2[0]);
            Assert.Equal(0, releases[0]);

            var releases3 = new int[1];
            var seg3 = new Segment(3, new Memory<byte>(new byte[100]), _ => Interlocked.Increment(ref releases3[0]));
            managed.EnqueueSend(TestFactory.CreateMockPacket().Object, seg3, 100);
            Assert.Equal(1, releases3[0]);
        }
    }
}
