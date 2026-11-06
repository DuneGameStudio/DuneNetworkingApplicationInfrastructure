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
        private static void WaitFor(Func<bool> condition, int timeoutMs = 2000)
        {
            var deadline = DateTime.UtcNow.AddMilliseconds(timeoutMs);
            while (!condition() && DateTime.UtcNow < deadline)
                Thread.Sleep(1);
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
            WaitFor(() => SendState(managed) == 1 && DuneManagedPeerTests.CurrentSegmentIndex(managed) != 0);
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
        public void Dispose_RetryHeld_WithPendingBackoff_ReleasesExactlyOnce()
        {
            var oldBackoff = DuneManagedPeer.TransientBackoff;
            try
            {
                DuneManagedPeer.TransientBackoff = TimeSpan.FromMilliseconds(30);

                var (managed, transport, releases, segment) = BuildPeerInFlight();

                transport.Raise(t => t.OnPacketSendFailed += null, transport.Object, segment, TransportError.PoolExhausted);
                WaitFor(() => SendState(managed) == 2); 

                managed.Dispose();
                Assert.Equal(1, releases[0]); 

                Thread.Sleep(150);
                Assert.Equal(1, releases[0]);
            }
            finally
            {
                DuneManagedPeer.TransientBackoff = oldBackoff;
            }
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
        public void Completion_RacingDispose_TransientFailure_FallsToTerminal_ReleasedOnce()
        {
            var (managed, transport, releases, segment) = BuildPeerInFlight();
            transport.Setup(t => t.SendArmed).Returns(true);

            managed.Dispose();
            Assert.Equal(0, releases[0]);

            InvokeRacingCompletion(managed, "OnPacketSendFailed", transport.Object, segment, TransportError.PoolExhausted);

            Assert.Equal(1, releases[0]);
            Assert.Equal(3, SendState(managed));
        }

        [Fact]
        public void SendThrows_TransportStillArmed_SegmentLeftToTransport()
        {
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
                .Throws(new Exception("boom"));

            managed.EnqueueSend(TestFactory.CreateMockPacket().Object, segment, 100);
            WaitFor(() => sendCalled[0]);
            WaitFor(() => SendState(managed) == 0); 

            Assert.Equal(0, releases[0]);
            segment.Release();
            Assert.Equal(1, releases[0]);
        }

        [Fact]
        public void SendThrows_TransportNotArmed_SafetyNetReleasesOnce()
        {
            var transport = TestFactory.CreateMockTransport(connected: true); 
            var connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = TestFactory.CreateMockPeer(connected: true, connection: connection, transport: transport);
            var managed = new DuneManagedPeer(peer.Object);
            managed.ConfigurePipeline(CancellationToken.None);

            var releases = new int[1];
            var segment = new Segment(1, new Memory<byte>(new byte[100]), _ => Interlocked.Increment(ref releases[0]));
            var sendCalled = new bool[1];
            peer.Setup(p => p.Send(It.IsAny<Segment>(), It.IsAny<int>()))
                .Callback<Segment, int>((s, sz) => sendCalled[0] = true)
                .Throws(new Exception("boom"));

            managed.EnqueueSend(TestFactory.CreateMockPacket().Object, segment, 100);
            WaitFor(() => sendCalled[0]);
            WaitFor(() => releases[0] == 1);
            WaitFor(() => SendState(managed) == 0);

            Assert.Equal(1, releases[0]);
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
