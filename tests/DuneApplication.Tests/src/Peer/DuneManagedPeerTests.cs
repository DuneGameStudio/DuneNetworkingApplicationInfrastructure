using System;
using System.Collections.Generic;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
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
    public class DuneManagedPeerTests
    {
        /// <summary>
        /// Spins until <paramref name="condition"/> holds — and FAILS the test if it
        /// never does. Returning quietly on timeout (as this helper used to) turned
        /// every call site into a gate a broken product could walk straight
        /// through: the assertions after it ran against a state that never arrived,
        /// and anything also true at the start passed.
        /// </summary>
        private static void WaitFor(Func<bool> condition, string because = "", int timeoutMs = 1000)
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

        internal static int CurrentSegmentIndex(DuneManagedPeer managed)
        {
            var field = managed.GetType().GetField("_currentItem", BindingFlags.NonPublic | BindingFlags.Instance);
            var item = field?.GetValue(managed);
            if (item == null) return 0;
            var segment = (Segment?)item.GetType().GetProperty("Segment")!.GetValue(item);
            return segment?.SegmentIndex ?? 0;
        }

        [Fact]
        public void Constructor_NullPeer_ThrowsArgumentNullException()
        {
            Assert.Throws<ArgumentNullException>(() => new DuneManagedPeer(null!));
        }

        [Fact]
        public void Constructor_UniquePeerId()
        {
            var mockPeer1 = TestFactory.CreateMockPeer();
            var mockPeer2 = TestFactory.CreateMockPeer();

            var peer1 = new DuneManagedPeer(mockPeer1.Object);
            var peer2 = new DuneManagedPeer(mockPeer2.Object);

            Assert.NotEqual(peer1.PeerId, peer2.PeerId);
            Assert.NotEqual(Guid.Empty, peer1.PeerId);
            Assert.NotEqual(Guid.Empty, peer2.PeerId);
        }

        [Fact]
        public void Constructor_ConnectedAtSet()
        {
            var before = DateTime.UtcNow.AddMilliseconds(-100);
            var mockPeer = TestFactory.CreateMockPeer();

            var managed = new DuneManagedPeer(mockPeer.Object);
            var after = DateTime.UtcNow.AddMilliseconds(100);

            Assert.True(managed.ConnectedAt >= before);
            Assert.True(managed.ConnectedAt <= after);
        }

        [Fact]
        public void Uptime_WhenConnected_ReturnsPositiveDuration()
        {
            var mockPeer = TestFactory.CreateMockPeer(connected: true);

            var managed = new DuneManagedPeer(mockPeer.Object);

            Assert.True(managed.Uptime >= TimeSpan.Zero);
        }

        [Fact]
        public void Uptime_WhenDisconnected_ReturnsZero()
        {
            var mockPeer = TestFactory.CreateMockPeer(connected: false);

            var managed = new DuneManagedPeer(mockPeer.Object);

            Assert.Equal(TimeSpan.Zero, managed.Uptime);
        }

        [Fact]
        public void Dispose_Idempotent()
        {
            var managed = TestFactory.CreateManagedPeer();

            managed.Dispose();
            managed.Dispose();

            var disposedField = managed.GetType().GetField("_disposed", BindingFlags.NonPublic | BindingFlags.Instance);
            Assert.NotNull(disposedField);
            Assert.Equal(1, disposedField.GetValue(managed));
        }

        [Fact]
        public void Dispose_InFlightSegment_BelongsToTransport_OnlyQueueDrained()
        {
            var transport = TestFactory.CreateMockTransport();
            var connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = TestFactory.CreateMockPeer(connected: true, connection: connection, transport: transport);
            var managed = new DuneManagedPeer(peer.Object);
            managed.ConfigurePipeline(CancellationToken.None);

            // A real transport arms a segment once it has taken it for sending; model
            // that so the in-flight segment below belongs to the transport, not this peer.
            transport.Setup(t => t.SendArmed).Returns(true);

            var tracker1 = new bool[1];
            var tracker2 = new bool[1];
            var seg1 = TestFactory.CreateSegment(new byte[100], tracker1);
            var seg2 = TestFactory.CreateSegment(new byte[200], tracker2);
            var packet = TestFactory.CreateMockPacket();

            managed.EnqueueSend(packet.Object, seg1, 100);
            managed.EnqueueSend(packet.Object, seg2, 200);

            WaitFor(() => CurrentSegmentIndex(managed) != 0);

            managed.Dispose();

            Assert.False(tracker1[0]);
            Assert.True(tracker2[0]);
        }

                [Fact]
        public void Dispose_SendInFlight_NotArmed_ReleasesHeldSegment()
        {
            // InFlight with the transport NOT armed means this peer still owns the item
            // (the attempt was declined and the settlement is still running, or never
            // armed at all), so Dispose must release it rather than drop the lease.
            var transport = TestFactory.CreateMockTransport();
            var connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = TestFactory.CreateMockPeer(connected: true, connection: connection, transport: transport);
            var managed = new DuneManagedPeer(peer.Object);
            managed.ConfigurePipeline(CancellationToken.None);

            var tracker = new bool[1];
            var segment = TestFactory.CreateSegment(new byte[100], tracker);
            var packet = TestFactory.CreateMockPacket();

            var type = managed.GetType();
            type.GetField("_sendState", BindingFlags.NonPublic | BindingFlags.Instance)!.SetValue(managed, 2);
            var outboundType = type.GetNestedType("OutboundSendItem", BindingFlags.NonPublic);
            type.GetField("_currentItem", BindingFlags.NonPublic | BindingFlags.Instance)!
                .SetValue(managed, Activator.CreateInstance(outboundType!, packet.Object, segment, 100));
            transport.Setup(t => t.SendArmed).Returns(false);

            managed.Dispose();

            Assert.True(tracker[0], "Dispose must release a segment this peer still owns");
        }


        [Fact]
        public void EnqueueSend_AfterDispose_ReleasesSegment()
        {
            var managed = TestFactory.CreateManagedPeer();
            managed.ConfigurePipeline(CancellationToken.None);
            managed.Dispose();

            var tracker = new bool[1];
            var segment = TestFactory.CreateSegment(new byte[100], tracker);
            var packet = TestFactory.CreateMockPacket();

            managed.EnqueueSend(packet.Object, segment, 100);

            Assert.True(tracker[0]);
        }

        [Fact]
        public void EnqueueSend_WhenDisconnected_ReleasesSegment()
        {
            var mockPeer = TestFactory.CreateMockPeer(connected: false);
            var managed = new DuneManagedPeer(mockPeer.Object);

            var tracker = new bool[1];
            var segment = TestFactory.CreateSegment(new byte[100], tracker);
            var packet = TestFactory.CreateMockPacket();

            managed.EnqueueSend(packet.Object, segment, 100);

            Assert.True(tracker[0]);
        }

        [Fact]
        public void EnqueueSend_QueuesItemAndArmsSend()
        {
            var transport = TestFactory.CreateMockTransport();
            var connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = TestFactory.CreateMockPeer(connected: true, connection: connection, transport: transport);
            var managed = new DuneManagedPeer(peer.Object);
            managed.ConfigurePipeline(CancellationToken.None);

            var tracker = new bool[1];
            var segment = TestFactory.CreateSegment(new byte[100], tracker);
            var packet = TestFactory.CreateMockPacket();
            var sendCalled = new bool[1];

            peer.Setup(p => p.Send(It.IsAny<Segment>(), It.IsAny<int>()))
                .Callback<Segment, int>((s, sz) => sendCalled[0] = true);

            managed.EnqueueSend(packet.Object, segment, 100);

            WaitFor(() => sendCalled[0]);

            Assert.True(sendCalled[0]);
            Assert.False(tracker[0]);
        }

        [Fact]
        public void ArmReceive_AfterDispose_IssuesNothing()
        {
            // (This test used to assert the _disposed flag its own Dispose call had
            // just set — it could not fail. The claim is about the transport: a
            // disposed peer must never put a receive on the wire.)
            var transport = TestFactory.CreateMockTransport();
            var connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = TestFactory.CreateMockPeer(connected: true, connection: connection, transport: transport);

            var receiveIssued = false;
            transport.Setup(t => t.ReceiveAsync()).Callback(() => receiveIssued = true);

            var managed = new DuneManagedPeer(peer.Object);
            managed.Dispose();

            managed.ArmReceive();

            Assert.False(receiveIssued, "a disposed peer issued a receive");
            transport.Verify(t => t.ReceiveAsync(), Times.Never);
        }

        [Fact]
        public void ArmReceive_WhenDisconnected_NoOp()
        {
            var transport = TestFactory.CreateMockTransport();
            var received = new bool[1];

            transport.Setup(t => t.ReceiveAsync())
                .Callback(() => received[0] = true);

            var connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = TestFactory.CreateMockPeer(connected: false, connection: connection, transport: transport);
            var managed = new DuneManagedPeer(peer.Object);

            managed.ArmReceive();

            Assert.False(received[0]);
        }

        [Fact]
        public void ArmReceive_IssuesReceiveAsyncInline()
        {
            var transport = TestFactory.CreateMockTransport();
            var connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = TestFactory.CreateMockPeer(connected: true, connection: connection, transport: transport);
            var managed = new DuneManagedPeer(peer.Object);

            var receiveCalled = new bool[1];
            var sameThread = new bool[1];
            var armReceiveThread = Thread.CurrentThread.ManagedThreadId;

            transport.Setup(t => t.ReceiveAsync())
                .Callback(() =>
                {
                    receiveCalled[0] = true;
                    sameThread[0] = Thread.CurrentThread.ManagedThreadId == armReceiveThread;
                });

            managed.ArmReceive();

            // ReceiveAsync is issued synchronously on the calling thread (no Task.Run
            // hop), so the call is already done by the time ArmReceive returns.
            Assert.True(receiveCalled[0]);
            Assert.True(sameThread[0]);
        }

        [Fact]
        public void ArmSend_StateMachine_SingleFlight()
        {
            var transport = TestFactory.CreateMockTransport();
            var connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = TestFactory.CreateMockPeer(connected: true, connection: connection, transport: transport);
            var managed = new DuneManagedPeer(peer.Object);
            managed.ConfigurePipeline(CancellationToken.None);

            var sendCount = new int[1];
            peer.Setup(p => p.Send(It.IsAny<Segment>(), It.IsAny<int>()))
                .Callback<Segment, int>((s, sz) => Interlocked.Increment(ref sendCount[0]));

            var tracker1 = new bool[1];
            var tracker2 = new bool[1];
            var seg1 = TestFactory.CreateSegment(new byte[100], tracker1, segmentIndex: 1);
            var seg2 = TestFactory.CreateSegment(new byte[200], tracker2, segmentIndex: 2);
            var packet = TestFactory.CreateMockPacket();

            managed.EnqueueSend(packet.Object, seg1, 100);
            WaitFor(() => Volatile.Read(ref sendCount[0]) >= 1, "first send should start");

            // A second item arrives while the first is still in flight (the mock
            // transport never reports completion): single flight means it queues.
            Assert.True(managed.EnqueueSend(packet.Object, seg2, 200), "the second item should be accepted");
            Thread.Sleep(50); // a wrong implementation would already have sent it

            Assert.Equal(1, Volatile.Read(ref sendCount[0])); // not 2: one send in flight, one queued

            // Complete the first: the queued one goes out now, and only then.
            transport.Raise(t => t.OnPacketSent += null, transport.Object);
            WaitFor(() => Volatile.Read(ref sendCount[0]) >= 2, "queued send should start after completion");
            Assert.Equal(2, Volatile.Read(ref sendCount[0]));
        }

        [Fact]
        public void ArmSend_QueueEmpty_ReturnsIdle()
        {

            var transport = TestFactory.CreateMockTransport();
            var connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = TestFactory.CreateMockPeer(connected: true, connection: connection, transport: transport);
            var managed2 = new DuneManagedPeer(peer.Object);
            managed2.ConfigurePipeline(CancellationToken.None);

            var sendCount = new int[1];
            peer.Setup(p => p.Send(It.IsAny<Segment>(), It.IsAny<int>()))
                .Callback<Segment, int>((s, sz) => Interlocked.Increment(ref sendCount[0]));

            var tracker = new bool[1];
            var segment = TestFactory.CreateSegment(new byte[100], tracker);
            var packet = TestFactory.CreateMockPacket();

            managed2.EnqueueSend(packet.Object, segment, 100);
            WaitFor(() => sendCount[0] >= 1); 

            transport.Raise(t => t.OnPacketSent += null, transport.Object);

            Assert.Equal(1, sendCount[0]);
        }

        [Fact]
        public void OnPacketSent_ReArmsNext()
        {
            var transport = TestFactory.CreateMockTransport();
            var connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = TestFactory.CreateMockPeer(connected: true, connection: connection, transport: transport);
            var managed = new DuneManagedPeer(peer.Object);
            managed.ConfigurePipeline(CancellationToken.None);

            var sendCount = new int[1];
            var sentSegments = new List<Segment>();
            peer.Setup(p => p.Send(It.IsAny<Segment>(), It.IsAny<int>()))
                .Callback<Segment, int>((s, sz) =>
                {
                    Interlocked.Increment(ref sendCount[0]);
                    sentSegments.Add(s);
                });

            var tracker1 = new bool[1];
            var tracker2 = new bool[1];
            var seg1 = TestFactory.CreateSegment(new byte[100], tracker1, segmentIndex: 1);
            var seg2 = TestFactory.CreateSegment(new byte[200], tracker2, segmentIndex: 2);
            var packet = TestFactory.CreateMockPacket();

            managed.EnqueueSend(packet.Object, seg1, 100);
            WaitFor(() => sendCount[0] >= 1); 

            managed.EnqueueSend(packet.Object, seg2, 200);

            transport.Raise(t => t.OnPacketSent += null, transport.Object);
            WaitFor(() => sendCount[0] >= 2); 

            Assert.True(sendCount[0] >= 2);
            Assert.True(sentSegments.Count >= 2, "Expected at least 2 sends");
            Assert.Equal(2, sentSegments[1].SegmentIndex);
        }

                [Fact]
        public void OnPacketSendFailed_Releases_AndNeverResends()
        {
            var transport = TestFactory.CreateMockTransport();
            var connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = TestFactory.CreateMockPeer(connected: true, connection: connection, transport: transport);
            var managed = new DuneManagedPeer(peer.Object);
            managed.ConfigurePipeline(CancellationToken.None);

            var sendCount = new int[1];
            peer.Setup(p => p.Send(It.IsAny<Segment>(), It.IsAny<int>()))
                .Callback<Segment, int>((s, sz) => Interlocked.Increment(ref sendCount[0]));

            var tracker = new bool[1];
            var segment = TestFactory.CreateSegment(new byte[100], tracker);
            var packet = TestFactory.CreateMockPacket();

            managed.EnqueueSend(packet.Object, segment, 100);
            WaitFor(() => sendCount[0] >= 1);

            transport.Raise(t => t.OnPacketSendFailed += null, transport.Object, segment, TransportError.SocketError);

            WaitFor(() => tracker[0], "the failed send must return its segment");
            var sent = Volatile.Read(ref sendCount[0]);
            Thread.Sleep(150);

            Assert.True(object.Equals(1, sent), "the packet was attempted exactly once before the failure");;
            Assert.True(object.Equals(sent, Volatile.Read(ref sendCount[0])), "a failed send must not be resent");;
            Assert.True(object.Equals(0, SendStateOf(managed)), "the machine returns to Idle after a failure");;
        }

        private static int SendStateOf(DuneManagedPeer managed)
            => (int)managed.GetType().GetField("_sendState", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(managed)!;
        [Fact]
        public void OnPacketSendFailed_ReleasesTerminal()
        {
            var transport = TestFactory.CreateMockTransport();
            var connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = TestFactory.CreateMockPeer(connected: true, connection: connection, transport: transport);
            var managed = new DuneManagedPeer(peer.Object);
            managed.ConfigurePipeline(CancellationToken.None);

            var sendCount = new int[1];
            peer.Setup(p => p.Send(It.IsAny<Segment>(), It.IsAny<int>()))
                .Callback<Segment, int>((s, sz) => Interlocked.Increment(ref sendCount[0]));

            var tracker = new bool[1];
            var segment = TestFactory.CreateSegment(new byte[100], tracker);
            var packet = TestFactory.CreateMockPacket();

            managed.EnqueueSend(packet.Object, segment, 100);
            WaitFor(() => sendCount[0] >= 1); 

            transport.Raise(t => t.OnPacketSendFailed += null, transport.Object, segment, TransportError.SocketError);

            WaitFor(() => tracker[0], "a terminal send failure must release the segment");
            var sendStateField = managed.GetType().GetField("_sendState", BindingFlags.NonPublic | BindingFlags.Instance);
            WaitFor(() => (int)sendStateField!.GetValue(managed)! == 0, "terminal failure returns to Idle");

            Assert.True(tracker[0]);
            // Terminal means no retry: the same segment is not handed to the peer again.
            Assert.Equal(1, Volatile.Read(ref sendCount[0]));
            peer.Verify(p => p.Send(It.IsAny<Segment>(), It.IsAny<int>()), Times.Once);
        }

        [Fact]
        public void ConfigurePipeline_SetsTokenAndHandlers()
        {
            var transport = TestFactory.CreateMockTransport();
            var connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = TestFactory.CreateMockPeer(connected: true, connection: connection, transport: transport);
            var managed = new DuneManagedPeer(peer.Object);

            var cts = new CancellationTokenSource();

            managed.ConfigurePipeline(cts.Token);

            var tokenField = managed.GetType().GetField("_pipelineToken", BindingFlags.NonPublic | BindingFlags.Instance);
            Assert.NotNull(tokenField);
            var storedToken = (CancellationToken)tokenField.GetValue(managed)!;
            Assert.Equal(cts.Token, storedToken);

            var sendCount = new int[1];
            peer.Setup(p => p.Send(It.IsAny<Segment>(), It.IsAny<int>()))
                .Callback<Segment, int>((s, sz) => Interlocked.Increment(ref sendCount[0]));

            var tracker = new bool[1];
            var segment = TestFactory.CreateSegment(new byte[100], tracker);
            var packet = TestFactory.CreateMockPacket();

            var sendStateField = managed.GetType().GetField("_sendState", BindingFlags.NonPublic | BindingFlags.Instance);

            managed.EnqueueSend(packet.Object, segment, 100);

            // The completion only means something if it arrives while the send is
            // actually in flight (state 2) — waiting for that first is what makes
            // the "back to idle" assert below a verdict instead of a coincidence.
            WaitFor(() => (int)sendStateField!.GetValue(managed)! == 2,
                "the enqueued send should reach InFlight");

            transport.Raise(t => t.OnPacketSent += null, transport.Object);

            WaitFor(() => (int)sendStateField.GetValue(managed)! == 0,
                "completion should return the send state machine to Idle");
            Assert.Equal(0, sendStateField.GetValue(managed));
        }

        [Fact]
        public void ConfigurePipeline_BeforeEnqueueSend()
        {
            var transport = TestFactory.CreateMockTransport();
            var connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = TestFactory.CreateMockPeer(connected: true, connection: connection, transport: transport);
            var managed = new DuneManagedPeer(peer.Object);

            var sendCount = new int[1];
            peer.Setup(p => p.Send(It.IsAny<Segment>(), It.IsAny<int>()))
                .Callback<Segment, int>((s, sz) => Interlocked.Increment(ref sendCount[0]));

            var tracker = new bool[1];
            var segment = TestFactory.CreateSegment(new byte[100], tracker);
            var packet = TestFactory.CreateMockPacket();

            managed.EnqueueSend(packet.Object, segment, 100);
            WaitFor(() => sendCount[0] >= 1);

            Assert.True(sendCount[0] >= 1);
        }

        [Fact]
        public void EnqueueSend_SendDeclined_ReleasesSegmentAndResets()
        {
            var transport = TestFactory.CreateMockTransport();
            var connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = TestFactory.CreateMockPeer(connected: true, connection: connection, transport: transport);
            var managed = new DuneManagedPeer(peer.Object);
            managed.ConfigurePipeline(CancellationToken.None);

            // The transport declines in the call instead of throwing or firing an event,
            // so this peer is the one that has to free the segment it still owns.
            peer.Setup(p => p.Send(It.IsAny<Segment>(), It.IsAny<int>()))
                .Returns(TransportError.SocketDisconnected);

            var tracker = new bool[1];
            var segment = TestFactory.CreateSegment(new byte[100], tracker);
            var packet = TestFactory.CreateMockPacket();

            managed.EnqueueSend(packet.Object, segment, 100);

            WaitFor(() => tracker[0]);

            Assert.True(tracker[0]);
            var sendStateField = managed.GetType().GetField("_sendState", BindingFlags.NonPublic | BindingFlags.Instance);
            Assert.Equal(0, sendStateField!.GetValue(managed));
        }

                [Fact]
        public void OnPacketSendFailed_ReleasesSegment_AndReturnsToIdle()
        {
            var transport = TestFactory.CreateMockTransport();
            var connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = TestFactory.CreateMockPeer(connected: true, connection: connection, transport: transport);
            var managed = new DuneManagedPeer(peer.Object);
            managed.ConfigurePipeline(CancellationToken.None);

            peer.Setup(p => p.Send(It.IsAny<Segment>(), It.IsAny<int>()));

            var tracker = new bool[1];
            var segment = TestFactory.CreateSegment(new byte[100], tracker);
            var packet = TestFactory.CreateMockPacket();

            var type = managed.GetType();
            var sendStateField = type.GetField("_sendState", BindingFlags.NonPublic | BindingFlags.Instance);
            var currentItemField = type.GetField("_currentItem", BindingFlags.NonPublic | BindingFlags.Instance);

            // InFlight with this item committed — exactly what a real accepted send looks
            // like from the moment the transport takes the segment until it reports back.
            sendStateField!.SetValue(managed, 2);
            var outboundType = type.GetNestedType("OutboundSendItem", BindingFlags.NonPublic);
            currentItemField!.SetValue(managed, Activator.CreateInstance(outboundType!, packet.Object, segment, 100));

            transport.Raise(t => t.OnPacketSendFailed += null, transport.Object, segment, TransportError.SocketError);

            Assert.True(tracker[0], "the report returns the segment to the pool, once");
            Assert.True(object.Equals(0, sendStateField.GetValue(managed)), "the machine is Idle again for the next packet");;
            Assert.True(object.Equals(0, CurrentSegmentIndex(managed)), "and it holds no item any more");;
        }
        [Fact]
        public void IsConnected_ReturnsPeerConnectionState()
        {
            var transport = TestFactory.CreateMockTransport();
            var connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = TestFactory.CreateMockPeer(connected: true, connection: connection, transport: transport);
            var managed = new DuneManagedPeer(peer.Object);

            Assert.True(managed.IsConnected);

            peer.Setup(p => p.IsConnected).Returns(false);

            Assert.False(managed.IsConnected);
        }

        [Fact]
        public void DisconnectAsync_SetsReason_ForwardsToCore()
        {
            var peer = TestFactory.CreateMockPeer();
            var managed = new DuneManagedPeer(peer.Object);

            managed.DisconnectAsync(DisconnectReason.Kick);

            Assert.Equal(DisconnectReason.Kick, managed.DisconnectReason);
            peer.Verify(p => p.DisconnectAsync(), Times.Once);
            managed.Dispose();
        }

        [Fact]
        public void EnqueueSend_QueueFull_ReleasesSegment_ReturnsFalse()
        {
            var peer = TestFactory.CreateMockPeer(connected: true);
            var managed = new DuneManagedPeer(peer.Object);

            // Outbound capacity is 64 and the first armed send never completes (the
            // mock transport reports nothing), so enqueues must eventually be
            // refused — and a refused enqueue returns the segment to the pool.
            var refused = false;
            var releasedOnRefusal = false;
            for (var i = 0; i < 80 && !refused; i++)
            {
                var tracker = new bool[1];
                var segment = TestFactory.CreateSegment(new byte[16], tracker);
                if (!managed.EnqueueSend(TestFactory.CreateMockPacket().Object, segment, 16))
                {
                    refused = true;
                    releasedOnRefusal = tracker[0];
                }
            }

            Assert.True(refused, "queue must refuse once full");
            Assert.True(releasedOnRefusal, "refused segment must be released");
            managed.Dispose();
        }


        /// <summary>
        /// Wiring a peer twice must not hook its send completions twice. The queue has ONE send
        /// slot, so a second subscription turns one completion into two packets at the socket — and
        /// the first pump still believes it owns the buffer it handed over, which is the kind of
        /// corruption a soak finds once in fifty thousand rounds. The newest token is still taken on
        /// every call: "called twice" means "pump on this token from now on", and a peer wired with
        /// no cancellation token at all is wired, not unwired.
        /// </summary>
        [Fact]
        public void ConfigurePipeline_Twice_CompletionsPumpTheQueueOnce()
        {
            var transport = TestFactory.CreateMockTransport();
            var connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = TestFactory.CreateMockPeer(connected: true, connection: connection, transport: transport);
            var managed = new DuneManagedPeer(peer.Object);

            managed.ConfigurePipeline(CancellationToken.None);
            managed.ConfigurePipeline(CancellationToken.None);

            Assert.True(managed.IsPipelineWired,
                "a peer wired with CancellationToken.None reported itself unwired");

            var sendCount = new int[1];
            peer.Setup(p => p.Send(It.IsAny<Segment>(), It.IsAny<int>()))
                .Callback<Segment, int>((s, sz) => Interlocked.Increment(ref sendCount[0]));

            var packet = TestFactory.CreateMockPacket();
            var seg1 = TestFactory.CreateSegment(new byte[100], new bool[1], segmentIndex: 1);
            var seg2 = TestFactory.CreateSegment(new byte[200], new bool[1], segmentIndex: 2);
            var seg3 = TestFactory.CreateSegment(new byte[300], new bool[1], segmentIndex: 3);

            managed.EnqueueSend(packet.Object, seg1, 100);
            WaitFor(() => Volatile.Read(ref sendCount[0]) >= 1, "the first send should start");
            Assert.True(managed.EnqueueSend(packet.Object, seg2, 200));
            Assert.True(managed.EnqueueSend(packet.Object, seg3, 300));

            // One completion takes exactly one more packet out. A doubly-hooked completion would
            // already have put the third on the wire by now.
            transport.Raise(t => t.OnPacketSent += null, transport.Object);
            Thread.Sleep(100);
            Assert.Equal(2, Volatile.Read(ref sendCount[0]));

            // And the queue still drains normally: the second completion moves the third packet.
            transport.Raise(t => t.OnPacketSent += null, transport.Object);
            WaitFor(() => Volatile.Read(ref sendCount[0]) >= 3,
                "the third packet never went out — the queue stopped draining");
            Assert.Equal(3, Volatile.Read(ref sendCount[0]));

            managed.Dispose();
        }

        /// <summary>
        /// The wiring claim has to be true whenever anyone reads it. <see cref="DuneManagedPeer.Dispose"/>
        /// detaches the send completions, so a peer that reports itself wired afterwards is claiming a
        /// pump that cannot happen; and a <c>ConfigurePipeline</c> that arrives after disposal — a
        /// setup racing a teardown, which at this scale is routine — would re-hook a transport that is
        /// on its way out, leaving a subscription whose only remover has already run. A dead peer
        /// takes no hooks and claims none.
        /// </summary>
        [Fact]
        public void ConfigurePipeline_AfterDispose_TakesNoHooksAndClaimsNone()
        {
            var transport = TestFactory.CreateMockTransport();
            var connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = TestFactory.CreateMockPeer(connected: true, connection: connection, transport: transport);
            var managed = new DuneManagedPeer(peer.Object);

            managed.ConfigurePipeline(CancellationToken.None);
            Assert.True(managed.IsPipelineWired, "the peer was not wired by the first call");

            var sendCount = new int[1];
            peer.Setup(x => x.Send(It.IsAny<Segment>(), It.IsAny<int>()))
                .Callback<Segment, int>((seg, size) => Interlocked.Increment(ref sendCount[0]));

            managed.Dispose();

            Assert.False(managed.IsPipelineWired,
                "a disposed peer still reports itself wired, while Dispose detached the completions");

            managed.ConfigurePipeline(CancellationToken.None);
            Assert.False(managed.IsPipelineWired,
                "a disposed peer accepted new send completions: the subscription outlives its remover");

            // And a completion that still arrives (a send the socket was finishing) pumps nothing.
            transport.Raise(t => t.OnPacketSent += null, transport.Object);
            Thread.Sleep(50);
            Assert.Equal(0, Volatile.Read(ref sendCount[0]));
        }


    }
}
