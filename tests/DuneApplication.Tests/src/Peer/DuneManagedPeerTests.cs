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
        private static void WaitFor(Func<bool> condition, int timeoutMs = 1000)
        {
            var deadline = DateTime.UtcNow.AddMilliseconds(timeoutMs);
            while (!condition() && DateTime.UtcNow < deadline)
                Thread.Sleep(1);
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
            var managed = TestFactory.CreateManagedPeer();
            managed.ConfigurePipeline(CancellationToken.None);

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
        public void Dispose_RetryHeldSegment_Released()
        {
            var oldBackoff = DuneManagedPeer.TransientBackoff;
            try
            {
                DuneManagedPeer.TransientBackoff = TimeSpan.FromSeconds(5); 

                var transport = TestFactory.CreateMockTransport();
                var connection = TestFactory.CreateMockConnection(transport.Object);
                var peer = TestFactory.CreateMockPeer(connected: true, connection: connection, transport: transport);
                var managed = new DuneManagedPeer(peer.Object);
                managed.ConfigurePipeline(CancellationToken.None);

                var tracker = new bool[1];
                var segment = TestFactory.CreateSegment(new byte[100], tracker);
                var packet = TestFactory.CreateMockPacket();

                managed.EnqueueSend(packet.Object, segment, 100);

                transport.Raise(t => t.OnPacketSendFailed += null, transport.Object, segment, TransportError.PoolExhausted);

                var sendStateField = managed.GetType().GetField("_sendState", BindingFlags.NonPublic | BindingFlags.Instance);
                WaitFor(() => (int)sendStateField!.GetValue(managed)! == 2); 

                managed.Dispose();

                Assert.True(tracker[0]);
            }
            finally
            {
                DuneManagedPeer.TransientBackoff = oldBackoff;
            }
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
        public void ArmReceive_AfterDispose_NoOp()
        {
            var managed = TestFactory.CreateManagedPeer();
            managed.Dispose();

            managed.ArmReceive(); 

            var disposedField = managed.GetType().GetField("_disposed", BindingFlags.NonPublic | BindingFlags.Instance);
            Assert.NotNull(disposedField);
            Assert.Equal(1, disposedField.GetValue(managed));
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
        public void ArmReceive_OffloadsReceiveAsync()
        {
            var transport = TestFactory.CreateMockTransport();
            var connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = TestFactory.CreateMockPeer(connected: true, connection: connection, transport: transport);
            var managed = new DuneManagedPeer(peer.Object);

            var armReceiveThread = -1L;
            var receiveThread = -1L;
            var receiveCalled = new bool[1];

            transport.Setup(t => t.ReceiveAsync())
                .Callback(() =>
                {
                    receiveCalled[0] = true;
                    receiveThread = Thread.CurrentThread.ManagedThreadId;
                });

            armReceiveThread = Thread.CurrentThread.ManagedThreadId;
            managed.ArmReceive();

            var timeout = 1000;
            for (int i = 0; i < timeout; i++)
            {
                if (receiveCalled[0]) break;
                Thread.Sleep(1);
            }

            Assert.True(receiveCalled[0]);
            Assert.NotEqual(armReceiveThread, receiveThread);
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
            var seg1 = TestFactory.CreateSegment(new byte[100], tracker1);
            var packet = TestFactory.CreateMockPacket();

            managed.EnqueueSend(packet.Object, seg1, 100);

            WaitFor(() => sendCount[0] >= 1);

            Assert.True(sendCount[0] <= 1);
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
        public void OnPacketSendFailed_RetriesTransient()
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

            var tracker = new bool[1];
            var segment = TestFactory.CreateSegment(new byte[100], tracker);
            var packet = TestFactory.CreateMockPacket();

            managed.EnqueueSend(packet.Object, segment, 100);
            WaitFor(() => sendCount[0] >= 1); 

            transport.Raise(t => t.OnPacketSendFailed += null, transport.Object, segment, TransportError.PoolExhausted);

            WaitFor(() => sendCount[0] >= 2);

            Assert.True(sendCount[0] >= 2);
            Assert.False(tracker[0]);
            Assert.True(sentSegments.Count >= 2, "Expected at least 2 sends");
            Assert.Equal(sentSegments[0].SegmentIndex, sentSegments[1].SegmentIndex);
        }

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

            Assert.True(tracker[0]);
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

            for (int i = 0; i < 1000; i++)
            {
                var state = (int)sendStateField!.GetValue(managed)!;
                if (state == 1) break; 
                Thread.Sleep(1);
            }

            transport.Raise(t => t.OnPacketSent += null, transport.Object);

            var finalState = (int)sendStateField.GetValue(managed)!;
            Assert.Equal(0, finalState); 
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
        public void EnqueueSend_SendThrows_ReleasesSegmentAndResets()
        {
            var transport = TestFactory.CreateMockTransport();
            var connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = TestFactory.CreateMockPeer(connected: true, connection: connection, transport: transport);
            var managed = new DuneManagedPeer(peer.Object);
            managed.ConfigurePipeline(CancellationToken.None);

            peer.Setup(p => p.Send(It.IsAny<Segment>(), It.IsAny<int>()))
                .Throws(new System.Net.Sockets.SocketException(10054, "Connection reset"));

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
        public void OnPacketSendFailed_MaxTransientRetries_ReleasesSegment()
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
            var retryCountField = type.GetField("_retryCount", BindingFlags.NonPublic | BindingFlags.Instance);
            var currentItemField = type.GetField("_currentItem", BindingFlags.NonPublic | BindingFlags.Instance);

            retryCountField!.SetValue(managed, 8);
            sendStateField!.SetValue(managed, 0); 

            var outboundType = type.GetNestedType("OutboundSendItem", BindingFlags.NonPublic);
            var currentItem = Activator.CreateInstance(outboundType!, packet.Object, segment, 100);
            currentItemField!.SetValue(managed, currentItem);

            transport.Raise(t => t.OnPacketSendFailed += null, transport.Object, segment, TransportError.PoolExhausted);

            Assert.True(tracker[0], "Segment should be released after MaxTransientRetries (8) failures");
            Assert.Equal(0, retryCountField.GetValue(managed)); 
            Assert.Equal(0, sendStateField.GetValue(managed)); 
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
    }
}
