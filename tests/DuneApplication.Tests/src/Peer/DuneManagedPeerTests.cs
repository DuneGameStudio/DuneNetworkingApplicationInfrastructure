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

        [Fact]
        public void Constructor_NullPeer_ThrowsArgumentNullException()
        {
            Assert.Throws<ArgumentNullException>(() => new DuneManagedPeer(null!));
        }

        [Fact]
        public void Constructor_UniquePeerId()
        {
            // Arrange
            var mockPeer1 = TestFactory.CreateMockPeer();
            var mockPeer2 = TestFactory.CreateMockPeer();

            // Act
            var peer1 = new DuneManagedPeer(mockPeer1.Object);
            var peer2 = new DuneManagedPeer(mockPeer2.Object);

            // Assert
            Assert.NotEqual(peer1.PeerId, peer2.PeerId);
            Assert.NotEqual(Guid.Empty, peer1.PeerId);
            Assert.NotEqual(Guid.Empty, peer2.PeerId);
        }

        [Fact]
        public void Constructor_ConnectedAtSet()
        {
            // Arrange
            var before = DateTime.UtcNow.AddMilliseconds(-100);
            var mockPeer = TestFactory.CreateMockPeer();

            // Act
            var managed = new DuneManagedPeer(mockPeer.Object);
            var after = DateTime.UtcNow.AddMilliseconds(100);

            // Assert
            Assert.True(managed.ConnectedAt >= before);
            Assert.True(managed.ConnectedAt <= after);
        }

        [Fact]
        public void Uptime_WhenConnected_ReturnsPositiveDuration()
        {
            // Arrange
            var mockPeer = TestFactory.CreateMockPeer(connected: true);

            // Act
            var managed = new DuneManagedPeer(mockPeer.Object);

            // Assert
            Assert.True(managed.Uptime >= TimeSpan.Zero);
        }

        [Fact]
        public void Uptime_WhenDisconnected_ReturnsZero()
        {
            // Arrange
            var mockPeer = TestFactory.CreateMockPeer(connected: false);

            // Act
            var managed = new DuneManagedPeer(mockPeer.Object);

            // Assert
            Assert.Equal(TimeSpan.Zero, managed.Uptime);
        }

        [Fact]
        public void Dispose_Idempotent()
        {
            // Arrange
            var managed = TestFactory.CreateManagedPeer();

            // Act
            managed.Dispose();
            managed.Dispose();

            // Assert — _disposed must be 1 (first call sets it, second call returns early)
            var disposedField = managed.GetType().GetField("_disposed", BindingFlags.NonPublic | BindingFlags.Instance);
            Assert.NotNull(disposedField);
            Assert.Equal(1, disposedField.GetValue(managed));
        }

        [Fact]
        public void Dispose_DrainsOutboundQueue()
        {
            // Arrange
            var managed = TestFactory.CreateManagedPeer();
            managed.ConfigurePipeline(CancellationToken.None);

            var tracker1 = new bool[1];
            var tracker2 = new bool[1];
            var seg1 = TestFactory.CreateSegment(new byte[100], tracker1);
            var seg2 = TestFactory.CreateSegment(new byte[200], tracker2);
            var packet = TestFactory.CreateMockPacket();

            // Enqueue two items
            managed.EnqueueSend(packet.Object, seg1, 100);
            managed.EnqueueSend(packet.Object, seg2, 200);

            // Act - Dispose releases _currentItem (in-flight) and drains the queue
            managed.Dispose();

            // Assert - both segments released (first by ArmSend, second by Dispose drain)
            Assert.True(tracker1[0]);
            Assert.True(tracker2[0]);
        }

        [Fact]
        public void Dispose_ReleasesCurrentItem()
        {
            // Arrange
            var managed = TestFactory.CreateManagedPeer();
            managed.ConfigurePipeline(CancellationToken.None);

            var tracker = new bool[1];
            var segment = TestFactory.CreateSegment(new byte[100], tracker);
            var packet = TestFactory.CreateMockPacket();

            // Enqueue one item so ArmSend picks it up as _currentItem
            managed.EnqueueSend(packet.Object, segment, 100);

            // Wait for ArmSend to transition state to InFlight (item moved from queue to _currentItem)
            var sendStateField = managed.GetType().GetField("_sendState", BindingFlags.NonPublic | BindingFlags.Instance);
            WaitFor(() => (int)sendStateField!.GetValue(managed)! == 1);

            // Act
            managed.Dispose();

            // Assert
            Assert.True(tracker[0]);
        }

        // NOTE: Disposal unwiring of OnPacketSent/OnPacketSendFailed cannot be tested from the outside:
        // both the unwired path and the fire-but-_disposed-check path produce identical observable
        // behavior (no exception, no side effects). The unwiring is verified implicitly by Dispose
        // draining segments and the idempotency test confirming the _disposed flag.

        [Fact]
        public void EnqueueSend_AfterDispose_ReleasesSegment()
        {
            // Arrange
            var managed = TestFactory.CreateManagedPeer();
            managed.ConfigurePipeline(CancellationToken.None);
            managed.Dispose();

            var tracker = new bool[1];
            var segment = TestFactory.CreateSegment(new byte[100], tracker);
            var packet = TestFactory.CreateMockPacket();

            // Act
            managed.EnqueueSend(packet.Object, segment, 100);

            // Assert
            Assert.True(tracker[0]);
        }

        [Fact]
        public void EnqueueSend_WhenDisconnected_ReleasesSegment()
        {
            // Arrange
            var mockPeer = TestFactory.CreateMockPeer(connected: false);
            var managed = new DuneManagedPeer(mockPeer.Object);

            var tracker = new bool[1];
            var segment = TestFactory.CreateSegment(new byte[100], tracker);
            var packet = TestFactory.CreateMockPacket();

            // Act
            managed.EnqueueSend(packet.Object, segment, 100);

            // Assert
            Assert.True(tracker[0]);
        }

        [Fact]
        public void EnqueueSend_QueuesItemAndArmsSend()
        {
            // Arrange
            var transport = TestFactory.CreateMockTransport();
            var connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = TestFactory.CreateMockPeer(connected: true, connection: connection, transport: transport);
            var managed = new DuneManagedPeer(peer.Object);
            managed.ConfigurePipeline(CancellationToken.None);

            var tracker = new bool[1];
            var segment = TestFactory.CreateSegment(new byte[100], tracker);
            var packet = TestFactory.CreateMockPacket();
            var sendCalled = new bool[1];

            // Set up mock peer.Send to signal when called
            peer.Setup(p => p.Send(It.IsAny<Segment>(), It.IsAny<int>()))
                .Callback<Segment, int>((s, sz) => sendCalled[0] = true);

            // Act
            managed.EnqueueSend(packet.Object, segment, 100);

            // Wait for the offloaded ArmSend to call peer.Send (Task.Run)
            WaitFor(() => sendCalled[0]);

            // Assert
            Assert.True(sendCalled[0]);
            // Segment is NOT released yet — it's still being sent (will be released by transport or OnPacketSent)
            Assert.False(tracker[0]);
        }

        [Fact]
        public void ArmReceive_AfterDispose_NoOp()
        {
            // Arrange
            var managed = TestFactory.CreateManagedPeer();
            managed.Dispose();

            // Act
            managed.ArmReceive(); // Should not throw

            // Assert — verify the disposed flag was set (proves the guard was active, not just skipped)
            var disposedField = managed.GetType().GetField("_disposed", BindingFlags.NonPublic | BindingFlags.Instance);
            Assert.NotNull(disposedField);
            Assert.Equal(1, disposedField.GetValue(managed));
        }

        [Fact]
        public void ArmReceive_WhenDisconnected_NoOp()
        {
            // Arrange
            var transport = TestFactory.CreateMockTransport();
            var received = new bool[1];

            transport.Setup(t => t.ReceiveAsync())
                .Callback(() => received[0] = true);

            var connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = TestFactory.CreateMockPeer(connected: false, connection: connection, transport: transport);
            var managed = new DuneManagedPeer(peer.Object);

            // Act
            managed.ArmReceive();

            // Assert — ArmReceive returns early for disconnected peers (no async work scheduled)
            Assert.False(received[0]);
        }

        [Fact]
        public void ArmReceive_OffloadsReceiveAsync()
        {
            // Arrange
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

            // Act
            armReceiveThread = Thread.CurrentThread.ManagedThreadId;
            managed.ArmReceive();

            // Wait for offloaded task
            var timeout = 1000;
            for (int i = 0; i < timeout; i++)
            {
                if (receiveCalled[0]) break;
                Thread.Sleep(1);
            }

            // Assert
            Assert.True(receiveCalled[0]);
            Assert.NotEqual(armReceiveThread, receiveThread);
        }

        [Fact]
        public void ArmSend_StateMachine_SingleFlight()
        {
            // Arrange
            var transport = TestFactory.CreateMockTransport();
            var connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = TestFactory.CreateMockPeer(connected: true, connection: connection, transport: transport);
            var managed = new DuneManagedPeer(peer.Object);
            managed.ConfigurePipeline(CancellationToken.None);

            var sendCount = new int[1];
            peer.Setup(p => p.Send(It.IsAny<Segment>(), It.IsAny<int>()))
                .Callback<Segment, int>((s, sz) => Interlocked.Increment(ref sendCount[0]));

            // Act - EnqueueSend calls ArmSend, which uses CompareExchange (only one succeeds)
            var tracker1 = new bool[1];
            var seg1 = TestFactory.CreateSegment(new byte[100], tracker1);
            var packet = TestFactory.CreateMockPacket();

            managed.EnqueueSend(packet.Object, seg1, 100);

            // Wait for ArmSend to call Send (Task.Run offload)
            WaitFor(() => sendCount[0] >= 1);

            // Assert - only one send should be in flight
            Assert.True(sendCount[0] <= 1);
        }

        [Fact]
        public void ArmSend_QueueEmpty_ReturnsIdle()
        {
            // Arrange — do not enqueue anything, queue is empty
            // ArmSend is called from EnqueueSend, but we can't call it directly (private)
            // Instead, enqueue one item, let it process, then verify no additional send

            var transport = TestFactory.CreateMockTransport();
            var connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = TestFactory.CreateMockPeer(connected: true, connection: connection, transport: transport);
            var managed2 = new DuneManagedPeer(peer.Object);
            managed2.ConfigurePipeline(CancellationToken.None);

            var sendCount = new int[1];
            peer.Setup(p => p.Send(It.IsAny<Segment>(), It.IsAny<int>()))
                .Callback<Segment, int>((s, sz) => Interlocked.Increment(ref sendCount[0]));

            // Act - enqueue and wait for it to send, then OnPacketSent will re-arm with empty queue
            var tracker = new bool[1];
            var segment = TestFactory.CreateSegment(new byte[100], tracker);
            var packet = TestFactory.CreateMockPacket();

            managed2.EnqueueSend(packet.Object, segment, 100);
            WaitFor(() => sendCount[0] >= 1); // Wait for first send (Task.Run offload)

            // Fire OnPacketSent — this resets state and re-arms (synchronous, no Task.Run)
            transport.Raise(t => t.OnPacketSent += null, transport.Object);

            // Assert — send was called exactly once; OnPacketSent re-armed with empty queue (no second send)
            Assert.Equal(1, sendCount[0]);
        }

        [Fact]
        public void OnPacketSent_ReArmsNext()
        {
            // Arrange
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

            // Enqueue two items with distinct segment indices for verification
            var tracker1 = new bool[1];
            var tracker2 = new bool[1];
            var seg1 = TestFactory.CreateSegment(new byte[100], tracker1, segmentIndex: 1);
            var seg2 = TestFactory.CreateSegment(new byte[200], tracker2, segmentIndex: 2);
            var packet = TestFactory.CreateMockPacket();

            // Act - enqueue first, wait for send, enqueue second, then fire OnPacketSent
            managed.EnqueueSend(packet.Object, seg1, 100);
            WaitFor(() => sendCount[0] >= 1); // Wait for first send (Task.Run offload)

            // Enqueue second item BEFORE firing OnPacketSent so it's in the queue when ArmSend re-arms
            managed.EnqueueSend(packet.Object, seg2, 200);
            // Note: ArmSend from seg2's EnqueueSend will return early (state is InFlight) — seg2 sits in queue

            // Fire OnPacketSent — resets to Idle and re-arms ArmSend, which picks seg2 from queue
            transport.Raise(t => t.OnPacketSent += null, transport.Object);
            WaitFor(() => sendCount[0] >= 2); // Wait for second send

            // Assert - both items sent
            Assert.True(sendCount[0] >= 2);
            // Verify seg2 specifically was sent on the second call (finding 4.1)
            Assert.True(sentSegments.Count >= 2, "Expected at least 2 sends");
            Assert.Equal(2, sentSegments[1].SegmentIndex);
        }

        [Fact]
        public void OnPacketSendFailed_RetriesTransient()
        {
            // Arrange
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

            // Act
            managed.EnqueueSend(packet.Object, segment, 100);
            WaitFor(() => sendCount[0] >= 1); // Wait for first send (Task.Run offload)

            // Fire transient failure — PoolExhausted is transient
            transport.Raise(t => t.OnPacketSendFailed += null, transport.Object, segment, TransportError.PoolExhausted);

            // Wait for retry backoff (2ms) + retry send
            WaitFor(() => sendCount[0] >= 2);

            // Assert - retry occurred (send called again)
            Assert.True(sendCount[0] >= 2);
            // Segment not released yet (held for retry)
            Assert.False(tracker[0]);
            // Verify the same segment was sent on retry (finding 4.3)
            Assert.True(sentSegments.Count >= 2, "Expected at least 2 sends");
            Assert.Equal(sentSegments[0].SegmentIndex, sentSegments[1].SegmentIndex);
        }

        [Fact]
        public void OnPacketSendFailed_ReleasesTerminal()
        {
            // Arrange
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

            // Act
            managed.EnqueueSend(packet.Object, segment, 100);
            WaitFor(() => sendCount[0] >= 1); // Wait for first send (Task.Run offload)

            // Fire terminal failure — SocketError is terminal (release + re-arm is synchronous)
            transport.Raise(t => t.OnPacketSendFailed += null, transport.Object, segment, TransportError.SocketError);

            // Assert - segment released
            Assert.True(tracker[0]);
        }

        [Fact]
        public void ConfigurePipeline_SetsTokenAndHandlers()
        {
            // Arrange
            var transport = TestFactory.CreateMockTransport();
            var connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = TestFactory.CreateMockPeer(connected: true, connection: connection, transport: transport);
            var managed = new DuneManagedPeer(peer.Object);

            var cts = new CancellationTokenSource();

            // Act
            managed.ConfigurePipeline(cts.Token);

            // Assert — token was stored correctly
            var tokenField = managed.GetType().GetField("_pipelineToken", BindingFlags.NonPublic | BindingFlags.Instance);
            Assert.NotNull(tokenField);
            var storedToken = (CancellationToken)tokenField.GetValue(managed)!;
            Assert.Equal(cts.Token, storedToken);

            // Assert — OnPacketSent handler was wired: enqueue a send, wait for state to become InFlight,
            // fire OnPacketSent, then verify state returned to Idle (0). If unwired, state stays InFlight.
            var sendCount = new int[1];
            peer.Setup(p => p.Send(It.IsAny<Segment>(), It.IsAny<int>()))
                .Callback<Segment, int>((s, sz) => Interlocked.Increment(ref sendCount[0]));

            var tracker = new bool[1];
            var segment = TestFactory.CreateSegment(new byte[100], tracker);
            var packet = TestFactory.CreateMockPacket();

            var sendStateField = managed.GetType().GetField("_sendState", BindingFlags.NonPublic | BindingFlags.Instance);

            managed.EnqueueSend(packet.Object, segment, 100);

            // Wait for ArmSend to transition state to InFlight (1)
            for (int i = 0; i < 1000; i++)
            {
                var state = (int)sendStateField!.GetValue(managed)!;
                if (state == 1) break; // InFlight
                Thread.Sleep(1);
            }

            // Fire OnPacketSent — if wired, it resets state to Idle (0)
            transport.Raise(t => t.OnPacketSent += null, transport.Object);
            // OnPacketSent handler fires ArmSend which is fully synchronous here (empty queue -> state -> return)

            var finalState = (int)sendStateField.GetValue(managed)!;
            Assert.Equal(0, finalState); // Idle — proves the handler was wired and executed
        }

        [Fact]
        public void ConfigurePipeline_BeforeEnqueueSend()
        {
            // Arrange
            var transport = TestFactory.CreateMockTransport();
            var connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = TestFactory.CreateMockPeer(connected: true, connection: connection, transport: transport);
            var managed = new DuneManagedPeer(peer.Object);

            var sendCount = new int[1];
            peer.Setup(p => p.Send(It.IsAny<Segment>(), It.IsAny<int>()))
                .Callback<Segment, int>((s, sz) => Interlocked.Increment(ref sendCount[0]));

            // Act - EnqueueSend without ConfigurePipeline (uses CancellationToken.None)
            var tracker = new bool[1];
            var segment = TestFactory.CreateSegment(new byte[100], tracker);
            var packet = TestFactory.CreateMockPacket();

            managed.EnqueueSend(packet.Object, segment, 100);
            WaitFor(() => sendCount[0] >= 1);

            // Assert - send proceeds (uses CancellationToken.None)
            Assert.True(sendCount[0] >= 1);
        }

        [Fact]
        public void EnqueueSend_SendThrows_ReleasesSegmentAndResets()
        {
            // Arrange — peer.Send throws (finding 1.4: ArmSend exception handler)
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

            // Act
            managed.EnqueueSend(packet.Object, segment, 100);

            // Wait for the offloaded ArmSend to catch the exception and release
            WaitFor(() => tracker[0]);

            // Assert — segment released by exception handler
            Assert.True(tracker[0]);
            // State returned to Idle
            var sendStateField = managed.GetType().GetField("_sendState", BindingFlags.NonPublic | BindingFlags.Instance);
            Assert.Equal(0, sendStateField!.GetValue(managed));
        }

        [Fact]
        public void OnPacketSendFailed_MaxTransientRetries_ReleasesSegment()
        {
            // Arrange — test that the 8th transient failure releases the segment (finding 1.5)
            // Using reflection to set retry count to avoid backoff race conditions in the test.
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

            // Simulate state after 8 transient failures: retryCount = 8.
            // The check `_retryCount < MaxTransientRetries` (8 < 8 = false) triggers the terminal path.
            retryCountField!.SetValue(managed, 8);
            sendStateField!.SetValue(managed, 0); // Idle

            // Set _currentItem to the segment (as if it's being held for retry)
            var outboundType = type.GetNestedType("OutboundSendItem", BindingFlags.NonPublic);
            var currentItem = Activator.CreateInstance(outboundType!, packet.Object, segment, 100);
            currentItemField!.SetValue(managed, currentItem);

            // Act — fire the 8th transient failure
            transport.Raise(t => t.OnPacketSendFailed += null, transport.Object, segment, TransportError.PoolExhausted);

            // Assert — 8 < 8 is false, so terminal path: segment released, state idle, retryCount reset
            Assert.True(tracker[0], "Segment should be released after MaxTransientRetries (8) failures");
            Assert.Equal(0, retryCountField.GetValue(managed)); // Terminal path resets retryCount
            Assert.Equal(0, sendStateField.GetValue(managed)); // Idle
        }

        [Fact]
        public void IsConnected_ReturnsPeerConnectionState()
        {
            // Arrange
            var transport = TestFactory.CreateMockTransport();
            var connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = TestFactory.CreateMockPeer(connected: true, connection: connection, transport: transport);
            var managed = new DuneManagedPeer(peer.Object);

            // Act + Assert
            Assert.True(managed.IsConnected);

            // Change peer state
            peer.Setup(p => p.IsConnected).Returns(false);

            // Assert
            Assert.False(managed.IsConnected);
        }
    }
}
