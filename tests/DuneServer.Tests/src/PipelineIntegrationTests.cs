using System;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using DuneApplication.Peer.Interfaces;
using DuneApplication.RequestResponse;
using DuneApplication.RequestResponse.Interfaces;
using DuneApplication.Session;
using DuneApplication.Session.Interfaces;
using DunePresentation.Packet;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer;
using DunePresentation.Peer.Interfaces;
using DuneServer;
using DuneSession.SocketConnectors.Interface;
using DuneTestingHelpers;
using DuneTransport.BufferManager;
using Moq;
using Xunit;

namespace DuneServer.Tests
{
    /// <summary>
    /// Cross-stage integration tests that exercise the full pipeline flow
    /// (receive &rarr; deserialize &rarr; process &rarr; correlate &rarr; send)
    /// by calling internal stage methods directly via InternalsVisibleTo.
    /// </summary>
    public class PipelineIntegrationTests
    {
        // ── Helper: creates a mock that implements both IPacket + ICorrelatedPacket ──

        private static IPacket CreateCorrelatedMockPacket(out Mock<ICorrelatedPacket> correlatorMock)
        {
            var mock = new Mock<IPacket>();
            mock.Setup(p => p.PacketId).Returns((ushort)99);
            mock.Setup(p => p.PacketSize).Returns(64);

            correlatorMock = mock.As<ICorrelatedPacket>();
            correlatorMock.Setup(p => p.CorrelationId).Returns(999);
            correlatorMock.SetupSet(p => p.CorrelationId = It.IsAny<int>());

            return mock.Object;
        }

        // ── Full Receive Path: Deserialize → Process → Handler ────────────

        [Fact]
        public void FullReceivePath_ProcessInbound_RoutesToProcessChannel()
        {
            // Arrange
            var mockPeer = TestFactory.CreateMockManagedPeer(connected: true);
            var mockIpPeer = new Mock<IPeer>();
            var testPacket = TestFactory.CreateMockPacket(packetId: 42);

            // Track the handler that was captured during deserialize
            var handlerCalled = new TaskCompletionSource<IPacket>();
            mockIpPeer.Setup(p => p.DecryptAndDeserialize(It.IsAny<Segment>()))
                .Returns((ValueTuple<IPacket, Action<IPacket>>?)(new ValueTuple<IPacket, Action<IPacket>>(
                    testPacket.Object, pkt => handlerCalled.TrySetResult(pkt))));

            mockPeer.Setup(p => p.Peer).Returns(mockIpPeer.Object);

            var peerManager = new DunePeerManager();
            peerManager.AddPeer(mockPeer.Object);

            var sessionManager = new DuneSessionManager(peerManager);
            var session = new DuneSession("default");
            var pipeline = new DuneServerPipeline(peerManager, sessionManager, session);

            // Act — call ProcessInbound directly (internal, via InternalsVisibleTo)
            var segment = TestFactory.CreateSegment(new byte[64]);
            DuneServerPipeline.SerializationStage.ProcessInbound(pipeline, mockPeer.Object.PeerId, segment);

            // Assert — item should be in the process channel
            var processChannel = pipeline.GetType().GetField("_processChannel",
                System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)
                ?.GetValue(pipeline) as Channel<ValueTuple<Guid, IPacket, Action<IPacket>>>;
            Assert.NotNull(processChannel);
            Assert.True(processChannel.Reader.TryRead(out var item));
            Assert.Equal(mockPeer.Object.PeerId, item.Item1);
            Assert.Same(testPacket.Object, item.Item2);

            // Invoke the handler to verify it was captured correctly
            item.Item3!(testPacket.Object);
            var result = handlerCalled.Task.WaitAsync(TimeSpan.FromSeconds(5)).Result;
            Assert.Same(testPacket.Object, result);

            pipeline.Dispose();
        }

        // ── Full Receive Path: Process → Handler with PacketHandler ───────

        [Fact]
        public void FullReceivePath_ProcessPacket_CallsHandlerForNonCorrelated()
        {
            // Arrange
            var mockPeer = TestFactory.CreateMockManagedPeer(connected: true);
            var testPacket = TestFactory.CreateMockPacket(packetId: 10);
            bool handlerFired = false;
            Action<IPacket> handler = pkt => handlerFired = true;

            var peerManager = new DunePeerManager();
            peerManager.AddPeer(mockPeer.Object);

            var sessionManager = new DuneSessionManager(peerManager);
            var session = new DuneSession("default");
            var pipeline = new DuneServerPipeline(peerManager, sessionManager, session);

            // Act
            DuneServerPipeline.ProcessingStage.ProcessPacket(pipeline, mockPeer.Object.PeerId, testPacket.Object, handler);

            // Assert
            Assert.True(handlerFired, "Handler should have been called for non-correlated packet");

            pipeline.Dispose();
        }

        // ── Full Send Path: Serialize → EnqueueSend ──────────────────────

        [Fact]
        public void FullSendPath_ProcessOutbound_SerializesAndEnqueues()
        {
            // Arrange
            var mockPeer = TestFactory.CreateMockManagedPeer(connected: true);
            var mockIpPeer = new Mock<IPeer>();
            var testPacket = TestFactory.CreateMockPacket(packetId: 7);
            testPacket.Setup(p => p.PacketSize).Returns(128);

            var sendTracker = new bool[1];
            var testSegment = TestFactory.CreateSegment(new byte[128], sendTracker);
            mockIpPeer.Setup(p => p.SerializeAndEncrypt(It.IsAny<IPacket>()))
                .Returns(testSegment);

            IPacket? capturedPacket = null;
            Segment? capturedSegment = null;
            int capturedSize = -1;
            mockPeer.Setup(p => p.EnqueueSend(It.IsAny<IPacket>(), It.IsAny<Segment>(), It.IsAny<int>()))
                .Callback<IPacket, Segment, int>((pkt, seg, sz) =>
                {
                    capturedPacket = pkt;
                    capturedSegment = seg;
                    capturedSize = sz;
                });

            mockPeer.Setup(p => p.Peer).Returns(mockIpPeer.Object);

            var peerManager = new DunePeerManager();
            peerManager.AddPeer(mockPeer.Object);

            var sessionManager = new DuneSessionManager(peerManager);
            var session = new DuneSession("default");
            var pipeline = new DuneServerPipeline(peerManager, sessionManager, session);

            // Act
            DuneServerPipeline.SerializationStage.ProcessOutbound(pipeline, mockPeer.Object.PeerId, testPacket.Object);

            // Assert — EnqueueSend was called with the correct args
            Assert.Same(testPacket.Object, capturedPacket);
            Assert.Equal(testSegment.SegmentIndex, capturedSegment!.Value.SegmentIndex);
            Assert.Equal(128, capturedSize);

            pipeline.Dispose();
        }

        // ── Correlated Packet: Routes to Correlator, Not Handler ──────────

        [Fact]
        public void FullReceivePath_CorrelatedPacketWithCorrelator_RoutesToCorrelatorNotHandler()
        {
            // Arrange
            var mockPeer = TestFactory.CreateMockManagedPeer(connected: true);
            var mockIpPeer = new Mock<IPeer>();
            mockPeer.Setup(p => p.Peer).Returns(mockIpPeer.Object);

            var correlatedPacket = CreateCorrelatedMockPacket(out var corrMock);

            bool handlerFired = false;
            Action<IPacket> handler = pkt => handlerFired = true;

            var peerManager = new DunePeerManager();
            peerManager.AddPeer(mockPeer.Object);

            var sessionManager = new DuneSessionManager(peerManager);
            var session = new DuneSession("default");
            var pipeline = new DuneServerPipeline(peerManager, sessionManager, session);

            // Wire a correlator for this peer
            var correlator = pipeline.GetOrCreateCorrelator(mockPeer.Object.PeerId);
            Assert.NotNull(correlator);

            // Act
            DuneServerPipeline.ProcessingStage.ProcessPacket(pipeline, mockPeer.Object.PeerId, correlatedPacket, handler);

            // Assert — handler was NOT called (correlator intercepted)
            Assert.False(handlerFired,
                "Handler should not have been called — correlator should have intercepted the correlated packet");

            pipeline.Dispose();
        }

        // ── Non-Correlated Packet with Correlator: Falls Through to Handler ──

        [Fact]
        public void FullReceivePath_NonCorrelatedPacketWithCorrelator_RoutesToHandler()
        {
            // Arrange
            var mockPeer = TestFactory.CreateMockManagedPeer(connected: true);
            var mockIpPeer = new Mock<IPeer>();
            mockPeer.Setup(p => p.Peer).Returns(mockIpPeer.Object);

            var testPacket = TestFactory.CreateMockPacket(packetId: 10);

            bool handlerFired = false;
            Action<IPacket> handler = pkt => handlerFired = true;

            var peerManager = new DunePeerManager();
            peerManager.AddPeer(mockPeer.Object);

            var sessionManager = new DuneSessionManager(peerManager);
            var session = new DuneSession("default");
            var pipeline = new DuneServerPipeline(peerManager, sessionManager, session);

            // Wire a correlator — should NOT affect non-correlated packets
            pipeline.GetOrCreateCorrelator(mockPeer.Object.PeerId);

            // Act
            DuneServerPipeline.ProcessingStage.ProcessPacket(pipeline, mockPeer.Object.PeerId, testPacket.Object, handler);

            // Assert — handler IS called for non-correlated packets
            Assert.True(handlerFired, "Handler should have been called for non-correlated packet even with a correlator present");

            pipeline.Dispose();
        }

        // ── Packet Handler Interception: Returns true → skip handler ──────

        [Fact]
        public void FullReceivePath_PacketHandlerIntercepts_SkipsNormalHandler()
        {
            // Arrange
            var mockPeer = TestFactory.CreateMockManagedPeer(connected: true);
            var testPacket = TestFactory.CreateMockPacket(packetId: 55);

            bool intercepted = false;
            bool normalHandlerFired = false;
            Action<IPacket> handler = pkt => normalHandlerFired = true;

            var peerManager = new DunePeerManager();
            peerManager.AddPeer(mockPeer.Object);

            var sessionManager = new DuneSessionManager(peerManager);
            var session = new DuneSession("default");
            var pipeline = new DuneServerPipeline(peerManager, sessionManager, session,
                packetHandler: (peerId, packet) =>
                {
                    intercepted = true;
                    return true; // intercept — skip normal handler
                });

            // Act
            DuneServerPipeline.ProcessingStage.ProcessPacket(pipeline, mockPeer.Object.PeerId, testPacket.Object, handler);

            // Assert — interceptor was called, normal handler was NOT
            Assert.True(intercepted, "Packet handler should have been called");
            Assert.False(normalHandlerFired, "Normal handler should NOT have been called when intercepted");

            pipeline.Dispose();
        }

        // ── Correlated Packet Without Correlator: Falls Through ───────────

        [Fact]
        public void FullReceivePath_CorrelatedPacketWithoutCorrelator_FallsThroughToHandler()
        {
            // Arrange
            var mockPeer = TestFactory.CreateMockManagedPeer(connected: true);
            var correlatedPacket = CreateCorrelatedMockPacket(out _);

            bool handlerFired = false;
            Action<IPacket> handler = pkt => handlerFired = true;

            var peerManager = new DunePeerManager();
            peerManager.AddPeer(mockPeer.Object);

            var sessionManager = new DuneSessionManager(peerManager);
            var session = new DuneSession("default");
            var pipeline = new DuneServerPipeline(peerManager, sessionManager, session);
            // No correlator wired for this peer

            // Act
            DuneServerPipeline.ProcessingStage.ProcessPacket(pipeline, mockPeer.Object.PeerId, correlatedPacket, handler);

            // Assert — without a correlator, the handler IS called (fall-through)
            Assert.True(handlerFired,
                "Handler should have been called — correlated packet with no correlator should fall through");

            pipeline.Dispose();
        }

        // ── Full Cross-Stage: Deserialize → Process → Handler (combined) ──

        [Fact]
        public void FullCrossStage_DeserializeThroughHandler_CompleteFlow()
        {
            // Arrange — simulate the full chain: decrypt→deserialize→process→handler
            var mockPeer = TestFactory.CreateMockManagedPeer(connected: true);
            var mockIpPeer = new Mock<IPeer>();
            var testPacket = TestFactory.CreateMockPacket(packetId: 77);

            bool handlerFired = false;
            IPacket? capturedPacket = null;
            mockIpPeer.Setup(p => p.DecryptAndDeserialize(It.IsAny<Segment>()))
                .Returns((ValueTuple<IPacket, Action<IPacket>>?)(new ValueTuple<IPacket, Action<IPacket>>(
                    testPacket.Object, pkt => { handlerFired = true; capturedPacket = pkt; })));

            mockPeer.Setup(p => p.Peer).Returns(mockIpPeer.Object);

            var peerManager = new DunePeerManager();
            peerManager.AddPeer(mockPeer.Object);

            var sessionManager = new DuneSessionManager(peerManager);
            var session = new DuneSession("default");
            var pipeline = new DuneServerPipeline(peerManager, sessionManager, session,
                packetHandler: (peerId, packet) =>
                {
                    handlerFired = true;
                    capturedPacket = packet;
                    return false;
                });

            // Act — full flow: ProcessInbound writes to process channel, then we read and call ProcessPacket
            var segment = TestFactory.CreateSegment(new byte[64]);
            DuneServerPipeline.SerializationStage.ProcessInbound(pipeline, mockPeer.Object.PeerId, segment);

            // Read from process channel (simulates the processing stage reading)
            var processChannel = pipeline.GetType().GetField("_processChannel",
                System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)
                ?.GetValue(pipeline) as Channel<ValueTuple<Guid, IPacket, Action<IPacket>>>;
            Assert.NotNull(processChannel);
            Assert.True(processChannel.Reader.TryRead(out var item));

            // Process the packet (simulates the processing stage calling ProcessPacket)
            DuneServerPipeline.ProcessingStage.ProcessPacket(pipeline, item.Item1, item.Item2, item.Item3);

            // Assert — the handler was called with the correct packet
            Assert.True(handlerFired, "Handler should have been called through the full flow");
            Assert.Same(testPacket.Object, capturedPacket);

            pipeline.Dispose();
        }
    }
}
