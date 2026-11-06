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
    public class PipelineIntegrationTests
    {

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


        [Fact]
        public void FullReceivePath_ProcessInbound_RoutesToProcessChannel()
        {
            var mockPeer = TestFactory.CreateMockManagedPeer(connected: true);
            var mockIpPeer = new Mock<IPeer>();
            var testPacket = TestFactory.CreateMockPacket(packetId: 42);

            var handlerCalled = new TaskCompletionSource<IPacket>();
            mockIpPeer.Setup(p => p.DecryptAndDeserialize(It.IsAny<Segment>()))
                .Returns(((ValueTuple<IPacket, Action<IPacket>>?)(new ValueTuple<IPacket, Action<IPacket>>(
                    testPacket.Object, pkt => handlerCalled.TrySetResult(pkt))), default(DunePresentation.Packet.PacketError)));

            mockPeer.Setup(p => p.Peer).Returns(mockIpPeer.Object);

            var peerManager = new DunePeerManager();
            peerManager.AddPeer(mockPeer.Object);

            var sessionManager = new DuneSessionManager(peerManager);
            var session = new DuneSession("default");
            var pipeline = new DuneServerPipeline(peerManager, sessionManager, session);

            var segment = TestFactory.CreateSegment(new byte[64]);
            DuneServerPipeline.SerializationStage.ProcessInbound(pipeline, mockPeer.Object.PeerId, segment);

            var processChannel = pipeline.GetType().GetField("_processChannel",
                System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)
                ?.GetValue(pipeline) as Channel<ValueTuple<Guid, IPacket, Action<IPacket>>>;
            Assert.NotNull(processChannel);
            Assert.True(processChannel.Reader.TryRead(out var item));
            Assert.Equal(mockPeer.Object.PeerId, item.Item1);
            Assert.Same(testPacket.Object, item.Item2);

            item.Item3!(testPacket.Object);
            var result = handlerCalled.Task.WaitAsync(TimeSpan.FromSeconds(5)).Result;
            Assert.Same(testPacket.Object, result);

            pipeline.Dispose();
        }


        [Fact]
        public void FullReceivePath_ProcessPacket_CallsHandlerForNonCorrelated()
        {
            var mockPeer = TestFactory.CreateMockManagedPeer(connected: true);
            var testPacket = TestFactory.CreateMockPacket(packetId: 10);
            bool handlerFired = false;
            Action<IPacket> handler = pkt => handlerFired = true;

            var peerManager = new DunePeerManager();
            peerManager.AddPeer(mockPeer.Object);

            var sessionManager = new DuneSessionManager(peerManager);
            var session = new DuneSession("default");
            var pipeline = new DuneServerPipeline(peerManager, sessionManager, session);

            DuneServerPipeline.ProcessingStage.ProcessPacket(pipeline, mockPeer.Object.PeerId, testPacket.Object, handler);

            Assert.True(handlerFired, "Handler should have been called for non-correlated packet");

            pipeline.Dispose();
        }


        [Fact]
        public void FullSendPath_ProcessOutbound_SerializesAndEnqueues()
        {
            var mockPeer = TestFactory.CreateMockManagedPeer(connected: true);
            var mockIpPeer = new Mock<IPeer>();
            var testPacket = TestFactory.CreateMockPacket(packetId: 7);
            testPacket.Setup(p => p.PacketSize).Returns(128);

            var sendTracker = new bool[1];
            var testSegment = TestFactory.CreateSegment(new byte[128], sendTracker);
            mockIpPeer.Setup(p => p.SerializeAndEncrypt(It.IsAny<IPacket>()))
                .Returns((testSegment, default(DunePresentation.Packet.PacketError)));

            IPacket? capturedPacket = null;
            Segment? capturedSegment = null;
            int capturedSize = -1;
            mockPeer.Setup(p => p.EnqueueSend(It.IsAny<IPacket>(), It.IsAny<Segment>(), It.IsAny<int>()))
                .Callback<IPacket, Segment, int>((pkt, seg, sz) =>
                {
                    capturedPacket = pkt;
                    capturedSegment = seg;
                    capturedSize = sz;
                })
                .Returns(true); 

            mockPeer.Setup(p => p.Peer).Returns(mockIpPeer.Object);

            var peerManager = new DunePeerManager();
            peerManager.AddPeer(mockPeer.Object);

            var sessionManager = new DuneSessionManager(peerManager);
            var session = new DuneSession("default");
            var pipeline = new DuneServerPipeline(peerManager, sessionManager, session);

            DuneServerPipeline.SerializationStage.ProcessOutbound(pipeline, mockPeer.Object.PeerId, testPacket.Object);

            Assert.Same(testPacket.Object, capturedPacket);
            Assert.Equal(testSegment.SegmentIndex, capturedSegment!.Value.SegmentIndex);
            Assert.Equal(128, capturedSize);

            pipeline.Dispose();
        }


        [Fact]
        public void FullReceivePath_CorrelatedPacketWithCorrelator_RoutesToCorrelatorNotHandler()
        {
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

            var correlator = pipeline.GetOrCreateCorrelator(mockPeer.Object.PeerId);
            Assert.NotNull(correlator);

            DuneServerPipeline.ProcessingStage.ProcessPacket(pipeline, mockPeer.Object.PeerId, correlatedPacket, handler);

            Assert.False(handlerFired,
                "Handler should not have been called — correlator should have intercepted the correlated packet");

            pipeline.Dispose();
        }


        [Fact]
        public void FullReceivePath_NonCorrelatedPacketWithCorrelator_RoutesToHandler()
        {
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

            pipeline.GetOrCreateCorrelator(mockPeer.Object.PeerId);

            DuneServerPipeline.ProcessingStage.ProcessPacket(pipeline, mockPeer.Object.PeerId, testPacket.Object, handler);

            Assert.True(handlerFired, "Handler should have been called for non-correlated packet even with a correlator present");

            pipeline.Dispose();
        }


        [Fact]
        public void FullReceivePath_PacketHandlerIntercepts_SkipsNormalHandler()
        {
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
                    return true; 
                });

            DuneServerPipeline.ProcessingStage.ProcessPacket(pipeline, mockPeer.Object.PeerId, testPacket.Object, handler);

            Assert.True(intercepted, "Packet handler should have been called");
            Assert.False(normalHandlerFired, "Normal handler should NOT have been called when intercepted");

            pipeline.Dispose();
        }


        [Fact]
        public void FullReceivePath_CorrelatedPacketWithoutCorrelator_FallsThroughToHandler()
        {
            var mockPeer = TestFactory.CreateMockManagedPeer(connected: true);
            var correlatedPacket = CreateCorrelatedMockPacket(out _);

            bool handlerFired = false;
            Action<IPacket> handler = pkt => handlerFired = true;

            var peerManager = new DunePeerManager();
            peerManager.AddPeer(mockPeer.Object);

            var sessionManager = new DuneSessionManager(peerManager);
            var session = new DuneSession("default");
            var pipeline = new DuneServerPipeline(peerManager, sessionManager, session);

            DuneServerPipeline.ProcessingStage.ProcessPacket(pipeline, mockPeer.Object.PeerId, correlatedPacket, handler);

            Assert.True(handlerFired,
                "Handler should have been called — correlated packet with no correlator should fall through");

            pipeline.Dispose();
        }


        [Fact]
        public void FullCrossStage_DeserializeThroughHandler_CompleteFlow()
        {
            var mockPeer = TestFactory.CreateMockManagedPeer(connected: true);
            var mockIpPeer = new Mock<IPeer>();
            var testPacket = TestFactory.CreateMockPacket(packetId: 77);

            bool handlerFired = false;
            IPacket? capturedPacket = null;
            mockIpPeer.Setup(p => p.DecryptAndDeserialize(It.IsAny<Segment>()))
                .Returns(((ValueTuple<IPacket, Action<IPacket>>?)(new ValueTuple<IPacket, Action<IPacket>>(
                    testPacket.Object, pkt => { handlerFired = true; capturedPacket = pkt; })), default(DunePresentation.Packet.PacketError)));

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

            var segment = TestFactory.CreateSegment(new byte[64]);
            DuneServerPipeline.SerializationStage.ProcessInbound(pipeline, mockPeer.Object.PeerId, segment);

            var processChannel = pipeline.GetType().GetField("_processChannel",
                System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)
                ?.GetValue(pipeline) as Channel<ValueTuple<Guid, IPacket, Action<IPacket>>>;
            Assert.NotNull(processChannel);
            Assert.True(processChannel.Reader.TryRead(out var item));

            DuneServerPipeline.ProcessingStage.ProcessPacket(pipeline, item.Item1, item.Item2, item.Item3);

            Assert.True(handlerFired, "Handler should have been called through the full flow");
            Assert.Same(testPacket.Object, capturedPacket);

            pipeline.Dispose();
        }
    }
}
