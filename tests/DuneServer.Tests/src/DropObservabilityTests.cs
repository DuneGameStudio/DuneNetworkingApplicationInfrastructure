using System;
using System.Collections.Generic;
using System.Reflection;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using DuneApplication.Peer.Interfaces;
using DuneApplication.Pipeline;
using DuneApplication.RequestResponse;
using DuneApplication.RequestResponse.Interfaces;
using DuneApplication.Session;
using DuneApplication.Session.Interfaces;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer.Interfaces;
using DuneServer;
using DuneTestingHelpers;
using DuneTransport.BufferManager;
using Moq;
using Xunit;

namespace DuneServer.Tests
{
    public class DropObservabilityTests
    {
        private sealed class CorrelatedTestPacket : IPacket, ICorrelatedPacket
        {
            public int CorrelationId { get; set; }
            public ushort PacketId => 0x0010;
            public Segment segment { get; set; }
            public int PacketSize { get; set; } = 16;
            public void WriteFieldsToBuffer(Span<byte> buffer, out int bytesWritten) => bytesWritten = 0;
            public bool ReadFieldsFromBuffer(ReadOnlySpan<byte> buffer, int length) => true;
        }

        private static DuneServerPipeline CreatePipeline(IPeerManager? peerManager = null,
            int deserializeCapacity = 1024, int processCapacity = 1024, int serializeCapacity = 1024)
        {
            peerManager ??= new DunePeerManager();
            return new DuneServerPipeline(peerManager, new DuneSessionManager(peerManager),
                new DuneSession("default"), null, deserializeCapacity, processCapacity, serializeCapacity);
        }

        private static object? GetPrivateField(object obj, string name) =>
            obj.GetType().GetField(name, BindingFlags.NonPublic | BindingFlags.Instance)?.GetValue(obj);


        [Fact]
        public void EnqueueSerialize_AfterStop_FailsWithSendDropped_AndRaisesEvent()
        {
            var pipeline = CreatePipeline();
            var packet = TestFactory.CreateMockPacket().Object;
            var drops = new List<PacketDropInfo>();
            pipeline.PacketDropped += d => drops.Add(d);

            pipeline.Stop(); 

            var result = pipeline.EnqueueSerialize(Guid.NewGuid(), packet);

            Assert.Equal(CorrelationFailureReason.SendDropped, result);
            Assert.Single(drops);
            Assert.Equal(PacketDropDirection.Outbound, drops[0].Direction);
            Assert.Equal(PacketDropReason.PipelineStopped, drops[0].Reason);
            Assert.Same(packet, drops[0].Packet);

            pipeline.Dispose();
        }

        [Fact]
        public void EnqueueSerialize_FullChannel_DropsWithObservability_DoesNotBlock()
        {
            var pipeline = CreatePipeline(serializeCapacity: 1);
            var drops = new List<PacketDropInfo>();
            pipeline.PacketDropped += d => drops.Add(d);

            var p1 = TestFactory.CreateMockPacket(1).Object;
            var p2 = TestFactory.CreateMockPacket(2).Object;
            var peerId = Guid.NewGuid();

            Assert.Null(pipeline.EnqueueSerialize(peerId, p1));

            var channel = (Channel<ValueTuple<Guid, IPacket>>?)GetPrivateField(pipeline, "_serializeChannel")!;

            // No consumer is started: if the write could block, this call would hang the test.
            var result = pipeline.EnqueueSerialize(peerId, p2);

            Assert.Equal(CorrelationFailureReason.SendDropped, result);
            Assert.Single(drops);
            Assert.Equal(PacketDropDirection.Outbound, drops[0].Direction);
            Assert.Equal(PacketDropReason.QueueFull, drops[0].Reason);
            Assert.Equal(peerId, drops[0].PeerId);
            Assert.Same(p2, drops[0].Packet);

            // Only p1 remains queued; the dropped p2 was not delivered.
            Assert.True(channel.Reader.TryRead(out var first));
            Assert.Same(p1, first.Item2);
            Assert.False(channel.Reader.TryRead(out _));

            pipeline.Dispose();
        }

        [Fact]
        public void EnqueueDeserialize_FullChannel_ReleasesSegment_RaisesQueueFullEvent()
        {
            var pipeline = CreatePipeline(deserializeCapacity: 1);
            var drops = new List<PacketDropInfo>();
            pipeline.PacketDropped += d => drops.Add(d);

            var channel = (Channel<ValueTuple<Guid, Segment>>?)GetPrivateField(pipeline, "_deserializeChannel")!;
            var peerId = Guid.NewGuid();
            Assert.True(channel.Writer.TryWrite((peerId, TestFactory.CreateSegment(new byte[64])))); 

            var tracker = new bool[1];
            var segment = TestFactory.CreateSegment(new byte[64], tracker);

            pipeline.EnqueueDeserialize(peerId, segment);

            Assert.True(tracker[0]);
            Assert.Single(drops);
            Assert.Equal(PacketDropDirection.Inbound, drops[0].Direction);
            Assert.Equal(PacketDropReason.QueueFull, drops[0].Reason);
            Assert.Null(drops[0].Packet);
            Assert.Equal(peerId, drops[0].PeerId);

            pipeline.Dispose();
        }


        [Fact]
        public void ProcessInbound_ProcessChannelFull_CorrelatedResponse_FailsPendingWithReceiveDropped()
        {
            var peerManager = new DunePeerManager();
            var pipeline = CreatePipeline(peerManager, processCapacity: 1);
            var drops = new List<PacketDropInfo>();
            pipeline.PacketDropped += d => drops.Add(d);

            var managed = TestFactory.CreateMockManagedPeer(connected: true);
            var ipPeer = new Mock<IPeer>();
            ipPeer.Setup(p => p.IsConnected).Returns(true);
            managed.Setup(p => p.Peer).Returns(ipPeer.Object);
            peerManager.AddPeer(managed.Object);

            var correlator = pipeline.GetOrCreateCorrelator(managed.Object.PeerId) as RequestCorrelator;
            Assert.NotNull(correlator);

            var results = new List<CorrelationResult<CorrelatedTestPacket>>();
            var request = new CorrelatedTestPacket();
            correlator!.SendRequest<CorrelatedTestPacket, CorrelatedTestPacket>(
                request, TimeSpan.FromMinutes(5), r => results.Add(r)); 
            var correlationId = request.CorrelationId;

            var channel = (Channel<ValueTuple<Guid, IPacket, Action<IPacket>>>?)GetPrivateField(pipeline, "_processChannel")!;
            Assert.True(channel.Writer.TryWrite((managed.Object.PeerId, (IPacket)new CorrelatedTestPacket(), null!))); 

            var response = new CorrelatedTestPacket { CorrelationId = correlationId };
            ipPeer.Setup(p => p.DecryptAndDeserialize(It.IsAny<Segment>()))
                .Returns(((ValueTuple<IPacket, Action<IPacket>>?)(response, _ => { }), default(DunePresentation.Packet.PacketError)));

            DuneServerPipeline.SerializationStage.ProcessInbound(pipeline, managed.Object.PeerId, TestFactory.CreateSegment(new byte[64]));

            Assert.Single(results);
            Assert.False(results[0].Success);
            Assert.Equal(CorrelationFailureReason.ReceiveDropped, results[0].FailureReason);
            Assert.Equal(0, correlator.PendingCount);

            Assert.Single(drops);
            Assert.Equal(PacketDropDirection.Inbound, drops[0].Direction);
            Assert.Equal(PacketDropReason.QueueFull, drops[0].Reason);
            Assert.Same(response, drops[0].Packet);

            pipeline.Dispose();
        }


        [Fact]
        public void ProcessOutbound_PeerUnknown_RaisesPeerUnavailableEvent()
        {
            var pipeline = CreatePipeline();
            var drops = new List<PacketDropInfo>();
            pipeline.PacketDropped += d => drops.Add(d);

            var packet = TestFactory.CreateMockPacket().Object;
            DuneServerPipeline.SerializationStage.ProcessOutbound(pipeline, Guid.NewGuid(), packet);

            Assert.Single(drops);
            Assert.Equal(PacketDropDirection.Outbound, drops[0].Direction);
            Assert.Equal(PacketDropReason.PeerUnavailable, drops[0].Reason);
            Assert.Same(packet, drops[0].Packet);

            pipeline.Dispose();
        }

        [Fact]
        public void ProcessOutbound_SerializeFailed_FailsPendingWithSerializationError_RaisesEvent()
        {
            var peerManager = new DunePeerManager();
            var pipeline = CreatePipeline(peerManager);
            var drops = new List<PacketDropInfo>();
            pipeline.PacketDropped += d => drops.Add(d);

            var managed = TestFactory.CreateMockManagedPeer(connected: true);
            var ipPeer = new Mock<IPeer>();
            ipPeer.Setup(p => p.IsConnected).Returns(true);
            managed.Setup(p => p.Peer).Returns(ipPeer.Object);
            // The null segment is the failure sentinel; the returned reason is what the
            // new return-value contract carries (the old SegmentIndex == 0 sentinel is gone).
            ipPeer.Setup(p => p.SerializeAndEncrypt(It.IsAny<IPacket>()))
                .Returns((null, DunePresentation.Packet.PacketError.SerializationError));
            peerManager.AddPeer(managed.Object);

            var correlator = pipeline.GetOrCreateCorrelator(managed.Object.PeerId) as RequestCorrelator;
            Assert.NotNull(correlator);
            var results = new List<CorrelationResult<CorrelatedTestPacket>>();
            var request = new CorrelatedTestPacket();
            correlator!.SendRequest<CorrelatedTestPacket, CorrelatedTestPacket>(
                request, TimeSpan.FromMinutes(5), r => results.Add(r));

            DuneServerPipeline.SerializationStage.ProcessOutbound(pipeline, managed.Object.PeerId, request);

            Assert.Single(results);
            Assert.False(results[0].Success);
            Assert.Equal(CorrelationFailureReason.SerializationError, results[0].FailureReason);

            Assert.Single(drops);
            Assert.Equal(PacketDropReason.SerializeFailed, drops[0].Reason);
            Assert.Same(request, drops[0].Packet);

            pipeline.Dispose();
        }

        [Fact]
        public void ProcessOutbound_EnqueueSendDropped_FailsPendingWithSendDropped_RaisesEvent()
        {
            var peerManager = new DunePeerManager();
            var pipeline = CreatePipeline(peerManager);
            var drops = new List<PacketDropInfo>();
            pipeline.PacketDropped += d => drops.Add(d);

            var managed = TestFactory.CreateMockManagedPeer(connected: true);
            var ipPeer = new Mock<IPeer>();
            ipPeer.Setup(p => p.IsConnected).Returns(true);
            managed.Setup(p => p.Peer).Returns(ipPeer.Object);
            ipPeer.Setup(p => p.SerializeAndEncrypt(It.IsAny<IPacket>()))
                .Returns((TestFactory.CreateSegment(new byte[64]), default(DunePresentation.Packet.PacketError)));
            managed.Setup(p => p.EnqueueSend(It.IsAny<IPacket>(), It.IsAny<Segment>(), It.IsAny<int>()))
                .Returns(false);
            peerManager.AddPeer(managed.Object);

            var correlator = pipeline.GetOrCreateCorrelator(managed.Object.PeerId) as RequestCorrelator;
            Assert.NotNull(correlator);
            var results = new List<CorrelationResult<CorrelatedTestPacket>>();
            var request = new CorrelatedTestPacket();
            correlator!.SendRequest<CorrelatedTestPacket, CorrelatedTestPacket>(
                request, TimeSpan.FromMinutes(5), r => results.Add(r));

            DuneServerPipeline.SerializationStage.ProcessOutbound(pipeline, managed.Object.PeerId, request);

            Assert.Single(results);
            Assert.False(results[0].Success);
            Assert.Equal(CorrelationFailureReason.SendDropped, results[0].FailureReason);

            Assert.Single(drops);
            Assert.Equal(PacketDropDirection.Outbound, drops[0].Direction);
            Assert.Equal(PacketDropReason.QueueFull, drops[0].Reason);
            Assert.Same(request, drops[0].Packet);

            pipeline.Dispose();
        }


        [Fact]
        public void PacketDropped_HandlerThrows_PipelineUnaffected()
        {
            var pipeline = CreatePipeline(deserializeCapacity: 1);
            var channel = (Channel<ValueTuple<Guid, Segment>>?)GetPrivateField(pipeline, "_deserializeChannel")!;
            Assert.True(channel.Writer.TryWrite((Guid.NewGuid(), TestFactory.CreateSegment(new byte[64]))));

            pipeline.PacketDropped += _ => throw new InvalidOperationException("observer boom");

            var tracker = new bool[1];
            pipeline.EnqueueDeserialize(Guid.NewGuid(), TestFactory.CreateSegment(new byte[64], tracker));
            pipeline.Stop();

            Assert.True(tracker[0]); 
            pipeline.Dispose();
        }

        [Fact]
        public void Dispose_WithoutStop_CompletesChannels_EnqueueSerializeFailsInsteadOfHanging()
        {
            var pipeline = CreatePipeline();

            pipeline.Dispose(); 

            var drops = new List<PacketDropInfo>();
            pipeline.PacketDropped += d => drops.Add(d);

            var result = pipeline.EnqueueSerialize(Guid.NewGuid(), TestFactory.CreateMockPacket().Object);
            Assert.Equal(CorrelationFailureReason.SendDropped, result);
            Assert.Single(drops);
            Assert.Equal(PacketDropReason.PipelineStopped, drops[0].Reason);
        }
    }
}
