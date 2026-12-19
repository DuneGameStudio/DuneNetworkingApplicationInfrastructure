using System;
using System.Collections.Generic;
using System.Reflection;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using DuneApplication.Peer.Interfaces;
using DuneApplication.Pipeline;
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
        public void EnqueueSerialize_AfterStop_ReturnsFalse_AndRaisesEvent()
        {
            var pipeline = CreatePipeline();
            var packet = TestFactory.CreateMockPacket().Object;
            var drops = new List<PacketDropInfo>();
            pipeline.PacketDropped += d => drops.Add(d);

            pipeline.Stop();

            var result = pipeline.EnqueueSerialize(Guid.NewGuid(), packet);

            Assert.False(result);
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

            Assert.True(pipeline.EnqueueSerialize(peerId, p1));

            var channel = (Channel<ValueTuple<Guid, IPacket>>?)GetPrivateField(pipeline, "_serializeChannel")!;

            // No consumer is started: if the write could block, this call would hang the test.
            var result = pipeline.EnqueueSerialize(peerId, p2);

            Assert.False(result);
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
        public void ProcessOutbound_SerializeFailed_RaisesEvent()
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
            // return-value contract carries (the old SegmentIndex == 0 sentinel is gone).
            ipPeer.Setup(p => p.SerializeAndEncrypt(It.IsAny<IPacket>()))
                .Returns((null, DunePresentation.Packet.PacketError.SerializationError));
            peerManager.AddPeer(managed.Object);

            var packet = TestFactory.CreateMockPacket().Object;
            DuneServerPipeline.SerializationStage.ProcessOutbound(pipeline, managed.Object.PeerId, packet);

            Assert.Single(drops);
            Assert.Equal(PacketDropReason.SerializeFailed, drops[0].Reason);
            Assert.Same(packet, drops[0].Packet);

            pipeline.Dispose();
        }

        [Fact]
        public void ProcessOutbound_EnqueueSendDropped_RaisesEvent()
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

            var packet = TestFactory.CreateMockPacket().Object;
            DuneServerPipeline.SerializationStage.ProcessOutbound(pipeline, managed.Object.PeerId, packet);

            Assert.Single(drops);
            Assert.Equal(PacketDropDirection.Outbound, drops[0].Direction);
            Assert.Equal(PacketDropReason.QueueFull, drops[0].Reason);
            Assert.Same(packet, drops[0].Packet);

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
            Assert.False(result);
            Assert.Single(drops);
            Assert.Equal(PacketDropReason.PipelineStopped, drops[0].Reason);
        }

        // The library's inbound result tuple type, with the tuple element names
        // erased (names are compile-time only).
        private static ValueTuple<(IPacket, Action<IPacket>)?, DunePresentation.Packet.PacketError> RejectOutcome(
            DunePresentation.Packet.PacketError error)
            => new ValueTuple<(IPacket, Action<IPacket>)?, DunePresentation.Packet.PacketError>(null, error);

        private static Mock<IManagedPeer> AddConnectedPeerWithOutcome(
            DunePeerManager peerManager,
            ValueTuple<(IPacket, Action<IPacket>)?, DunePresentation.Packet.PacketError> outcome)
        {
            var managed = TestFactory.CreateMockManagedPeer(connected: true);
            var ipPeer = new Mock<IPeer>();
            ipPeer.Setup(p => p.IsConnected).Returns(true);
            ipPeer.Setup(p => p.DecryptAndDeserialize(It.IsAny<Segment>())).Returns(outcome);
            managed.Setup(p => p.Peer).Returns(ipPeer.Object);
            peerManager.AddPeer(managed.Object);
            return managed;
        }

        [Theory]
        [InlineData(DunePresentation.Packet.PacketError.ProtocolViolation)]
        [InlineData(DunePresentation.Packet.PacketError.RegistryError)]
        [InlineData(DunePresentation.Packet.PacketError.DeserializeError)]
        public void ProcessInbound_LibraryRejects_ReportsRejected_WithoutTouchingSegment(
            DunePresentation.Packet.PacketError error)
        {
            // Every library rejection surfaces as a Rejected drop carrying the exact
            // library error code, and the segment stays the library's to release (it
            // does so before handing back the outcome): the tracker staying false
            // proves the pipeline never double-releases.
            var peerManager = new DunePeerManager();
            var pipeline = CreatePipeline(peerManager);
            var drops = new List<PacketDropInfo>();
            pipeline.PacketDropped += d => drops.Add(d);

            var managed = AddConnectedPeerWithOutcome(peerManager, RejectOutcome(error));

            var tracker = new bool[1];
            DuneServerPipeline.SerializationStage.ProcessInbound(pipeline, managed.Object.PeerId,
                TestFactory.CreateSegment(new byte[1], tracker));

            Assert.False(tracker[0]);
            Assert.Single(drops);
            Assert.Equal(PacketDropDirection.Inbound, drops[0].Direction);
            Assert.Equal(PacketDropReason.Rejected, drops[0].Reason);
            Assert.Equal(error, drops[0].LibraryError);
            Assert.Equal(managed.Object.PeerId, drops[0].PeerId);
            Assert.Null(drops[0].Packet);

            pipeline.Dispose();
        }

        [Fact]
        public void ProcessInbound_DecoderThrows_ReportsDeserializeFailed_AndReleasesSegment()
        {
            // User codec code broke the library's never-throw contract mid-decode:
            // the exception is contained here, the segment returns to the pool
            // (release is idempotent, so this is correct on either side of the
            // library's own release point), and the drop names it DeserializeFailed.
            var peerManager = new DunePeerManager();
            var pipeline = CreatePipeline(peerManager);
            var drops = new List<PacketDropInfo>();
            pipeline.PacketDropped += d => drops.Add(d);
            var faults = new List<(string, Guid, Exception)>();
            pipeline.ErrorSink = (m, id, ex) => faults.Add((m, id, ex));

            var managed = TestFactory.CreateMockManagedPeer(connected: true);
            var ipPeer = new Mock<IPeer>();
            ipPeer.Setup(p => p.IsConnected).Returns(true);
            ipPeer.Setup(p => p.DecryptAndDeserialize(It.IsAny<Segment>()))
                .Throws(new InvalidOperationException("codec fault injection"));
            managed.Setup(p => p.Peer).Returns(ipPeer.Object);
            peerManager.AddPeer(managed.Object);

            var tracker = new bool[1];
            DuneServerPipeline.SerializationStage.ProcessInbound(pipeline, managed.Object.PeerId,
                TestFactory.CreateSegment(new byte[64], tracker));

            Assert.True(tracker[0]);
            Assert.Single(drops);
            Assert.Equal(PacketDropDirection.Inbound, drops[0].Direction);
            Assert.Equal(PacketDropReason.DeserializeFailed, drops[0].Reason);
            Assert.Equal(managed.Object.PeerId, drops[0].PeerId);
            Assert.Single(faults);
            Assert.Equal("ProcessInbound", faults[0].Item1);

            pipeline.Dispose();
        }

        [Fact]
        public void ProcessInbound_PeerKnownButDisconnected_RaisesPeerUnavailable_AndReleases()
        {
            var peerManager = new DunePeerManager();
            var pipeline = CreatePipeline(peerManager);
            var drops = new List<PacketDropInfo>();
            pipeline.PacketDropped += d => drops.Add(d);

            var managed = TestFactory.CreateMockManagedPeer(connected: false);
            peerManager.AddPeer(managed.Object);

            var tracker = new bool[1];
            var segment = TestFactory.CreateSegment(new byte[64], tracker);

            DuneServerPipeline.SerializationStage.ProcessInbound(pipeline, managed.Object.PeerId, segment);

            Assert.True(tracker[0], "segment must be released");
            Assert.Single(drops);
            Assert.Equal(PacketDropDirection.Inbound, drops[0].Direction);
            Assert.Equal(PacketDropReason.PeerUnavailable, drops[0].Reason);
            Assert.Equal(managed.Object.PeerId, drops[0].PeerId);

            pipeline.Dispose();
        }

        [Fact]
        public void ProcessInbound_ProcessQueueFull_RaisesQueueFull_CarryingThePacket()
        {
            var peerManager = new DunePeerManager();
            var pipeline = CreatePipeline(peerManager, processCapacity: 1);
            var drops = new List<PacketDropInfo>();
            pipeline.PacketDropped += d => drops.Add(d);

            var managed = TestFactory.CreateMockManagedPeer(connected: true);
            var ipPeer = new Mock<IPeer>();
            managed.Setup(p => p.Peer).Returns(ipPeer.Object);
            var packet = TestFactory.CreateMockPacket().Object;
            ipPeer.Setup(p => p.DecryptAndDeserialize(It.IsAny<Segment>()))
                .Returns(new ValueTuple<(IPacket, Action<IPacket>)?, DunePresentation.Packet.PacketError>(
                    new ValueTuple<IPacket, Action<IPacket>>(packet, _ => { }),
                    DunePresentation.Packet.PacketError.None));
            peerManager.AddPeer(managed.Object);

            // Fill the processing channel so the handoff is refused.
            var processChannel = (Channel<ValueTuple<Guid, IPacket, Action<IPacket>>>)GetPrivateField(pipeline, "_processChannel")!;
            Assert.True(processChannel.Writer.TryWrite((Guid.NewGuid(), TestFactory.CreateMockPacket().Object, _ => { })));

            DuneServerPipeline.SerializationStage.ProcessInbound(pipeline, managed.Object.PeerId,
                TestFactory.CreateSegment(new byte[64]));

            Assert.Single(drops);
            Assert.Equal(PacketDropReason.QueueFull, drops[0].Reason);
            Assert.Equal(PacketDropDirection.Inbound, drops[0].Direction);
            Assert.Same(packet, drops[0].Packet);

            pipeline.Dispose();
        }

        [Fact]
        public void ProcessOutbound_SerializeThrows_RaisesSerializeFailed_AndLogs()
        {
            var peerManager = new DunePeerManager();
            var pipeline = CreatePipeline(peerManager);
            var drops = new List<PacketDropInfo>();
            pipeline.PacketDropped += d => drops.Add(d);
            var errors = new List<(string, Guid, Exception)>();
            pipeline.ErrorSink = (m, id, ex) => errors.Add((m, id, ex));

            var managed = TestFactory.CreateMockManagedPeer(connected: true);
            var ipPeer = new Mock<IPeer>();
            managed.Setup(p => p.Peer).Returns(ipPeer.Object);
            ipPeer.Setup(p => p.SerializeAndEncrypt(It.IsAny<IPacket>()))
                .Throws(new InvalidOperationException("codec boom"));
            peerManager.AddPeer(managed.Object);

            var packet = TestFactory.CreateMockPacket().Object;
            DuneServerPipeline.SerializationStage.ProcessOutbound(pipeline, managed.Object.PeerId, packet);

            Assert.Single(drops);
            Assert.Equal(PacketDropReason.SerializeFailed, drops[0].Reason);
            Assert.Single(errors);
            Assert.Equal("ProcessOutbound", errors[0].Item1);

            pipeline.Dispose();
        }

        [Fact]
        public void DrainInbound_ReleasesAllQueuedSegments()
        {
            // The exit-path drain is the ownership backstop: every segment still
            // queued when the inbound loop leaves must go back to the pool.
            var pipeline = CreatePipeline();
            var channel = (Channel<ValueTuple<Guid, Segment>>)GetPrivateField(pipeline, "_deserializeChannel")!;
            var t1 = new bool[1];
            var t2 = new bool[1];
            Assert.True(channel.Writer.TryWrite((Guid.NewGuid(), TestFactory.CreateSegment(new byte[64], t1))));
            Assert.True(channel.Writer.TryWrite((Guid.NewGuid(), TestFactory.CreateSegment(new byte[32], t2))));

            var drain = typeof(DuneServerPipeline.SerializationStage).GetMethod("DrainInbound",
                System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Static)!;
            drain.Invoke(null, new object[] { pipeline });

            Assert.True(t1[0], "first queued segment must be released");
            Assert.True(t2[0], "second queued segment must be released");
            pipeline.Dispose();
        }

        [Fact]
        public void ErrorSink_HandlerThrows_DropReportStillRaised()
        {
            var peerManager = new DunePeerManager();
            var pipeline = CreatePipeline(peerManager);
            pipeline.ErrorSink = (_, _, _) => throw new InvalidOperationException("sink boom");

            var managed = TestFactory.CreateMockManagedPeer(connected: true);
            var ipPeer = new Mock<IPeer>();
            managed.Setup(p => p.Peer).Returns(ipPeer.Object);
            ipPeer.Setup(p => p.SerializeAndEncrypt(It.IsAny<IPacket>()))
                .Throws(new InvalidOperationException("codec boom"));
            peerManager.AddPeer(managed.Object);

            var drops = new List<PacketDropInfo>();
            pipeline.PacketDropped += d => drops.Add(d);

            // The sink throw happens inside LogPipelineError on the catch path; the
            // drop report after it must still be raised and the call must not throw.
            DuneServerPipeline.SerializationStage.ProcessOutbound(pipeline, managed.Object.PeerId,
                TestFactory.CreateMockPacket().Object);

            Assert.Single(drops);
            pipeline.Dispose();
        }


    }
}
