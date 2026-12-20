using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Reflection;
using System.Threading;
using System.Threading.Channels;
using DuneApplication.Peer;
using DuneApplication.Pipeline;
using DunePresentation.Packet;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer.Interfaces;
using DuneTransport.BufferManager;
using DuneTransport.Transport;
using DuneTransport.Transport.Interface;
using DuneTestingHelpers;
using Moq;
using Xunit;

namespace DuneClient.Tests
{
    /// <summary>
    /// Receive-path contract tests for the client pipeline: every outcome of one
    /// received segment — queued, refused by a full or closed queue, rejected by the
    /// library, or faulted by user code — has a named report and a defined segment
    /// ownership, and none of it can tear the pipeline down. Everything is driven
    /// through the real wiring: Start binds the pipeline to the mock transport, and
    /// the scenarios raise (or invoke) the transport's receive callbacks the same way
    /// the socket-completion thread does.
    /// </summary>
    public class DuneClientPipelineDropTests
    {
        private const int ChannelCapacity = 1024;

        private static ValueTuple<(IPacket, Action<IPacket>)?, PacketError> RejectOutcome(PacketError error)
            => new ValueTuple<(IPacket, Action<IPacket>)?, PacketError>(null, error);

        private static ValueTuple<(IPacket, Action<IPacket>)?, PacketError> OkOutcome()
            => new ValueTuple<(IPacket, Action<IPacket>)?, PacketError>(
                new ValueTuple<IPacket, Action<IPacket>>(new Mock<IPacket>().Object, _ => { }),
                PacketError.None);

        private static bool WaitUntil(Func<bool> condition, int timeoutMs = 5000)
        {
            var sw = Stopwatch.StartNew();
            while (sw.ElapsedMilliseconds < timeoutMs)
            {
                if (condition()) return true;
                Thread.Sleep(5);
            }
            return condition();
        }

        private static object? GetGeneration(DuneClientPipeline pipeline)
            => typeof(DuneClientPipeline)
                .GetField("_generation", BindingFlags.NonPublic | BindingFlags.Instance)!
                .GetValue(pipeline);

        private static object RequireGeneration(DuneClientPipeline pipeline)
            => GetGeneration(pipeline) ?? throw new InvalidOperationException("pipeline has no generation");

        private static T GetGenerationMember<T>(object generation, string name)
        {
            var t = generation.GetType();
            var prop = t.GetProperty(name, BindingFlags.Public | BindingFlags.Instance);
            if (prop != null) return (T)prop.GetValue(generation)!;
            var field = t.GetField(name, BindingFlags.NonPublic | BindingFlags.Instance)
                ?? throw new InvalidOperationException($"{name} not found on {t.Name}");
            return (T)field.GetValue(generation)!;
        }

        /// <summary>
        /// Builds a connected managed peer over a mock transport whose receive
        /// events the test can raise, plus the DecryptAndDeserialize outcome the
        /// pipeline's loop will see.
        /// </summary>
        private static (Mock<ITransport> Transport, DuneManagedPeer Managed, Mock<IPeer> Peer) CreateWiring(
            Func<ValueTuple<(IPacket, Action<IPacket>)?, PacketError>> outcome)
        {
            var transport = TestFactory.CreateMockTransport(connected: true);
            var connection = TestFactory.CreateMockConnection(transport.Object);
            var peer = new Mock<IPeer>();
            peer.Setup(p => p.IsConnected).Returns(true);
            peer.Setup(p => p.Connection).Returns(connection.Object);
            peer.Setup(p => p.DecryptAndDeserialize(It.IsAny<Segment>()))
                .Returns(() => outcome());
            return (transport, new DuneManagedPeer(peer.Object), peer);
        }

        [Fact]
        public void Deliver_ChannelFull_ReleasesSegment_RaisesQueueFull()
        {
            var gate = new ManualResetEventSlim(false);
            var firstCall = 1;
            var parked = 0;
            Func<ValueTuple<(IPacket, Action<IPacket>)?, PacketError>> outcome = () =>
            {
                if (Interlocked.Exchange(ref firstCall, 0) == 1)
                {
                    Volatile.Write(ref parked, 1);
                    gate.Wait(TimeSpan.FromSeconds(10));
                }
                return OkOutcome();
            };

            var (transport, managed, _) = CreateWiring(outcome);
            var pipeline = new DuneClientPipeline();
            var drops = new ConcurrentQueue<PacketDropInfo>();
            pipeline.PacketDropped += d => drops.Enqueue(d);
            pipeline.Start(managed);

            var filler = TestFactory.CreateSegment(new byte[64]);
            var tracker = new bool[1];
            var overflow = TestFactory.CreateSegment(new byte[64], tracker);

            transport.Raise(t => t.OnPacketReceived += null, transport.Object, filler);
            Assert.True(WaitUntil(() => Volatile.Read(ref parked) == 1), "loop must park on item 1");
            for (var i = 0; i < ChannelCapacity; i++)
                transport.Raise(t => t.OnPacketReceived += null, transport.Object, filler);

            transport.Raise(t => t.OnPacketReceived += null, transport.Object, overflow);

            Assert.True(WaitUntil(() => tracker[0]), "overflow segment must be released");
            Assert.True(WaitUntil(() => !drops.IsEmpty), "overflow must be reported");
            Assert.True(drops.TryDequeue(out var drop));
            Assert.Equal(PacketDropDirection.Inbound, drop.Direction);
            Assert.Equal(PacketDropReason.QueueFull, drop.Reason);
            Assert.Equal(managed.PeerId, drop.PeerId);
            Assert.Null(drop.Packet);
            Assert.True(drops.IsEmpty);

            gate.Set();
            pipeline.Stop();
            pipeline.Dispose();
            managed.Dispose();
        }

        [Fact]
        public void LateDelivery_AfterStop_ReleasesAndReportsPipelineStopped_ForThatGeneration()
        {
            var (transport, managed, _) = CreateWiring(OkOutcome);
            var pipeline = new DuneClientPipeline();
            var drops = new ConcurrentQueue<PacketDropInfo>();
            pipeline.PacketDropped += d => drops.Enqueue(d);
            pipeline.Start(managed);

            var inFlight = GetGenerationMember<Action<ITransport, Segment>>(RequireGeneration(pipeline), "OnPacketReceived");

            pipeline.Stop();

            var tracker = new bool[1];
            inFlight(transport.Object, TestFactory.CreateSegment(new byte[64], tracker));

            Assert.True(tracker[0], "late delivery must release its segment");
            Assert.Single(drops);
            drops.TryDequeue(out var drop);
            Assert.Equal(PacketDropDirection.Inbound, drop.Direction);
            Assert.Equal(PacketDropReason.PipelineStopped, drop.Reason);
            Assert.Equal(managed.PeerId, drop.PeerId);

            pipeline.Dispose();
            managed.Dispose();
        }

        [Fact]
        public void LateDelivery_OldGeneration_AfterReconnect_LandsOnOldGeneration_NotNewOne()
        {
            var (transport1, managed1, _) = CreateWiring(OkOutcome);
            var pipeline = new DuneClientPipeline();
            pipeline.Start(managed1);

            var oldDelegate = GetGenerationMember<Action<ITransport, Segment>>(RequireGeneration(pipeline), "OnPacketReceived");

            var (transport2, managed2, _) = CreateWiring(OkOutcome);
            var delivered = new ConcurrentQueue<IPacket>();
            pipeline.PacketHandler = p => delivered.Enqueue(p);
            pipeline.Start(managed2);

            var tracker = new bool[1];
            oldDelegate(transport1.Object, TestFactory.CreateSegment(new byte[64], tracker));

            Assert.True(tracker[0], "the old generation's segment must be released");

            var drops = new ConcurrentQueue<PacketDropInfo>();
            pipeline.PacketDropped += d => drops.Enqueue(d);
            oldDelegate(transport1.Object, TestFactory.CreateSegment(new byte[64]));

            Assert.True(WaitUntil(() => !drops.IsEmpty));
            drops.TryDequeue(out var drop);
            Assert.Equal(PacketDropReason.PipelineStopped, drop.Reason);
            Assert.Equal(managed1.PeerId, drop.PeerId);

            var dropsAfter = drops.Count;
            transport2.Raise(t => t.OnPacketReceived += null, transport2.Object,
                TestFactory.CreateSegment(new byte[64]));
            Assert.True(WaitUntil(() => !delivered.IsEmpty), "new generation must still deliver");
            Assert.Equal(dropsAfter, drops.Count);

            pipeline.Stop();
            pipeline.Dispose();
            managed1.Dispose();
            managed2.Dispose();
        }

        [Theory]
        [InlineData(PacketError.ProtocolViolation)]
        [InlineData(PacketError.RegistryError)]
        [InlineData(PacketError.DeserializeError)]
        public void ProcessInbound_LibraryRejects_ReportsRejected_WithoutTouchingSegment(PacketError error)
        {
            var (transport, managed, _) = CreateWiring(() => RejectOutcome(error));
            var pipeline = new DuneClientPipeline();
            var drops = new ConcurrentQueue<PacketDropInfo>();
            pipeline.PacketDropped += d => drops.Enqueue(d);
            pipeline.Start(managed);

            var tracker = new bool[1];
            transport.Raise(t => t.OnPacketReceived += null, transport.Object,
                TestFactory.CreateSegment(new byte[64], tracker));

            Assert.True(WaitUntil(() => !drops.IsEmpty), "rejection must be reported");
            drops.TryDequeue(out var drop);
            Assert.Equal(PacketDropDirection.Inbound, drop.Direction);
            Assert.Equal(PacketDropReason.Rejected, drop.Reason);
            Assert.Equal(error, drop.LibraryError);
            Assert.Equal(managed.PeerId, drop.PeerId);
            Assert.Null(drop.Packet);
            Thread.Sleep(100);
            Assert.True(drops.IsEmpty, "exactly one report for one segment");

            pipeline.Stop();
            pipeline.Dispose();
            managed.Dispose();
        }

        [Fact]
        public void ProcessInbound_DecoderThrows_ReportsDeserializeFailed_ReleasesSegment_AndLoopSurvives()
        {
            var throwNext = 1;
            Func<ValueTuple<(IPacket, Action<IPacket>)?, PacketError>> outcome = () =>
            {
                if (Interlocked.Exchange(ref throwNext, 0) == 1)
                    throw new InvalidOperationException("codec fault injection");
                return OkOutcome();
            };

            var (transport, managed, _) = CreateWiring(outcome);
            var pipeline = new DuneClientPipeline();
            var drops = new ConcurrentQueue<PacketDropInfo>();
            pipeline.PacketDropped += d => drops.Enqueue(d);
            var errors = new ConcurrentQueue<(string, Guid, Exception)>();
            pipeline.ErrorSink = (m, id, ex) => errors.Enqueue((m, id, ex));
            var delivered = new ConcurrentQueue<IPacket>();
            pipeline.PacketHandler = p => delivered.Enqueue(p);
            pipeline.Start(managed);

            var tracker = new bool[1];
            transport.Raise(t => t.OnPacketReceived += null, transport.Object,
                TestFactory.CreateSegment(new byte[64], tracker));

            Assert.True(WaitUntil(() => tracker[0]), "faulted decode must release its segment");
            Assert.True(WaitUntil(() => !drops.IsEmpty), "faulted decode must be reported");
            drops.TryDequeue(out var drop);
            Assert.Equal(PacketDropDirection.Inbound, drop.Direction);
            Assert.Equal(PacketDropReason.DeserializeFailed, drop.Reason);
            Assert.Equal(managed.PeerId, drop.PeerId);
            Assert.True(WaitUntil(() => !errors.IsEmpty), "the exception must reach the error sink");
            errors.TryDequeue(out var error);
            Assert.Equal("ProcessInbound", error.Item1);
            Assert.Equal(managed.PeerId, error.Item2);

            var dropCount = drops.Count;
            transport.Raise(t => t.OnPacketReceived += null, transport.Object,
                TestFactory.CreateSegment(new byte[64]));
            Assert.True(WaitUntil(() => !delivered.IsEmpty), "loop must survive a codec fault");
            Assert.Equal(dropCount, drops.Count);

            pipeline.Stop();
            pipeline.Dispose();
            managed.Dispose();
        }

        [Fact]
        public void ProcessInbound_HandlerThrows_LogsNoDrop_AndLoopSurvives()
        {
            var (transport, managed, _) = CreateWiring(OkOutcome);
            var pipeline = new DuneClientPipeline();
            var drops = new ConcurrentQueue<PacketDropInfo>();
            pipeline.PacketDropped += d => drops.Enqueue(d);
            var errors = new ConcurrentQueue<(string, Guid, Exception)>();
            pipeline.ErrorSink = (m, id, ex) => errors.Enqueue((m, id, ex));
            var delivered = new ConcurrentQueue<IPacket>();
            pipeline.PacketHandler = p =>
            {
                delivered.Enqueue(p);
                throw new InvalidOperationException("handler fault injection");
            };
            pipeline.Start(managed);

            var tracker = new bool[1];
            transport.Raise(t => t.OnPacketReceived += null, transport.Object,
                TestFactory.CreateSegment(new byte[64], tracker));

            Assert.True(WaitUntil(() => !errors.IsEmpty), "handler fault must reach the error sink");
            errors.TryDequeue(out var error);
            Assert.Equal("PacketHandler", error.Item1);
            Assert.Equal(managed.PeerId, error.Item2);
            Assert.True(drops.IsEmpty);

            transport.Raise(t => t.OnPacketReceived += null, transport.Object,
                TestFactory.CreateSegment(new byte[64]));
            Assert.True(WaitUntil(() => delivered.Count >= 2), "loop must survive a handler fault");
            Assert.True(drops.IsEmpty);

            pipeline.Stop();
            pipeline.Dispose();
            managed.Dispose();
        }

        [Fact]
        public void ProcessInbound_OkOutcome_DeliversToPacketHandler_NoDrop()
        {
            var (transport, managed, _) = CreateWiring(OkOutcome);
            var pipeline = new DuneClientPipeline();
            var drops = new ConcurrentQueue<PacketDropInfo>();
            pipeline.PacketDropped += d => drops.Enqueue(d);
            var delivered = new ConcurrentQueue<IPacket>();
            pipeline.PacketHandler = p => delivered.Enqueue(p);
            pipeline.Start(managed);

            transport.Raise(t => t.OnPacketReceived += null, transport.Object,
                TestFactory.CreateSegment(new byte[64]));

            Assert.True(WaitUntil(() => !delivered.IsEmpty));
            Assert.True(drops.IsEmpty);

            pipeline.Stop();
            pipeline.Dispose();
            managed.Dispose();
        }

        [Fact]
        public void OnReceiveFailed_Transient_Rearms_DeadSocket_DoesNot()
        {
            var (transport, managed, _) = CreateWiring(OkOutcome);
            var pipeline = new DuneClientPipeline();
            pipeline.Start(managed);

            var failed = GetGenerationMember<Action<ITransport, TransportError>>(RequireGeneration(pipeline), "OnReceiveFailed");

            transport.Verify(t => t.ReceiveAsync(), Times.Once);

            failed(transport.Object, TransportError.SocketDisconnected);
            transport.Verify(t => t.ReceiveAsync(), Times.Once);

            failed(transport.Object, TransportError.PoolExhausted);
            transport.Verify(t => t.ReceiveAsync(), Times.Exactly(2));

            pipeline.Stop();
            pipeline.Dispose();
            managed.Dispose();
        }

        [Fact]
        public void PacketDroppedSubscriber_Throws_LoopStaysAlive()
        {
            int n = 0;
            Func<ValueTuple<(IPacket, Action<IPacket>)?, PacketError>> outcome = () =>
                Interlocked.Increment(ref n) == 1
                    ? RejectOutcome(PacketError.RegistryError)
                    : OkOutcome();

            var (transport, managed, _) = CreateWiring(outcome);
            var pipeline = new DuneClientPipeline();
            pipeline.PacketDropped += _ => throw new InvalidOperationException("observer boom");
            var delivered = new ConcurrentQueue<IPacket>();
            pipeline.PacketHandler = p => delivered.Enqueue(p);
            pipeline.Start(managed);

            transport.Raise(t => t.OnPacketReceived += null, transport.Object, TestFactory.CreateSegment(new byte[64]));
            Assert.True(WaitUntil(() => Volatile.Read(ref n) >= 1), "first segment must be processed");
            transport.Raise(t => t.OnPacketReceived += null, transport.Object, TestFactory.CreateSegment(new byte[64]));
            Assert.True(WaitUntil(() => !delivered.IsEmpty), "loop must survive a throwing drop subscriber");

            pipeline.Stop();
            pipeline.Dispose();
            managed.Dispose();
        }

        [Fact]
        public void ErrorSink_Throws_DecodeFaultStillReported_AndLoopSurvives()
        {
            int n = 0;
            Func<ValueTuple<(IPacket, Action<IPacket>)?, PacketError>> outcome = () =>
            {
                if (Interlocked.Increment(ref n) == 1)
                    throw new InvalidOperationException("codec boom");
                return OkOutcome();
            };

            var (transport, managed, _) = CreateWiring(outcome);
            var pipeline = new DuneClientPipeline();
            pipeline.ErrorSink = (_, _, _) => throw new InvalidOperationException("sink boom");
            var drops = new ConcurrentQueue<PacketDropInfo>();
            pipeline.PacketDropped += d => drops.Enqueue(d);
            var delivered = new ConcurrentQueue<IPacket>();
            pipeline.PacketHandler = p => delivered.Enqueue(p);
            pipeline.Start(managed);

            transport.Raise(t => t.OnPacketReceived += null, transport.Object, TestFactory.CreateSegment(new byte[64]));
            Assert.True(WaitUntil(() => !drops.IsEmpty), "fault must still be reported despite a throwing sink");
            drops.TryDequeue(out var drop);
            Assert.Equal(PacketDropReason.DeserializeFailed, drop.Reason);

            transport.Raise(t => t.OnPacketReceived += null, transport.Object, TestFactory.CreateSegment(new byte[64]));
            Assert.True(WaitUntil(() => !delivered.IsEmpty), "loop must survive a throwing error sink");

            pipeline.Stop();
            pipeline.Dispose();
            managed.Dispose();
        }

        [Fact]
        public async System.Threading.Tasks.Task ProcessLoop_CancelledWithQueuedSegments_DrainsAndReleases()
        {
            var (transport, managed, _) = CreateWiring(() => OkOutcome());
            var pipeline = new DuneClientPipeline();

            var genType = typeof(DuneClientPipeline).GetNestedType("ReceiveGeneration", BindingFlags.NonPublic)!;
            using var cts = new CancellationTokenSource();
            var channel = Channel.CreateBounded<Segment>(1024);
            var gen = Activator.CreateInstance(genType,
                BindingFlags.CreateInstance | BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic,
                null,
                new object[] { pipeline, managed, transport.Object, channel, cts.Token },
                null)!;

            var tracker = new bool[1];
            Assert.True(channel.Writer.TryWrite(TestFactory.CreateSegment(new byte[64], tracker)));
            cts.Cancel();

            var processLoop = typeof(DuneClientPipeline)
                .GetMethod("ProcessLoop", BindingFlags.NonPublic | BindingFlags.Instance)!;
            var loop = (System.Threading.Tasks.Task)processLoop.Invoke(pipeline, new object[] { gen })!;
            await loop.WaitAsync(TimeSpan.FromSeconds(5));

            Assert.True(tracker[0], "queued segment must be released by the exit drain");
            managed.Dispose();
        }


    }
}
