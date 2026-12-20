using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Pipeline;
using DunePresentation.Packet;
using DunePresentation.Peer;
using DunePresentation.Packet.Interfaces;
using DuneTestingHelpers;
using Xunit;

namespace DuneServer.Tests
{
    public class ProcessingStageTests
    {
        private sealed class PipelineFixture : IDisposable
        {
            public DuneServerPipeline Pipeline { get; }
            public DunePeerManager Peers { get; }

            public PipelineFixture()
            {
                Peers = new DunePeerManager();
                var sessionManager = new DuneSessionManager(Peers);
                var session = sessionManager.Create("default");
                Pipeline = new DuneServerPipeline(Peers, sessionManager, session);
            }

            public void Dispose() => Pipeline.Dispose();
        }

        [Fact]
        public void ProcessPacket_WithHandler_RoutesToHandler()
        {
            using var fixture = new PipelineFixture();
            PacketDropInfo? dropped = null;
            fixture.Pipeline.PacketDropped += d => dropped = d;

            var packet = new FakePacket();
            IPacket? handled = null;

            DuneServerPipeline.ProcessingStage.ProcessPacket(fixture.Pipeline, Guid.NewGuid(), packet, p => handled = p);

            Assert.Same(packet, handled);
            Assert.Null(dropped);
        }

        private sealed class FakePacket : IPacket
        {
            public DuneTransport.BufferManager.Segment Segment { get; set; }
            public int PacketSize { get; set; }
            public ushort PacketId => 1;
            public void WriteFieldsToBuffer(System.Span<byte> buffer, out int bytesWritten) => bytesWritten = 0;
            public bool ReadFieldsFromBuffer(System.ReadOnlySpan<byte> buffer, int length) => true;
        }

        [Fact]
        public void ProcessPacket_HandlerThrows_LogsAndSwallows()
        {
            using var fixture = new PipelineFixture();
            var errors = new System.Collections.Generic.List<(string, Guid, Exception)>();
            fixture.Pipeline.ErrorSink = (m, id, ex) => errors.Add((m, id, ex));

            var packet = new FakePacket();
            DuneServerPipeline.ProcessingStage.ProcessPacket(fixture.Pipeline, Guid.NewGuid(), packet,
                _ => throw new InvalidOperationException("handler boom"));

            Assert.Single(errors);
            Assert.Equal("ProcessPacket", errors[0].Item1);
        }

        [Fact]
        public void ProcessPacket_GlobalHandlerThrows_PropagatesToLoopGuard()
        {
            var peers = new DunePeerManager();
            var sessionManager = new DuneSessionManager(peers);
            var session = sessionManager.Create("default");
            var pipeline = new DuneServerPipeline(peers, sessionManager, session,
                (id, p) => throw new InvalidOperationException("global boom"));

            Assert.Throws<InvalidOperationException>(() =>
                DuneServerPipeline.ProcessingStage.ProcessPacket(pipeline, Guid.NewGuid(), new FakePacket(), _ => { }));
            pipeline.Dispose();
        }

        [Fact]
        public void RunLoop_HandlerFaults_LogsAndKeepsConsuming()
        {
            var peers = new DunePeerManager();
            var sessionManager = new DuneSessionManager(peers);
            var session = sessionManager.Create("default");
            var pipeline = new DuneServerPipeline(peers, sessionManager, session,
                (id, p) => throw new InvalidOperationException("global boom"));
            var errors = new System.Collections.Concurrent.ConcurrentQueue<(string, Guid, Exception)>();
            pipeline.ErrorSink = (m, id, ex) => errors.Enqueue((m, id, ex));

            using var peerServer = new PeerServer(new PacketRegistry());
            pipeline.Start(peerServer);
            try
            {
                var channel = (System.Threading.Channels.Channel<ValueTuple<Guid, IPacket, Action<IPacket>>>)
                    typeof(DuneServerPipeline)
                        .GetField("_processChannel", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!
                        .GetValue(pipeline)!;
                var firstPeer = Guid.NewGuid();
                var secondPeer = Guid.NewGuid();
                Assert.True(channel.Writer.TryWrite((firstPeer, new FakePacket(), (Action<IPacket>)(_ => { }))));
                Assert.True(channel.Writer.TryWrite((secondPeer, new FakePacket(), (Action<IPacket>)(_ => { }))));

                var sw = System.Diagnostics.Stopwatch.StartNew();
                while (errors.Count < 2 && sw.ElapsedMilliseconds < 5000) System.Threading.Thread.Sleep(10);

                Assert.Equal(2, errors.Count);
                Assert.All(errors, e => Assert.Equal("ProcessingLoop", e.Item1));

                Assert.Equal(new[] { firstPeer, secondPeer }.OrderBy(g => g),
                    errors.Select(e => e.Item2).OrderBy(g => g));
            }
            finally
            {
                pipeline.Stop();
                pipeline.Dispose();
            }
        }

        [Fact]
        public async Task RunLoop_QueueCompletedWithAFault_ExitsRatherThanReportForever()
        {
            var peers = new DunePeerManager();
            var sessionManager = new DuneSessionManager(peers);
            var session = sessionManager.Create("default");
            var pipeline = new DuneServerPipeline(peers, sessionManager, session);
            int reports = 0;
            pipeline.ErrorSink = (m, id, ex) => Interlocked.Increment(ref reports);

            using var peerServer = new PeerServer(new PacketRegistry());
            pipeline.Start(peerServer);
            try
            {
                var flags = System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance;
                var channel = (System.Threading.Channels.Channel<ValueTuple<Guid, IPacket, Action<IPacket>>>)
                    typeof(DuneServerPipeline).GetField("_processChannel", flags)!.GetValue(pipeline)!;
                var tasks = (Task[])typeof(DuneServerPipeline).GetField("_pipelineTasks", flags)!.GetValue(pipeline)!;
                var processingLoop = tasks[3];

                Assert.True(channel.Writer.TryComplete(new InvalidOperationException("closed with a fault")),
                    "the queue was not open to be closed with a fault, so this tests nothing");

                await Task.WhenAny(processingLoop, Task.Delay(TimeSpan.FromSeconds(5)));
                Assert.True(processingLoop.IsCompleted,
                    "the processing loop never came out of a queue completed with a fault: it is "
                    + "reporting once per turn, forever");

                Assert.True(processingLoop.IsCompletedSuccessfully,
                    "the processing loop ended faulted instead of reporting and exiting: "
                    + (processingLoop.Exception?.InnerException?.Message ?? "(no exception)"));

                Assert.Equal(1, Volatile.Read(ref reports));
            }
            finally
            {
                pipeline.Stop();
                pipeline.Dispose();
            }
        }

    }
}
