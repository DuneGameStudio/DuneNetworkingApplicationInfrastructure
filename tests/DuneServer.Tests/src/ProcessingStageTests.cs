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

        // A minimal plain packet. The segment lifecycle hooks come from the
        // interface's default implementations and are never called here.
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

            // The global handler is invoked OUTSIDE ProcessPacket's own try — its
            // faults belong to the RunLoop catch (covered by the loop test below).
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

                // And the report names the peer whose packet the loop could not process. The guard
                // used to sit around the wait as well, where no packet — and therefore no peer — was
                // in scope, so it could only ever say Guid.Empty: the one detail that makes a
                // "this peer's handler is throwing" report actionable was the part the shape could
                // not carry.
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
            // A queue completed WITH an error is an ending, not a fault: every wait on it throws
            // from then on. While one catch-all guarded the wait along with the work, that throw was
            // reported as a fault and the loop went round again — one report per turn, hot, for as
            // long as the process lived, on a pipeline that had already been stopped. The wait has
            // its own guards now, so this loop comes out and says nothing, which is what "stopped"
            // is supposed to look like.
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
                var processingLoop = tasks[3];   // ProcessingTaskIndex

                Assert.True(channel.Writer.TryComplete(new InvalidOperationException("closed with a fault")),
                    "the queue was not open to be closed with a fault, so this tests nothing");

                await Task.WhenAny(processingLoop, Task.Delay(TimeSpan.FromSeconds(5)));
                Assert.True(processingLoop.IsCompleted,
                    "the processing loop never came out of a queue completed with a fault: it is "
                    + "reporting once per turn, forever");

                // Ended COMPLETED, not faulted. A faulted loop task is worse than a quiet one:
                // Dispose alone never waits for the loops, so the exception would reach the host
                // from a finalizer as an unobserved task exception — which is what the close-chaos
                // soak listens for, process-wide.
                Assert.True(processingLoop.IsCompletedSuccessfully,
                    "the processing loop ended faulted instead of reporting and exiting: "
                    + (processingLoop.Exception?.InnerException?.Message ?? "(no exception)"));

                // Exactly one report — not one per turn, and not silence either. The queue was
                // closed WITH a reason, and the error sink is the only channel a failure that
                // happens outside the caller's frame has.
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
