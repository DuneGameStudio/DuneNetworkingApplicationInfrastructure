using System;
using System.Diagnostics;
using System.Reflection;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using DunePresentation.Peer.Interfaces;
using DuneTransport.BufferManager;
using Moq;
using Xunit;

namespace DuneClient.Tests
{
    public class DuneClientPipelineSweepTests
    {
        private static void SetField(object obj, string name, object? value)
        {
            var field = obj.GetType().GetField(name, BindingFlags.NonPublic | BindingFlags.Instance)
                ?? throw new InvalidOperationException($"{name} not found");
            field.SetValue(obj, value);
        }

        private static object? GetField(object obj, string name) =>
            obj.GetType().GetField(name, BindingFlags.NonPublic | BindingFlags.Instance)?.GetValue(obj);

        private static Task InvokeProcessLoop(DuneClientPipeline pipeline, Channel<Segment> channel, IPeer peer)
        {
            var method = pipeline.GetType().GetMethod("ProcessLoop", BindingFlags.NonPublic | BindingFlags.Instance)
                ?? throw new InvalidOperationException("ProcessLoop not found");
            var cts = (CancellationTokenSource)GetField(pipeline, "_cts")!;
            return (Task)method.Invoke(pipeline, new object[] { peer, channel, cts.Token })!;
        }

        [Fact]
        public async Task ProcessLoop_EmptyChannel_TimeoutSweepFiresOnCadence()
        {
            var pipeline = new DuneClientPipeline();
            var channel = Channel.CreateBounded<Segment>(new BoundedChannelOptions(1024)
            {
                SingleReader = true, SingleWriter = false, FullMode = BoundedChannelFullMode.Wait
            });
            SetField(pipeline, "_processChannel", channel);

            var sweeps = 0;
            pipeline.TimeoutSweep = () => Interlocked.Increment(ref sweeps);

            var ipPeer = new Mock<IPeer>();
            var loopTask = InvokeProcessLoop(pipeline, channel, ipPeer.Object);

            var sw = Stopwatch.StartNew();
            while (Volatile.Read(ref sweeps) < 5 && sw.Elapsed < TimeSpan.FromSeconds(5))
                await Task.Delay(50).ConfigureAwait(false);

            Assert.True(sw.Elapsed < TimeSpan.FromSeconds(2),
                $"5 sweeps took {sw.Elapsed.TotalMilliseconds:F0}ms");
            Assert.True(Volatile.Read(ref sweeps) >= 5,
                $"expected at least 5 sweeps in 2s, got {sweeps}");

            pipeline.Stop();
            await loopTask.WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

            pipeline.Dispose();
        }

        [Fact]
        public async Task ProcessLoop_SweepHookThrows_LoopKeepsRunning()
        {
            var pipeline = new DuneClientPipeline();
            var channel = Channel.CreateBounded<Segment>(new BoundedChannelOptions(1024)
            {
                SingleReader = true, SingleWriter = false, FullMode = BoundedChannelFullMode.Wait
            });
            SetField(pipeline, "_processChannel", channel);

            var sweeps = 0;
            pipeline.TimeoutSweep = () =>
            {
                Interlocked.Increment(ref sweeps);
                throw new InvalidOperationException("sweep boom");
            };

            var loopTask = InvokeProcessLoop(pipeline, channel, new Mock<IPeer>().Object);

            var sw = Stopwatch.StartNew();
            while (Volatile.Read(ref sweeps) < 3 && sw.Elapsed < TimeSpan.FromSeconds(5))
                await Task.Delay(50).ConfigureAwait(false);

            Assert.True(Volatile.Read(ref sweeps) >= 3,
                $"expected at least 3 sweep attempts, got {sweeps}");
            Assert.False(loopTask.IsFaulted, "the process loop must not fault on a throwing sweep hook");

            pipeline.Stop();
            await loopTask.WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

            pipeline.Dispose();
        }
    }
}
