using System;
using System.Net;
using System.Net.Sockets;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneClient;
using DunePresentation.Packet;
using Xunit;

namespace DuneClient.Tests
{
    // The C4 scenario: a pipeline reassignment in the middle of a live generation.
    // Old code: `client.Pipeline = b` disposed A while its receive pump was still
    // running. New code: A serves until the generation ends, is retired there, and B
    // takes over from the next generation.
    public class DuneClientGenerationBindingTests
    {
        private static object? GetField(object obj, string name) =>
            obj.GetType().GetField(name, BindingFlags.NonPublic | BindingFlags.Instance)?.GetValue(obj);

        // The pipeline's bound peer lives on its immutable generation snapshot
        // (_generation.Managed) since the receive path was restructured to read no
        // mutable pipeline fields.
        private static object? GetGenerationManaged(object pipeline)
        {
            var generation = GetField(pipeline, "_generation");
            return generation?.GetType()
                .GetProperty("Managed", BindingFlags.Public | BindingFlags.Instance)
                ?.GetValue(generation);
        }

        private static async Task WaitUntilAsync(Func<bool> condition, TimeSpan timeout)
        {
            var sw = System.Diagnostics.Stopwatch.StartNew();
            while (!condition() && sw.Elapsed < timeout)
                await Task.Delay(50).ConfigureAwait(false);
        }

        // Failure-time forensics: a shared clock plus a timestamped event/state
        // timeline. Every assert failure embeds the timeline so the FIRST failure
        // after a reproduction tells us exactly which wait ran out and what the
        // client was doing while it ran out.
        private sealed class Timeline
        {
            public System.Diagnostics.Stopwatch Clock { get; } = System.Diagnostics.Stopwatch.StartNew();
            private readonly System.Collections.Concurrent.ConcurrentQueue<string> _entries = new();
            public void Add(string e) => _entries.Enqueue($"t={Clock.ElapsedMilliseconds} {e}");
            public string Snapshot() => "[" + string.Join(" | ", _entries) + "]";
        }

        private static async Task<T> WithTimeline<T>(Task<T> wait, string what, Timeline tl, int timeoutMs)
        {
            try
            {
                return await wait.WaitAsync(TimeSpan.FromMilliseconds(timeoutMs)).ConfigureAwait(false);
            }
            catch (TimeoutException)
            {
                throw new Xunit.Sdk.XunitException(
                    $"{what} did not complete within {timeoutMs} ms (t={tl.Clock.ElapsedMilliseconds}). Timeline: {tl.Snapshot()}");
            }
        }

        private static async Task WaitUntilTimedAsync(Func<bool> condition, string what, Timeline tl, int timeoutMs)
        {
            var sw = System.Diagnostics.Stopwatch.StartNew();
            while (!condition() && sw.ElapsedMilliseconds < timeoutMs)
                await Task.Delay(25).ConfigureAwait(false);
            if (!condition())
                throw new Xunit.Sdk.XunitException(
                    $"{what} not satisfied within {timeoutMs} ms (waited {sw.ElapsedMilliseconds} ms). Timeline: {tl.Snapshot()}");
        }

        [Fact(Timeout = 60000)]
        public async Task PipelineReassignment_MidGeneration_OldServesToGenerationEnd_NewServesNextGeneration()
        {
            var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;

            var client = new DuneClient(new PacketRegistry());
            var a = new DuneClientPipeline();
            var b = new DuneClientPipeline();
            client.Pipeline = a;

            var tl = new Timeline();
            client.StateChanged += s => tl.Add($"State={s}");
            client.PeerConnected += peer => tl.Add($"PeerConnected({peer.PeerId:N})");
            client.PeerDisconnected += r => tl.Add($"PeerDisconnected({r})");

            var tcs = new TaskCompletionSource<IManagedPeer>(TaskCreationOptions.RunContinuationsAsynchronously);
            client.PeerConnected += peer => tcs.TrySetResult(peer);
            Assert.True(client.Connect("127.0.0.1", port), $"gen-1 Connect must start (t={tl.Clock.ElapsedMilliseconds}) {tl.Snapshot()}");
            var managed1 = Assert.IsType<DuneManagedPeer>(await WithTimeline(tcs.Task, "gen-1 PeerConnected", tl, 10000));
            var accepted = await WithTimeline(listener.AcceptTcpClientAsync(), "gen-1 server accept", tl, 10000);

            // Generation 1 is live and A is serving it.
            Assert.Same(managed1, GetGenerationManaged(a));
            Assert.Equal(0, (int)GetField(a, "_stopped")!);
            Assert.Equal(0, (int)GetField(a, "_disposed")!);

            // The C4 scenario: reassign mid-generation.
            client.Pipeline = b;

            // A must survive the reassignment (old code disposed it inside the setter),
            // and its pump must still be bound to generation 1.
            Assert.Equal(0, (int)GetField(a, "_disposed")!);
            Assert.Equal(0, (int)GetField(a, "_stopped")!);
            Assert.Same(managed1, GetGenerationManaged(a));
            Assert.Same(b, client.Pipeline);

            // The generation ends naturally (server closes); A is retired there, and
            // only then. B — never started — must be untouched.
            accepted.Close();
            tl.Add("server closed gen-1 socket");
            await WaitUntilTimedAsync(() => (int)GetField(a, "_disposed")! == 1, "pipeline A retired", tl, 10000);
            Assert.Equal(0, (int)GetField(b, "_disposed")!);
            Assert.True(client.State == ConnectionState.Disconnected,
                $"state must settle Disconnected at generation end, got {client.State}. {tl.Snapshot()}");

            // Generation 2: B takes over (the deferred takeover).
            var listener2 = new TcpListener(IPAddress.Loopback, 0);
            listener2.Start();
            var port2 = ((IPEndPoint)listener2.LocalEndpoint).Port;

            var tcs2 = new TaskCompletionSource<IManagedPeer>(TaskCreationOptions.RunContinuationsAsynchronously);
            client.PeerConnected += peer => tcs2.TrySetResult(peer);
            Assert.True(client.Connect("127.0.0.1", port2), $"gen-2 Connect must start (t={tl.Clock.ElapsedMilliseconds}) {tl.Snapshot()}");
            var managed2 = Assert.IsType<DuneManagedPeer>(await WithTimeline(tcs2.Task, "gen-2 PeerConnected", tl, 10000));

            Assert.Same(managed2, GetGenerationManaged(b));
            Assert.True(client.State == ConnectionState.Connected,
                $"state must be Connected once the connected event fired, got {client.State}. {tl.Snapshot()}");

            client.Dispose();
            listener.Stop();
            listener2.Stop();
        }
    }
}
