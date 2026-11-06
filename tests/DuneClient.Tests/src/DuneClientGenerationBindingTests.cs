using System;
using System.Net;
using System.Net.Sockets;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneClient;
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

        private static async Task WaitUntilAsync(Func<bool> condition, TimeSpan timeout)
        {
            var sw = System.Diagnostics.Stopwatch.StartNew();
            while (!condition() && sw.Elapsed < timeout)
                await Task.Delay(50).ConfigureAwait(false);
        }

        [Fact(Timeout = 30000)]
        public async Task PipelineReassignment_MidGeneration_OldServesToGenerationEnd_NewServesNextGeneration()
        {
            var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;

            var client = new DuneClient();
            var a = new DuneClientPipeline();
            var b = new DuneClientPipeline();
            client.Pipeline = a;

            var tcs = new TaskCompletionSource<IManagedPeer>(TaskCreationOptions.RunContinuationsAsynchronously);
            client.PeerConnected += peer => tcs.TrySetResult(peer);
            client.Connect("127.0.0.1", port);
            var managed1 = Assert.IsType<DuneManagedPeer>(await tcs.Task.WaitAsync(TimeSpan.FromSeconds(5)));
            var accepted = await listener.AcceptTcpClientAsync().WaitAsync(TimeSpan.FromSeconds(5));

            // Generation 1 is live and A is serving it.
            Assert.Same(managed1, GetField(a, "_managedPeer"));
            Assert.Equal(0, (int)GetField(a, "_stopped")!);
            Assert.Equal(0, (int)GetField(a, "_disposed")!);

            // The C4 scenario: reassign mid-generation.
            client.Pipeline = b;

            // A must survive the reassignment (old code disposed it inside the setter),
            // and its pump must still be bound to generation 1.
            Assert.Equal(0, (int)GetField(a, "_disposed")!);
            Assert.Equal(0, (int)GetField(a, "_stopped")!);
            Assert.Same(managed1, GetField(a, "_managedPeer"));
            Assert.Same(b, client.Pipeline);

            // The generation ends naturally (server closes); A is retired there, and
            // only then. B — never started — must be untouched.
            accepted.Close();
            await WaitUntilAsync(() => (int)GetField(a, "_disposed")! == 1, TimeSpan.FromSeconds(5));
            Assert.Equal(1, (int)GetField(a, "_disposed")!);
            Assert.Equal(0, (int)GetField(b, "_disposed")!);
            Assert.Equal(ConnectionState.Disconnected, client.State);

            // Generation 2: B takes over (the deferred takeover).
            var listener2 = new TcpListener(IPAddress.Loopback, 0);
            listener2.Start();
            var port2 = ((IPEndPoint)listener2.LocalEndpoint).Port;

            var tcs2 = new TaskCompletionSource<IManagedPeer>(TaskCreationOptions.RunContinuationsAsynchronously);
            client.PeerConnected += peer => tcs2.TrySetResult(peer);
            client.Connect("127.0.0.1", port2);
            var managed2 = Assert.IsType<DuneManagedPeer>(await tcs2.Task.WaitAsync(TimeSpan.FromSeconds(5)));

            Assert.Same(managed2, GetField(b, "_managedPeer"));
            Assert.Equal(ConnectionState.Connected, client.State);

            client.Dispose();
            listener.Stop();
            listener2.Stop();
        }
    }
}
