using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneClient;
using DunePresentation.Packet;
using Xunit;

namespace DuneClient.Tests
{
    /// <summary>
    /// Retry-cycle contract: connection failures (async and synchronous) settle the
    /// resulting state and the retry machinery BEFORE the ConnectFailed event fires,
    /// a handler that disconnects from inside the event suppresses the retry it can
    /// already see, and a declined second Connect never corrupts the live attempt.
    /// Everything runs against real loopback sockets: the only fake is time.
    /// </summary>
    public class DuneClientReconnectTests
    {
        // Loopback port 1 (privileged): nothing ever listens there, and no
        // parallel test can accidentally re-bind it the way an ephemeral port
        // released by a probe listener can be stolen mid-test. Connect settles
        // in a refusal (RST) in microseconds, driving the connector's failure
        // event deterministically.
        private const int RefusedPort = 1;

        private static async Task WaitWhile(Func<bool> keepWaiting, int timeoutMs = 30000)
        {
            var sw = Stopwatch.StartNew();
            while (keepWaiting() && sw.ElapsedMilliseconds < timeoutMs)
                await Task.Delay(20);
        }

        [Fact]
        public async Task ConnectRefused_WithPolicy_RetriesThenSettlesFailedMaxRetries()
        {
            using var client = new DuneClient(new PacketRegistry());
            client.ReconnectPolicy = new ReconnectPolicy(
                enabled: true, maxAttempts: 2, initialDelay: TimeSpan.FromMilliseconds(20));

            var failures = 0;
            var sw = Stopwatch.StartNew();
            var timeline = new ConcurrentQueue<string>();
            client.ConnectFailed += e =>
            {
                Interlocked.Increment(ref failures);
                timeline.Enqueue($"t={sw.ElapsedMilliseconds} ConnectFailed={e}");
            };
            var states = new ConcurrentQueue<ConnectionState>();
            client.StateChanged += s =>
            {
                states.Enqueue(s);
                timeline.Enqueue($"t={sw.ElapsedMilliseconds} State={s}");
            };

            Assert.True(client.Connect("127.0.0.1", RefusedPort));

            var deadline = Stopwatch.StartNew();
            while (client.State != ConnectionState.FailedMaxRetries && deadline.ElapsedMilliseconds < 30000)
                await Task.Delay(20);
            // The diagnostic is built only on the way out. A green run has no business probing the
            // thread pool and formatting a timeline nobody will read — and xUnit evaluates an
            // assertion's message argument whether or not the assertion failed, so the only way to
            // make a diagnostic cheap on success is to build it inside the failure branch.
            if (client.State != ConnectionState.FailedMaxRetries)
                Assert.Fail($"retry cycle must settle FailedMaxRetries, got {client.State} after "
                    + $"{deadline.ElapsedMilliseconds} ms. {Diagnostics(timeline)}");
            if (Volatile.Read(ref failures) < 2)
                Assert.Fail($"expected >=2 ConnectFailed reports, got {failures}. "
                    + Diagnostics(timeline));
            Assert.Contains(ConnectionState.Reconnecting, states);

            static string Diagnostics(ConcurrentQueue<string> timeline)
            {
                System.Threading.ThreadPool.GetAvailableThreads(out var freeWorkers, out _);
                return $"[{string.Join(" | ", timeline)}] pool: threads="
                    + $"{System.Threading.ThreadPool.ThreadCount} freeWorkers={freeWorkers} "
                    + $"pending={System.Threading.ThreadPool.PendingWorkItemCount}";
            }
        }

        [Fact]
        public async Task DisconnectFromConnectFailedHandler_CancelsRetryCycle()
        {
            // The invariant: when ConnectFailed fires, the retry cycle already
            // exists — a handler that calls Disconnect() cancels it. Under the old
            // announce-before-settle ordering the handler ran before Reconnecting
            // and the retry machinery existed, so the client re-entered the retry
            // cycle after an explicit user disconnect.
            using var client = new DuneClient(new PacketRegistry());
            client.ReconnectPolicy = new ReconnectPolicy(
                enabled: true, maxAttempts: 10, initialDelay: TimeSpan.FromMilliseconds(30));

            var states = new ConcurrentQueue<ConnectionState>();
            client.StateChanged += s => states.Enqueue(s);
            client.ConnectFailed += _ => client.Disconnect();

            Assert.True(client.Connect("127.0.0.1", RefusedPort));

            // Wait event-driven for the settle-then-announce the handler produced
            // (bounded: a refusal under test load can be late, never absent), then
            // give the OLD race a wide window to show a post-Disconnect transition.
            var sw = Stopwatch.StartNew();
            while (!states.Contains(ConnectionState.Reconnecting) && sw.ElapsedMilliseconds < 3000)
                await Task.Delay(20);
            await Task.Delay(300);

            var snapshot = string.Join(",", states);
            Assert.True(client.State == ConnectionState.Disconnected,
                $"final state must be Disconnected, got {client.State} after [states: {snapshot}]");
            Assert.Contains(ConnectionState.Reconnecting, states); // settled before the event
            Assert.True(states.ToArray()[^1] == ConnectionState.Disconnected,
                $"no transition may follow the Disconnect, states were [{snapshot}]");
            Assert.DoesNotContain(ConnectionState.Connected, states);
        }

        [Fact]
        public async Task RemoteDisconnect_AutoReconnects_AndReachesConnectedAgain()
        {
            var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;

            // The server hangs up immediately on every accepted connection: the
            // client's first generation ends, and the policy must open a second.
            var stopAccept = false;
            var acceptLoop = Task.Run(async () =>
            {
                while (!Volatile.Read(ref stopAccept))
                {
                    TcpClient accepted;
                    try { accepted = await listener.AcceptTcpClientAsync(); }
                    catch { return; }
                    accepted.Close();
                }
            });

            using var client = new DuneClient(new PacketRegistry());
            client.Pipeline = new DuneClientPipeline(); // the receive pump: FIN detection needs it
            var connections = 0;
            client.PeerConnected += _ => Interlocked.Increment(ref connections);
            client.ReconnectPolicy = new ReconnectPolicy(
                enabled: true, maxAttempts: 20, initialDelay: TimeSpan.FromMilliseconds(20));

            var permanentFailure = 0;
            client.StateChanged += s =>
            {
                if (s is ConnectionState.FailedInitial or ConnectionState.FailedMaxRetries)
                    Interlocked.Increment(ref permanentFailure);
            };

            try
            {
                Assert.True(client.Connect("127.0.0.1", port));
                await WaitWhile(() => Volatile.Read(ref connections) < 2);
                Assert.True(Volatile.Read(ref connections) >= 2,
                    "client must auto-reconnect after the remote hang-up");
                // The peer hangs up on every accepted connection, so the client is
                // legitimately cycling through Connecting/Reconnecting here; the
                // contract is only that the retry cycle never settles as failed.
                Assert.Equal(0, Volatile.Read(ref permanentFailure));
            }
            finally
            {
                Volatile.Write(ref stopAccept, true);
                client.Disconnect();
                listener.Stop();
                try { await acceptLoop.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
            }
        }

        [Fact]
        public async Task SecondConnectWhileAttemptLive_DeclinesWithoutTouchingState()
        {
            // A live listener that is never drained: the handshake completes and the
            // attempt settles; either way the second Connect is a state rejection
            // (already connected or attempt in flight) — silent, and it must leave
            // the settled state of the first attempt intact.
            var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;

            using var client = new DuneClient(new PacketRegistry());
            var connected = new TaskCompletionSource<IManagedPeer>(TaskCreationOptions.RunContinuationsAsynchronously);
            client.PeerConnected += p => connected.TrySetResult(p);

            var sw = Stopwatch.StartNew();
            try
            {
                var first = client.Connect("127.0.0.1", port);
                Assert.True(first, $"first Connect must start the attempt (t={sw.ElapsedMilliseconds})");
                var before = client.State;
                Assert.True(before is ConnectionState.Connecting or ConnectionState.Connected,
                    $"state right after start must be Connecting/Connected, got {before} (t={sw.ElapsedMilliseconds})");

                var second = client.Connect("127.0.0.1", port);
                Assert.False(second, $"second Connect must be declined (t={sw.ElapsedMilliseconds}, state was {before})");

                // The decline must not strand the attempt: it still settles Connected.
                try
                {
                    await connected.Task.WaitAsync(TimeSpan.FromSeconds(15));
                }
                catch (TimeoutException)
                {
                    throw new Xunit.Sdk.XunitException(
                        $"PeerConnected never arrived after declined re-Connect (t={sw.ElapsedMilliseconds}, final state={client.State})");
                }
                Assert.Equal(ConnectionState.Connected, client.State);
            }
            finally
            {
                client.Disconnect();
                listener.Stop();
            }
        }

        /// <summary>
        /// The retry policy is public MUTABLE data, and the object initializer is the way an
        /// application reaches for it — `new ReconnectPolicy { Enabled = true }` — which never runs
        /// the constructor whose clamps are the policy's whole safety story. The client therefore
        /// clamps on the way in, and reading the property back reports what the client WILL do rather
        /// than what it was handed: a stored zero delay is a client that reconnects as fast as a
        /// socket allows, forever, and a stored zero attempt ceiling is a reconnect that never was.
        /// </summary>
        [Fact]
        public void ReconnectPolicy_AssignedUnclamped_IsStoredClamped()
        {
            using var client = new DuneClient(new PacketRegistry());

            client.ReconnectPolicy = new ReconnectPolicy
            {
                Enabled = true,
                MaxAttempts = 0,
                InitialDelay = TimeSpan.Zero,
                MaxDelay = TimeSpan.Zero,
                BackoffMultiplier = 0,
                Jitter = 9,   // the sixth field: a Usable() that forgot it would drop the fleet's scatter
            };

            var stored = client.ReconnectPolicy;

            Assert.True(stored.Enabled);
            Assert.Equal(1, stored.MaxAttempts);
            Assert.Equal(TimeSpan.FromSeconds(1), stored.InitialDelay);
            Assert.Equal(TimeSpan.FromSeconds(30), stored.MaxDelay);
            Assert.Equal(1.0, stored.BackoffMultiplier, 10);
            Assert.Equal(1.0, stored.Jitter, 10);
        }

        /// <summary>
        /// A wait so short that the timer rounds it down to zero milliseconds is answered by
        /// <see cref="Task.Delay"/> with an already-completed task, whose continuation then runs
        /// INLINE on the thread that asked for it — which is the thread holding the lock that
        /// publishes the state the continuation is about to read. When the state was published after
        /// that lock was released, the inline retry won the race, saw a state it did not recognise,
        /// did nothing, and the cycle ended there: ConnectFailed had been reported, Reconnecting was
        /// the announced state, and no further attempt would ever be made or mentioned. The state and
        /// the timer are now published in one critical section, so an inline retry reads a state that
        /// already exists and the cycle runs to its ceiling like any other.
        ///
        /// A one-tick initial delay is the way in. It is positive, so the policy's own clamp leaves it
        /// alone; it is under a millisecond, so the timer is armed for nothing; and no clamp can be
        /// blamed for it, because a client that wants to retry NOW is a legitimate thing to build.
        /// </summary>
        [Fact]
        public async Task ReconnectPolicy_SubMillisecondWaits_StillRunToTheCeiling()
        {
            const int maxAttempts = 30;
            using var client = new DuneClient(new PacketRegistry());
            client.ReconnectPolicy = new ReconnectPolicy(
                enabled: true,
                maxAttempts: maxAttempts,
                initialDelay: TimeSpan.FromTicks(1),   // positive, legal, and 0.0001 ms wide
                maxDelay: TimeSpan.FromMilliseconds(2),
                backoffMultiplier: 1.0);               // flat: every wait in the cycle stays tiny

            var failures = 0;
            client.ConnectFailed += _ => Interlocked.Increment(ref failures);

            Assert.True(client.Connect("127.0.0.1", RefusedPort));

            await WaitWhile(() => client.State != ConnectionState.FailedMaxRetries, 30000);

            Assert.Equal(ConnectionState.FailedMaxRetries, client.State);
            Assert.True(Volatile.Read(ref failures) >= maxAttempts,
                $"the cycle reported {failures} of {maxAttempts} attempts and then stopped: a retry "
                + "that quietly never happened");
        }

        /// <summary>
        /// The wait arithmetic as the pure function it is, instead of inferred from the timing of live
        /// retries: with no scatter a cycle is exactly the curve the policy names, and its ceiling is
        /// the ceiling the policy names. Everything else here has to burn a socket to learn these
        /// numbers; these do not.
        /// </summary>
        [Fact]
        public void CalculateReconnectDelay_NoJitter_FollowsTheCurveAndStopsAtTheCeiling()
        {
            var policy = new ReconnectPolicy(
                enabled: true,
                maxAttempts: 10,
                initialDelay: TimeSpan.FromMilliseconds(100),
                maxDelay: TimeSpan.FromMilliseconds(800),
                backoffMultiplier: 2.0);

            double[] expected = { 100, 200, 400, 800, 800, 800 };
            for (var attempt = 1; attempt <= expected.Length; attempt++)
            {
                var delay = DuneClient.CalculateReconnectDelay(policy, attempt);

                Assert.Equal(expected[attempt - 1], delay.TotalMilliseconds, 6);
            }
        }

        /// <summary>
        /// Jitter scatters a wait, it does not invent one, and the ceiling is applied AFTER the draw —
        /// the order being the whole promise. Part one takes the draws where the band is live (a flat
        /// policy whose band straddles the ceiling) and insists they cover it: bounds alone would be
        /// satisfied by a field that always returned the same number, and a field that always returned
        /// the same number is a fleet reconnecting in lockstep. Part two takes the draws where the
        /// computed wait is four times the ceiling, which is the case that separates the two orders:
        /// capping first and scattering after lets half of them finish above the ceiling the
        /// application named, and capping after keeps every one of them inside it.
        /// </summary>
        [Fact]
        public void CalculateReconnectDelay_FullJitter_StaysInsideTheCeilingAndActuallyVaries()
        {
            const double CeilingMs = 1000;

            // Part one: raw wait 500 ms, band [0, 1000] — every draw lands inside the ceiling on its
            // own merits, so the ceiling cannot be what is flattening the spread.
            var liveBand = new ReconnectPolicy(
                enabled: true,
                maxAttempts: 10,
                initialDelay: TimeSpan.FromMilliseconds(500),
                maxDelay: TimeSpan.FromMilliseconds(CeilingMs),
                backoffMultiplier: 1.0,
                jitter: 1.0);   // the widest legal band: the computed wait plus or minus a whole wait

            var distinct = new HashSet<double>();
            double min = double.MaxValue, max = double.MinValue;
            for (var i = 0; i < 4000; i++)
            {
                var ms = DuneClient.CalculateReconnectDelay(liveBand, 3).TotalMilliseconds;

                Assert.True(ms > 0 && ms <= CeilingMs, $"a full-jitter draw escaped its band: {ms} ms");
                distinct.Add(Math.Round(ms, 3));
                if (ms < min) min = ms;
                if (ms > max) max = ms;
            }

            // 4000 draws of a band 1000 ms wide: the odds of a working generator failing to clear
            // these are not a flake to be tuned away, they are the defect being asserted against.
            Assert.True(max - min > 500, $"4000 draws covered only {max - min:F1} ms of a 1000 ms band");
            Assert.True(distinct.Count > 3000, $"4000 draws produced {distinct.Count} distinct waits");

            // Part two: attempt 3 of a doubling policy is 4000 ms against a 1000 ms ceiling, so the
            // band runs to 8000 ms and only the order of operations keeps it honest.
            var overCeiling = new ReconnectPolicy(
                enabled: true,
                maxAttempts: 10,
                initialDelay: TimeSpan.FromMilliseconds(1000),
                maxDelay: TimeSpan.FromMilliseconds(CeilingMs),
                backoffMultiplier: 2.0,
                jitter: 1.0);

            for (var i = 0; i < 4000; i++)
            {
                var ms = DuneClient.CalculateReconnectDelay(overCeiling, 3).TotalMilliseconds;

                Assert.True(ms > 0 && ms <= CeilingMs,
                    $"a wait already past the ceiling was scattered above it: {ms} ms");
            }
        }

        /// <summary>
        /// The edges of the arithmetic, all of which are reachable from a legal policy: a wait that
        /// rounds down to nothing, a product that overflows a double, a product that overflows a
        /// TimeSpan, and a first attempt whose exponent is zero. Every one of them has to come back as
        /// a positive wait rather than as a throw — this number is computed on a connection's failure
        /// path, where an exception would end the retry cycle in a way no application can see.
        /// </summary>
        [Fact]
        public void CalculateReconnectDelay_EveryDegenerateProduct_StillReturnsAPositiveWait()
        {
            var subMillisecond = new ReconnectPolicy(
                initialDelay: TimeSpan.FromTicks(1), maxDelay: TimeSpan.FromMilliseconds(1), jitter: 1.0);
            var overflowsADouble = new ReconnectPolicy(
                initialDelay: TimeSpan.FromSeconds(10), maxDelay: TimeSpan.MaxValue, backoffMultiplier: 10.0);
            var overflowsATimeSpan = new ReconnectPolicy(
                initialDelay: TimeSpan.MaxValue, maxDelay: TimeSpan.MaxValue, backoffMultiplier: 10.0);

            foreach (var policy in new[] { subMillisecond, overflowsADouble, overflowsATimeSpan })
            {
                for (var attempt = 1; attempt <= 40; attempt++)
                {
                    var delay = DuneClient.CalculateReconnectDelay(policy, attempt);

                    Assert.True(delay > TimeSpan.Zero,
                        $"policy {policy.InitialDelay}/{policy.BackoffMultiplier}/{policy.MaxDelay} attempt "
                        + $"{attempt} produced the wait {delay}: the timer cannot be armed with it");
                }
            }
        }

        /// <summary>
        /// The draw behind the jitter, on its own terms: in range, spread out, and still moving when
        /// many threads take it at once (a lost update that wedged the state at a fixed point would
        /// hand every client the same "random" wait forever, which is jitter that does nothing).
        /// </summary>
        [Fact]
        public void NextJitterUnit_UnderConcurrency_IsInRangeVariesAndNeverWedges()
        {
            const int threads = 8;
            const int perThread = 20000;
            var seen = new ConcurrentDictionary<double, byte>();
            var failures = new ConcurrentQueue<string>();

            Parallel.For(0, threads, _ =>
            {
                for (var i = 0; i < perThread; i++)
                {
                    var draw = DuneClient.NextJitterUnit();
                    if (draw < 0.0 || draw >= 1.0)
                    {
                        failures.Enqueue($"draw out of [0,1): {draw}");
                        continue;
                    }

                    seen.TryAdd(Math.Round(draw, 12), 0);
                }
            });

            // Dequeue-then-fail rather than Assert.True(isEmpty, first()): an assertion's message is
            // built whether or not the check passed, and First() on an empty queue is an
            // InvalidOperationException standing where a green run should have stood.
            while (failures.TryDequeue(out var problem))
                Assert.Fail(problem);
            // 160000 draws: a generator stuck on one value, or one whose low bits never move, shows
            // up here as a count far below the draws taken.
            Assert.True(seen.Count > 150000,
                $"{threads * perThread} concurrent draws produced only {seen.Count} distinct values");
        }
    }
}
