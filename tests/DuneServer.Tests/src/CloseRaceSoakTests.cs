using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using DuneApplication.Peer;

using DuneApplication.Peer.Interfaces;
using DunePresentation.Packet;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer.Interfaces;
using DuneTransport.BufferManager;
using Xunit;
using DuneClientApp = global::DuneClient.DuneClient;
using DuneClientPipelineApp = global::DuneClient.DuneClientPipeline;

namespace DuneServer.Tests
{
    /// <summary>
    /// Close/disconnect chaos soak.
    /// <para>
    /// The races this targets are teardown races: a close landing while an operation is in
    /// flight, a peer being disposed while its own failure report is on another thread, a
    /// stop arriving mid-accept, two ends deciding to disconnect at the same moment. Reading
    /// the code for these has stopped paying; the bugs hide in interleavings, so this file
    /// manufactures the interleavings at volume and asserts the invariants that must hold
    /// whatever order they happen in.
    /// </para>
    /// <para>
    /// A torn event read or a throw on a socket-completion thread kills the test process —
    /// that is the loudest possible failure and the primary thing being hunted. The asserted
    /// invariants catch the quieter class: a death reported twice, or never; a connection left
    /// in a live state after everything is closed; a pooled segment that never came home; an
    /// accepted socket nobody owns.
    /// </para>
    /// <para>
    /// Knobs, all optional, so a normal run stays seconds and a nightly run can be minutes:
    /// <c>DUNE_CHAOS_ROUNDS</c>, <c>DUNE_CHAOS_CLIENTS</c>, <c>DUNE_CHAOS_SEED</c>. The seed is
    /// printed on failure so a hit can be replayed exactly.
    /// </para>
    /// </summary>
    public class CloseRaceSoakTests
    {
        private const int DefaultRounds = 3;
        private const int DefaultClients = 8;

        private static readonly int Rounds = ReadInt("DUNE_CHAOS_ROUNDS", DefaultRounds);
        private static readonly int Clients = ReadInt("DUNE_CHAOS_CLIENTS", DefaultClients);
        private static int _seed = ReadInt("DUNE_CHAOS_SEED", Environment.TickCount & 0x7fff);

        private readonly List<string> _seeds = new();

        private static int ReadInt(string name, int fallback)
            => int.TryParse(Environment.GetEnvironmentVariable(name), out int v) && v > 0 ? v : fallback;

        private static string Describe(object? transport)
        {
            if (transport == null) return "<null>";
            string Pool(string pool)
            {
                var p = transport.GetType().GetProperty(pool, BindingFlags.NonPublic | BindingFlags.Instance)?.GetValue(transport);
                return p == null ? "?" : $"{(int)p.GetType().GetProperty("FreeCount")!.GetValue(p)!}/{(int)p.GetType().GetProperty("SegmentCount")!.GetValue(p)!}";
            }
            return $"send {Pool("_sendBuffer")} free, recv {Pool("_receiveBuffer")} free";
        }

        private static object Pool(object transport, string poolName)
            => transport.GetType().GetProperty(poolName, BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(transport)!;

        private static int FreeSlots(object transport, string poolName)
            => (int)Pool(transport, poolName).GetType().GetProperty("FreeCount")!.GetValue(Pool(transport, poolName))!;

        private static int PoolSize(object transport, string poolName)
            => (int)Pool(transport, poolName).GetType().GetProperty("SegmentCount")!.GetValue(Pool(transport, poolName))!;

        private static int PickFreePort()
        {
            for (int attempt = 0; attempt < 8; attempt++)
            {
                var probe = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
                probe.Bind(new IPEndPoint(IPAddress.Loopback, 0));
                var port = ((IPEndPoint)probe.LocalEndPoint!).Port;
                probe.Close();
                if (port >= 20000) return port;   // stay below the ephemeral range this box uses
            }
            throw new InvalidOperationException("could not pick a free port");
        }

        // ---- packets -------------------------------------------------------------------

        private sealed class NoisePacket : IPacket
        {
            public const ushort Id = 0x0900;
            public byte[] Payload { get; set; } = new byte[8];
            public Segment Segment { get; set; }
            public int PacketSize { get; set; }
            public ushort PacketId => Id;

            public void WriteFieldsToBuffer(Span<byte> buffer, out int bytesWritten)
            {
                Payload.CopyTo(buffer);
                bytesWritten = Payload.Length;
            }

            public bool ReadFieldsFromBuffer(ReadOnlySpan<byte> buffer, int length)
            {
                if (length < Payload.Length) return false;
                buffer.Slice(0, Payload.Length).CopyTo(Payload);
                return true;
            }
        }

        private sealed class EchoPacket : IPacket
        {
            public const ushort Id = 0x0901;
            public byte[] Payload { get; set; } = new byte[8];
            public Segment Segment { get; set; }
            public int PacketSize { get; set; }
            public ushort PacketId => Id;

            public void WriteFieldsToBuffer(Span<byte> buffer, out int bytesWritten)
            {
                Payload.CopyTo(buffer);
                bytesWritten = Payload.Length;
            }

            public bool ReadFieldsFromBuffer(ReadOnlySpan<byte> buffer, int length)
            {
                if (length < Payload.Length) return false;
                buffer.Slice(0, Payload.Length).CopyTo(Payload);
                return true;
            }
        }

        /// <summary>A server that answers, so traffic is flowing in both directions while it is being torn down.</summary>
        private sealed class ChaosServer : DuneServer
        {
            public ChaosServer(PacketRegistry registry) : base(registry) { }

            protected override bool HandlePacket(Guid peerId, IPacket packet)
            {
                if (packet is NoisePacket noise)
                {
                    EnqueueResponse(peerId, new EchoPacket { Payload = noise.Payload });
                    return true;
                }
                return false;
            }
        }

        // ---- bookkeeping ----------------------------------------------------------------

        /// <summary>Everything the invariants are measured over, for one round.</summary>
        private sealed class Round
        {
            public readonly ConcurrentBag<object> ClientTransports = new();
            public readonly ConcurrentBag<object> ServerTransports = new();
            public readonly ConcurrentDictionary<DuneClientApp, int> ClientEstablished = new();
            public readonly ConcurrentDictionary<DuneClientApp, int> ClientReports = new();
            public readonly ConcurrentDictionary<Guid, int> ServerReports = new();
            public readonly ConcurrentDictionary<Guid, int> ServerEstablished = new();
            public readonly ConcurrentQueue<string> Failures = new();

            /// <summary>Connects aimed at the live listener that it refused — recorded for
            /// the report, since it is a consequence of the cutoff, not the cutoff itself.</summary>
            public int ConnectRefusals;

            /// <summary>What each client was told, in order. When the counts disagree, the
            /// sequence is what says which announcement was the wrong one.</summary>
            public readonly ConcurrentDictionary<DuneClientApp, ConcurrentQueue<string>> Timeline = new();

            /// <summary>Set once a mode that closes the door has actually closed it. The
            /// premise for those modes is this, not a client's misfortune: a refusal needs a
            /// client still knocking at the right instant, which the round cannot arrange.</summary>
            public int Cutoff;
        }

        private static void Note(Round round, DuneClientApp client, string what)
            => round.Timeline.GetOrAdd(client, _ => new ConcurrentQueue<string>()).Enqueue(what);

        private static void Bump(ConcurrentDictionary<DuneClientApp, int> map, DuneClientApp key)
            => map.AddOrUpdate(key, 1, (_, v) => v + 1);

        private static void Bump(ConcurrentDictionary<Guid, int> map, Guid key)
            => map.AddOrUpdate(key, 1, (_, v) => v + 1);

        private static readonly ConcurrentQueue<string> Unobserved = new();

        private static void OnUnobserved(object? sender, UnobservedTaskExceptionEventArgs e)
            => Unobserved.Enqueue(e.Exception?.GetBaseException().ToString() ?? "<null>");

        static CloseRaceSoakTests()
        {
            // Unobserved task exceptions are the quiet half of a teardown bug: the
            // fire-and-forget continuations in the client (retry timers, backoff re-arms) have
            // nobody above them to catch a throw. Surface them instead of losing them.
            TaskScheduler.UnobservedTaskException += OnUnobserved;
        }

        // ---- the soak -------------------------------------------------------------------

        [Theory]
        [Trait("Category", "chaos")]
        [InlineData(1)]
        [InlineData(2)]
        [InlineData(3)]
        public void Chaos_TeardownRaces_InvariantsHold(int roundIndex)
        {
            int seed = _seed * 31 + roundIndex;
            _seeds.Add(seed.ToString());
            var rnd = new Random(seed);
            var round = new Round();

            var port = PickFreePort();
            var serverRegistry = new PacketRegistry();
            serverRegistry.RegisterHandler<NoisePacket>(NoisePacket.Id, null!, _ => _ => { });

            var server = new ChaosServer(serverRegistry);
            server.StartPipeline();
            Assert.True(server.TryStartListening("127.0.0.1", port, out var listenError),
                $"seed {seed}: listen failed: {listenError}");

            server.PeerManager.PeerConnected += peer =>
            {
                Bump(round.ServerEstablished, peer.PeerId);
                if (peer is DuneManagedPeer managed)
                    round.ServerTransports.Add(managed.Peer.Connection.Transport);
            };
            server.PeerManager.PeerDisconnected += (peer, _) => Bump(round.ServerReports, peer.PeerId);

            ChaosMode mode = (ChaosMode)rnd.Next(0, 5);

            // The server tears things down while the clients are mid-flight: killing a random
            // peer under a live client, closing the listener while accepts are in flight, or
            // stopping the whole server between two connects. Each of these races a different
            // teardown path (peer close, accept pump, full shutdown).
            var serverChaos = new Thread(() =>
            {
                int until = Environment.TickCount + 700;

                // This thread starts only once every client is connected: a door closed on an
                // empty room tests nothing, and every invariant below would be satisfied by
                // empty sets.
                while (Environment.TickCount < until)
                {
                    Thread.Sleep(rnd.Next(2, 12));
                    switch (mode)
                    {
                        case ChaosMode.ServerKillsPeer:
                            var victims = server.PeerManager.Peers.ToArray();
                            if (victims.Length > 0)
                                server.PeerManager.DisconnectPeer(victims[rnd.Next(victims.Length)].PeerId,
                                    (DisconnectReason)rnd.Next(0, 3));
                            break;
                        case ChaosMode.StopMidRound:
                            server.Stop();
                            Interlocked.Exchange(ref round.Cutoff, 1);
                            return;
                        case ChaosMode.StopListeningMidRound:
                            server.StopListening();
                            Interlocked.Exchange(ref round.Cutoff, 1);
                            break;
                    }
                }
            });
            serverChaos.IsBackground = true;

            var clients = new DuneClientApp[Clients];
            var workers = new Thread[Clients];

            for (int i = 0; i < Clients; i++)
            {
                var index = i;
                var clientRegistry = new PacketRegistry();
                clientRegistry.RegisterHandler<EchoPacket>(EchoPacket.Id, null!, _ => _ => { });

                var client = new DuneClientApp(clientRegistry)
                {
                    ReconnectPolicy = new ReconnectPolicy
                    {
                        Enabled = rnd.Next(0, 2) == 1,
                        MaxAttempts = 3,
                        InitialDelay = TimeSpan.FromMilliseconds(rnd.Next(1, 10)),
                        MaxDelay = TimeSpan.FromMilliseconds(20)
                    }
                };
                clients[index] = client;

                var pipeline = new DuneClientPipelineApp();
                client.Pipeline = pipeline;

                client.PeerConnected += managed =>
                {
                    Bump(round.ClientEstablished, client);
                    round.ClientTransports.Add(managed.Peer.Connection.Transport);
                    Note(round, client, "up");
                };
                client.PeerDisconnected += reason =>
                {
                    Bump(round.ClientReports, client);
                    Note(round, client, $"down:{reason}");
                };
                client.ConnectFailed += _ => { };

                workers[index] = new Thread(() => ClientChaos(client, port, rnd, mode, round));
                workers[index].IsBackground = true;

                // Warm-up: bring this client up before any chaos starts. The churn below is
                // deliberately careless — it fires Connects at a single-flight client, aims
                // some of them at a dead endpoint, and disconnects mid-attempt — which is
                // what makes the races, and also what makes the number of successful
                // connections it produces a matter of luck. A floor that is established by
                // construction is what lets the invariants be asserted at a fixed bar rather
                // than re-tuned every time a seed comes out thin.
                int upBy = Environment.TickCount + 1000;
                while (client.State != ConnectionState.Connected && Environment.TickCount < upBy)
                {
                    client.Connect("127.0.0.1", port);
                    Thread.Sleep(2);
                }

                Assert.True(client.State == ConnectionState.Connected,
                    $"seed {seed}, mode {mode}: client {index} never came up during warm-up "
                    + $"(state {client.State}) — the round cannot race a teardown it never built");
            }

            // Everyone is connected: now let the round try to break it.
            serverChaos.Start();

            foreach (var w in workers) w.Start();
            foreach (var w in workers) w.Join(TimeSpan.FromSeconds(60));
            serverChaos.Join(TimeSpan.FromSeconds(10));

            // Quiescence: let reports already in flight land, then take the census of what is
            // still open. Everything counted open here may legally end unannounced (it dies
            // inside Dispose, and nothing announces after Dispose); everything counted dead
            // MUST have been announced exactly once.
            // Close every connection on purpose, so each one has a path that announces it,
            // and only then take the census — and take it when nothing is moving any more,
            // not at an arbitrary instant. A count read while the socket threads are still
            // delivering reports is a number that describes no real state, and an equality
            // against it fails or passes by scheduling.
            // One sweep is not enough: a connect that was already in flight when the sweep
            // ran can complete after it, and an idle open connection looks exactly like a
            // settled one. So close, wait for the counters to stop, and close again if
            // anything is still live — until a pass finds nothing open. Only then does a
            // count over the round say something about missing reports rather than about a
            // connection that nobody in the test ever asked to close.
            int passes = 0;
            int stillLive = 0;
            for (; passes < 8; passes++)
            {
                foreach (var c in clients)
                {
                    try { c.Disconnect(); } catch (Exception ex) { round.Failures.Enqueue("client.Disconnect threw: " + ex); }
                }

                Assert.True(Settled(round),
                    $"seed {seed}, mode {mode}, clients {Clients}: the round never came to rest — connections "
                    + "kept appearing or dying after every client had been asked to disconnect, so no census "
                    + "of it would mean anything");

                // Settled means terminal, not "not Connected right now": the terminal set is
                // the one invariant 3 checks after disposal.
                stillLive = clients.Count(c => c.State is not (ConnectionState.Disconnected
                                                              or ConnectionState.FailedInitial
                                                              or ConnectionState.FailedMaxRetries));
                if (stillLive == 0) break;
            }

            Assert.True(stillLive == 0,
                $"seed {seed}, mode {mode}: {stillLive} client(s) were still live after {passes} close passes — "
                + "the census below cannot count their deaths because they have not died yet");

            int establishedAtCensus = round.ClientEstablished.Values.Sum();
            int reportsAtCensus = round.ClientReports.Values.Sum();
            var openPeersAtQuiescence = server.PeerManager.PeerCount;

            // Close everything down, then measure.
            foreach (var c in clients)
            {
                try { c.Dispose(); } catch (Exception ex) { round.Failures.Enqueue("client.Dispose threw: " + ex); }
            }
            try { server.Stop(); } catch (Exception ex) { round.Failures.Enqueue("server.Stop threw: " + ex); }
            // This teardown belongs to a synchronous soak body with no synchronisation context to
            // deadlock on, and the wait is both bounded and answered: the timeout is caught below
            // and recorded against the round, so it cannot be lost. Making the whole soak
            // asynchronous to satisfy the analyzer would shuffle a hundred lines of close-ordering
            // code for no gain, so the rule is waived here, with the reason.
#pragma warning disable xUnit1031 // Bounded wait in a sync soak teardown; the timeout is captured as a round failure.
            try { server.DisposeAsync().AsTask().Wait(TimeSpan.FromSeconds(15)); }
#pragma warning restore xUnit1031
            catch (Exception ex) { round.Failures.Enqueue("server.DisposeAsync threw: " + ex); }

            // Unobserved exceptions only surface when the abandoned task is finalised.
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();

            AssertInvariants(seed, mode, round, server, clients, establishedAtCensus, reportsAtCensus,
                openPeersAtQuiescence);
        }

        /// <summary>
        /// True once the round's counters stop moving. Convergence is the precondition for
        /// reading an exact number out of a concurrent round; no convergence, no census.
        /// </summary>
        private static bool Settled(Round round, int quietMs = 300, int budgetMs = 10000)
        {
            int last = -1;
            int quietFor = 0;
            int deadline = Environment.TickCount + budgetMs;

            while (Environment.TickCount < deadline)
            {
                int now = round.ClientEstablished.Values.Sum()
                        + round.ClientReports.Values.Sum()
                        + round.ServerEstablished.Values.Sum()
                        + round.ServerReports.Values.Sum();

                quietFor = now == last ? quietFor + 25 : 0;
                last = now;
                if (quietFor >= quietMs) return true;

                Thread.Sleep(25);
            }

            return false;
        }

        private enum ChaosMode
        {
            ClientDisconnects = 0,
            ClientDisposesMidFlight = 1,
            ServerKillsPeer = 2,
            StopMidRound = 3,
            StopListeningMidRound = 4
        }

        /// <summary>
        /// One client's lifetime, chosen at random: connect to the live server and push traffic
        /// while something tears it down, or hammer a dead endpoint so the failure and retry
        /// machinery runs concurrently with disposal. Both are timed to overlap in-flight I/O —
        /// a teardown with nothing outstanding is the easy case and proves almost nothing.
        /// </summary>
        /// <summary>Connect to the live listener, recording a refusal so the round can tell
        /// "the server turned me away" apart from "nobody ever tried".</summary>
        private static bool Live(DuneClientApp client, int port, Round round)
        {
            if (client.Connect("127.0.0.1", port))
            {
                Note(round, client, "connect");
                return true;
            }

            Note(round, client, "connect-refused");
            Interlocked.Increment(ref round.ConnectRefusals);
            return false;
        }

        private void ClientChaos(DuneClientApp client, int port, Random rnd, ChaosMode mode, Round round)
        {
            const int deadPort = 1;   // privileged and unbindable: a connect to it always refuses
            int iterations = rnd.Next(2, 6);

            for (int i = 0; i < iterations; i++)
            {
                switch (rnd.Next(0, 6))
                {
                    case 0: // the endpoint that cannot be reached, driving failure + retry + cancel
                        client.Connect("127.0.0.1", deadPort);
                        break;

                    case 1: // connect, push, and disconnect while the pushes are in flight
                        if (Live(client, port, round))
                        {
                            PushTraffic(client, rnd, bursts: rnd.Next(1, 6));
                            Thread.Sleep(rnd.Next(0, 5));
                            client.Disconnect();
                        }
                        break;

                    case 2: // connect, then Dispose without disconnecting: teardown through the back door
                        if (Live(client, port, round))
                        {
                            PushTraffic(client, rnd, bursts: rnd.Next(1, 8));
                            Thread.Sleep(rnd.Next(0, 3));
                        }
                        break;

                    case 3: // two Connects back to back, then a Disconnect racing the second
                        Live(client, port, round);
                        Live(client, port, round);
                        Thread.Sleep(rnd.Next(0, 4));
                        client.Disconnect();
                        break;

                    case 4: // Disconnect against a client that never connected
                        client.Disconnect();
                        Live(client, port, round);
                        break;

                    default: // connect and leave it up, so the server side gets to kill it
                        Live(client, port, round);
                        PushTraffic(client, rnd, bursts: rnd.Next(2, 10));
                        break;
                }

            }
        }

        /// <summary>Send a few packets, ignoring refusal — a refusal is a legitimate answer.</summary>
        private static void PushTraffic(DuneClientApp client, Random rnd, int bursts)
        {
            for (int i = 0; i < bursts; i++)
            {
                if (client.CurrentPeer is not DuneManagedPeer managed || !managed.IsConnected) return;

                var packet = new NoisePacket();
                rnd.NextBytes(packet.Payload);
                var (segment, error) = managed.Peer.SerializeAndEncrypt(packet);
                if (!segment.HasValue) return;   // pool momentarily empty: fine, stop pushing

                if (!managed.EnqueueSend(packet, segment!.Value, packet.PacketSize))
                    return;
            }
        }

        // ---- the invariants -------------------------------------------------------------

        private void AssertInvariants(int seed, ChaosMode mode, Round round, ChaosServer server,
            DuneClientApp[] clients, int establishedAtCensus, int reportsAtCensus, int openPeersAtQuiescence)
        {
            string ctx = $"seed {seed}, mode {mode}, clients {Clients}";

            // -1. The soak actually happened. Every invariant below is an equality over what
            //     the round produced, so a round that established nothing would satisfy all of
            //     them by arithmetic — a green soak that exercised nothing is worse than no
            //     soak, because it is read as evidence. Demand real work before crediting it.
            int establishedTotal = round.ClientEstablished.Values.Sum();

            // Two of the five modes close the door on purpose: they stop the listener, or the
            // whole server, while clients are still knocking. Demanding that every client got
            // in contradicts the mode — the round then fails for doing its job. What the
            // equality invariants below need is enough real connections for an equality to
            // bind, plus the refusal count that shows the cutoff itself happened.
            // "Every client connected" is not a premise any mode can promise: Connect is
            // single-flight, and the churn deliberately aims one attempt at a dead endpoint
            // and fires a second Connect at the live port while that one is still running
            // (case 3 of the churn), so a refusal is part of the script. What every invariant
            // below needs is enough traffic for its bound to bite, and nothing more.
            bool cutsListeningOff = mode is ChaosMode.StopMidRound or ChaosMode.StopListeningMidRound;
            int requiredEstablishments = Math.Max(4, Clients / 2);

            Assert.True(establishedTotal >= requiredEstablishments,
                $"{ctx}: only {establishedTotal} connection(s) were established across {Clients} client(s) "
                + $"(mode {mode} needs at least {requiredEstablishments}) — the soak did not run the paths "
                + "it exists to test");
            if (cutsListeningOff)
            {
                Assert.True(Volatile.Read(ref round.Cutoff) == 1,
                    $"{ctx}: {mode} never closed the listener — the close-versus-accept race this mode "
                    + $"exists to run did not happen (refusals seen: {Volatile.Read(ref round.ConnectRefusals)})");
            }
            Assert.True(round.ServerEstablished.Count > 0, $"{ctx}: the server never accepted a single peer");
            Assert.True(round.ClientTransports.Count >= requiredEstablishments,
                $"{ctx}: only {round.ClientTransports.Count} client transport(s) captured, so the buffer "
                + "invariant below checked almost nothing");
            Assert.True(round.ServerTransports.Count > 0,
                $"{ctx}: no server transport was captured, so the server-side buffer invariant checked nothing");
            Assert.True(establishedAtCensus > 0,
                $"{ctx}: nothing was ever established — nothing was torn down");

            // 0. Nothing complained on the way, and nothing was swallowed by a best-effort path.
            Assert.True(round.Failures.IsEmpty, $"{ctx}: teardown reported failures: {string.Join(" | ", round.Failures.Take(4))}");

            // 1. Every connection that came up was reported dead exactly once — read from a
            //    census taken after the round came to rest, with every connection closed on
            //    purpose, so the count is a fact rather than a snapshot of a race. A short
            //    count is a peer the application is still holding; a long count is the same
            //    death announced twice.
            Assert.True(reportsAtCensus == establishedAtCensus,
                $"{ctx}: {establishedAtCensus} connection(s) came up and the round settled, so "
                + $"{establishedAtCensus} death(s) had to be announced; got {reportsAtCensus}. A missing report "
                + "leaves the application holding a peer that is gone; an extra one means the transport "
                + "report and the local teardown both announced the same death. Per client (established/reported): "
                + string.Join(", ", round.ClientEstablished.Select(kv =>
                    $"{kv.Key.GetHashCode():X4}:{kv.Value}/{(round.ClientReports.TryGetValue(kv.Key, out int rr) ? rr : 0)}"))
                + Environment.NewLine
                + string.Join(Environment.NewLine, round.ClientEstablished
                    .Where(kv => kv.Value != (round.ClientReports.TryGetValue(kv.Key, out int rr2) ? rr2 : 0))
                    .Select(kv => $"  {kv.Key.GetHashCode():X4}: "
                        + string.Join(" -> ", round.Timeline.TryGetValue(kv.Key, out var q) ? q : Enumerable.Empty<string>()))));

            // Per client, so one client's missing report is not masked by another's extra.
            foreach (var (client, established) in round.ClientEstablished)
            {
                int reports = round.ClientReports.TryGetValue(client, out int r) ? r : 0;
                Assert.True(reports == established,
                    $"{ctx}: a client established {established} connection(s) and every one of them ended, "
                    + $"but {reports} death(s) were reported to it");
            }

            foreach (var (peerId, established) in round.ServerEstablished)
            {
                int reports = round.ServerReports.TryGetValue(peerId, out int r) ? r : 0;
                // The server keeps no per-peer "still registered" flag after removal, so the
                // ceiling is what matters here: never more than one report per death, and never
                // a second one for a peer that is still registered.
                Assert.True(reports == established,
                    $"{ctx}: server peer {peerId:N} came up {established} time(s) and the round settled with "
                    + $"{server.PeerManager.PeerCount} peer(s) still registered, so it had to be reported dead "
                    + $"{established} time(s); got {reports}");
            }

            // 2. Nothing is left holding a connection or a session slot. (The census said
            //    how many were open before disposal; after it, the manager must be empty.)
            Assert.True(server.PeerManager.PeerCount == 0,
                $"{ctx}: {server.PeerManager.PeerCount} peer(s) still registered after full teardown");

            // 3. No client is left in a live state after disposal: a settled-late transition
            //    (an announce that landed after the terminal one) shows up here.
            foreach (var client in clients)
            {
                global::DuneApplication.Peer.ConnectionState state = client.State;
                Assert.True(state is ConnectionState.Disconnected or ConnectionState.FailedInitial or ConnectionState.FailedMaxRetries,
                    $"{ctx}: a disposed client settled in the live state {state}");
            }

            // 4. Every pooled segment came home on every transport that was ever attached.
            //    A slot lost to a teardown race is gone for the life of that connection, and
            //    this is the only place the whole stack's buffer arithmetic is checked at once.
            foreach (var t in round.ClientTransports)
                AssertPoolsClean(t, $"{ctx}: client transport");
            foreach (var t in round.ServerTransports)
                AssertPoolsClean(t, $"{ctx}: server transport");

            // 5. No abandoned continuation faulted on the way out.
            Assert.True(Unobserved.IsEmpty,
                $"{ctx}: unobserved task exception(s) during the soak: {string.Join(" | ", Unobserved.Take(3))}");
        }

        private static void AssertPoolsClean(object transport, string what)
        {
            int sendLeaked = PoolSize(transport, "_sendBuffer") - FreeSlots(transport, "_sendBuffer");
            int recvLeaked = PoolSize(transport, "_receiveBuffer") - FreeSlots(transport, "_receiveBuffer");
            Assert.True(sendLeaked == 0 && recvLeaked == 0,
                $"{what} leaked buffers after teardown ({sendLeaked} send, {recvLeaked} receive still leased) — {Describe(transport)}");

            // The count being right is necessary, not sufficient. A slot released while a
            // second owner still held it goes back on the free list once and the count still
            // comes out at zero leaked — what it cost is two connections writing into one
            // buffer. At rest the list must hold every slot exactly once, which is what a
            // doubled slot fails and a lost slot fails.
            foreach (string poolName in new[] { "_sendBuffer", "_receiveBuffer" })
            {
                int[] free = FreeSlotIndexes(transport, poolName);
                var duplicated = free.GroupBy(index => index).Where(group => group.Count() > 1)
                    .Select(group => group.Key).ToArray();
                Assert.True(duplicated.Length == 0,
                    $"{what}'s {poolName} lists slot(s) {string.Join(",", duplicated)} twice after teardown: "
                    + $"a slot was released while somebody else still held it — {Describe(transport)}");
                Assert.True(free.Distinct().Count() == free.Length && free.Length == PoolSize(transport, poolName),
                    $"{what}'s {poolName} holds {free.Length} entries for {PoolSize(transport, poolName)} slots "
                    + $"({free.Distinct().Count()} distinct) — {Describe(transport)}");
            }
        }

        private static int[] FreeSlotIndexes(object transport, string poolName)
        {
            var pool = Pool(transport, poolName);
            var queue = pool.GetType().GetField("freeSegments",
                System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!.GetValue(pool)!;
            return ((System.Collections.Generic.IEnumerable<int>)queue).ToArray();
        }
    }
}
