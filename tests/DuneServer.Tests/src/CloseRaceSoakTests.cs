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
                if (port >= 20000) return port;
            }
            throw new InvalidOperationException("could not pick a free port");
        }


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
            TaskScheduler.UnobservedTaskException += OnUnobserved;
        }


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

            var serverChaos = new Thread(() =>
            {
                int until = Environment.TickCount + 700;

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

            serverChaos.Start();

            foreach (var w in workers) w.Start();
            foreach (var w in workers) w.Join(TimeSpan.FromSeconds(60));
            serverChaos.Join(TimeSpan.FromSeconds(10));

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

            foreach (var c in clients)
            {
                try { c.Dispose(); } catch (Exception ex) { round.Failures.Enqueue("client.Dispose threw: " + ex); }
            }
            try { server.Stop(); } catch (Exception ex) { round.Failures.Enqueue("server.Stop threw: " + ex); }
#pragma warning disable xUnit1031 // Bounded wait in a sync soak teardown; the timeout is captured as a round failure.
            try { server.DisposeAsync().AsTask().Wait(TimeSpan.FromSeconds(15)); }
#pragma warning restore xUnit1031
            catch (Exception ex) { round.Failures.Enqueue("server.DisposeAsync threw: " + ex); }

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
            const int deadPort = 1;
            int iterations = rnd.Next(2, 6);

            for (int i = 0; i < iterations; i++)
            {
                switch (rnd.Next(0, 6))
                {
                    case 0:
                        client.Connect("127.0.0.1", deadPort);
                        break;

                    case 1:
                        if (Live(client, port, round))
                        {
                            PushTraffic(client, rnd, bursts: rnd.Next(1, 6));
                            Thread.Sleep(rnd.Next(0, 5));
                            client.Disconnect();
                        }
                        break;

                    case 2:
                        if (Live(client, port, round))
                        {
                            PushTraffic(client, rnd, bursts: rnd.Next(1, 8));
                            Thread.Sleep(rnd.Next(0, 3));
                        }
                        break;

                    case 3:
                        Live(client, port, round);
                        Live(client, port, round);
                        Thread.Sleep(rnd.Next(0, 4));
                        client.Disconnect();
                        break;

                    case 4:
                        client.Disconnect();
                        Live(client, port, round);
                        break;

                    default:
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
                if (!segment.HasValue) return;

                if (!managed.EnqueueSend(packet, segment!.Value, packet.PacketSize))
                    return;
            }
        }


        private void AssertInvariants(int seed, ChaosMode mode, Round round, ChaosServer server,
            DuneClientApp[] clients, int establishedAtCensus, int reportsAtCensus, int openPeersAtQuiescence)
        {
            string ctx = $"seed {seed}, mode {mode}, clients {Clients}";

            int establishedTotal = round.ClientEstablished.Values.Sum();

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

            Assert.True(round.Failures.IsEmpty, $"{ctx}: teardown reported failures: {string.Join(" | ", round.Failures.Take(4))}");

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
                Assert.True(reports == established,
                    $"{ctx}: server peer {peerId:N} came up {established} time(s) and the round settled with "
                    + $"{server.PeerManager.PeerCount} peer(s) still registered, so it had to be reported dead "
                    + $"{established} time(s); got {reports}");
            }

            Assert.True(server.PeerManager.PeerCount == 0,
                $"{ctx}: {server.PeerManager.PeerCount} peer(s) still registered after full teardown");

            foreach (var client in clients)
            {
                global::DuneApplication.Peer.ConnectionState state = client.State;
                Assert.True(state is ConnectionState.Disconnected or ConnectionState.FailedInitial or ConnectionState.FailedMaxRetries,
                    $"{ctx}: a disposed client settled in the live state {state}");
            }

            foreach (var t in round.ClientTransports)
                AssertPoolsClean(t, $"{ctx}: client transport");
            foreach (var t in round.ServerTransports)
                AssertPoolsClean(t, $"{ctx}: server transport");

            Assert.True(Unobserved.IsEmpty,
                $"{ctx}: unobserved task exception(s) during the soak: {string.Join(" | ", Unobserved.Take(3))}");
        }

        private static void AssertPoolsClean(object transport, string what)
        {
            int sendLeaked = PoolSize(transport, "_sendBuffer") - FreeSlots(transport, "_sendBuffer");
            int recvLeaked = PoolSize(transport, "_receiveBuffer") - FreeSlots(transport, "_receiveBuffer");
            Assert.True(sendLeaked == 0 && recvLeaked == 0,
                $"{what} leaked buffers after teardown ({sendLeaked} send, {recvLeaked} receive still leased) — {Describe(transport)}");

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
