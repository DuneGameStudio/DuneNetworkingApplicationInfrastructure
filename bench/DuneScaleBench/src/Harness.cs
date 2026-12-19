using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneClient;
using DunePresentation.Packet;
using DuneTransport.BufferManager;
using DuneTransport.Transport;
using DuneClientApp = global::DuneClient.DuneClient;
using DuneClientPipelineApp = global::DuneClient.DuneClientPipeline;

namespace DuneScaleBench
{
    /// <summary>
    /// The accepting half: K servers on K ports, each with its pipeline running.
    /// </summary>
    /// <remarks>
    /// <para>
    /// K ports rather than one, because of the machine rather than the library: a loopback
    /// connection consumes a local port from <c>ip_local_port_range</c> per distinct
    /// (source address, destination address, destination port) tuple, and on this box that range is
    /// about 28 000 wide. One listener therefore caps the experiment at ~28 000 connections, and the
    /// cap would be measured instead of the library. With K listeners the ceiling is K × the range,
    /// which is also how a real server of this size is deployed.
    /// </para>
    /// <para>
    /// Everything the servers report goes through the pipeline's own sinks where the library has
    /// them (drops, errors) and through counters where it does not, so a run that silently lost
    /// packets says so in its own output.
    /// </para>
    /// </remarks>
    internal sealed class ServerHarness : IDisposable
    {
        private readonly Options _options;
        private readonly JsonlWriter _jsonl;
        private readonly EchoServer[] _servers;
        private long _acceptFailures;
        private long _pipelineErrors;
        private long _drops;

        public ServerHarness(Options options, JsonlWriter jsonl)
        {
            _options = options;
            _jsonl = jsonl;
            var poolSizing = new TransportOptions
            {
                SegmentSize = options.SegmentSize,
                SegmentCount = options.SegmentCount,
            };

            _servers = new EchoServer[options.Servers];
            for (var i = 0; i < _servers.Length; i++)
            {
                // 0 means "ask the library": passing 0 through the constructor's optional parameter is
                // how the run ends up reporting the server's real backlog rather than a number the
                // harness made up.
                var backlog = options.ListenBacklog == 0
                    ? global::DuneServer.DuneServer.DefaultListenBacklog
                    : options.ListenBacklog;
                _servers[i] = new EchoServer(BenchRegistry.Create(), poolSizing, int.MaxValue, backlog);
            }
        }

        /// <summary>Starts every server's pipeline and listener. Throws if a port will not answer.</summary>
        public void Start()
        {
            for (var i = 0; i < _servers.Length; i++)
            {
                var server = _servers[i];
                var port = _options.PortBase + i;

                server.Pipeline.ErrorSink = (stage, peer, error) =>
                {
                    Interlocked.Increment(ref _pipelineErrors);
                    _jsonl.Write("server_error",
                        "\"stage\":\"" + stage + "\",\"peer\":\"" + peer + "\",\"error\":\"" + Escape(error.Message) + "\"");
                };
                server.Pipeline.PacketDropped += _ => Interlocked.Increment(ref _drops);
                server.PeerManager.PeerDisconnected += (_, _) => server.NotePeerClosed();
                server.AcceptFailed += error =>
                {
                    Interlocked.Increment(ref _acceptFailures);
                    _jsonl.Write("accept_failed", "\"error\":\"" + error + "\"");
                };

                server.StartPipeline();
                if (!server.TryStartListening(_options.Host, port, out var listenError))
                    throw new InvalidOperationException(
                        $"listener {i} on {_options.Host}:{port} refused to start: {listenError}");
            }
        }

        public int LivePeers => _servers.Sum(s => s.LivePeers);
        public long Accepted => _servers.Sum(s => s.Accepted);

        public string Counters()
        {
            long accepted = 0, closed = 0, pings = 0, echoed = 0, unknown = 0; var live = 0;
            foreach (var server in _servers)
            {
                accepted += server.Accepted;
                live += server.LivePeers;
                closed += server.Closed;
                pings += server.Pings;
                echoed += server.Echoed;
                unknown += server.UnknownPackets;
            }

            return "\"listen_backlog\":" + (_servers.Length > 0 ? _servers[0].ListenBacklog : 0)
                + ",\"server_accepted\":" + accepted + ",\"server_live_peers\":" + live
                + ",\"server_closed\":" + closed
                + ",\"server_pings\":" + pings + ",\"server_echoed\":" + echoed
                + ",\"server_unknown_packets\":" + unknown
                + ",\"server_accept_failures\":" + Volatile.Read(ref _acceptFailures)
                + ",\"server_pipeline_errors\":" + Volatile.Read(ref _pipelineErrors)
                + ",\"server_drops\":" + Volatile.Read(ref _drops);
        }

        public void StopAll()
        {
            foreach (var server in _servers)
            {
                server.Stop(DisconnectReason.ServerShutdown);
                server.Dispose();
            }
        }

        public void Dispose() => StopAll();

        /// <summary>Makes a string safe to drop inside a JSON string value: one line, no quotes.</summary>
        private static string Escape(string? text) =>
            (text ?? "").Replace("\\", "\\\\").Replace("\"", "\\\"").Replace("\n", " ").Replace("\r", " ");
    }

    /// <summary>
    /// The dialling half: N clients, each a full stack (client + pipeline + managed peer), plus the
    /// measurements that only the caller can take — when the attempt was made and when the connection
    /// was announced.
    /// </summary>
    /// <remarks>
    /// <para>
    /// One registry for the whole process: it is a concurrent map that is written once at start-up,
    /// and 100 000 copies of it would be measuring the harness.
    /// </para>
    /// <para>
    /// The per-connection work is done by a shared handler plus one closure per client that captures
    /// only the client's index. That closure is harness overhead (about 32 bytes a connection, a few
    /// megabytes at 100 000) and it is the price of naming WHICH connection answered; the report
    /// counts it rather than pretending the measurement is free.
    /// </para>
    /// </remarks>
    internal sealed class ClientHarness : IDisposable
    {
        private readonly Options _options;
        private readonly JsonlWriter _jsonl;
        private readonly PacketRegistry _registry = BenchRegistry.Create();
        private readonly DuneClientApp[] _clients;
        private readonly DuneClientPipelineApp?[] _pipelines;
        private readonly IManagedPeer?[] _peers;
        private readonly long[] _sendTicks;
        private readonly LatencyHistogram _connectLatency;
        private readonly LatencyHistogram _roundTrip;
        private readonly ConcurrentDictionary<SocketError, int> _connectErrors = new();

        private long _confirmed;
        private long _declined;
        private long _failed;
        private long _disconnected;
        private long _enqueueFailures;
        private long _answered;
        private LatencyHistogram? _roundHistogram;
        private long _clientDrops;
        private long _round;
        private long _trafficSent;

        public ClientHarness(Options options, JsonlWriter jsonl)
        {
            _options = options;
            _jsonl = jsonl;
            _clients = new DuneClientApp[options.Connections];
            _pipelines = new DuneClientPipelineApp?[options.Connections];
            _peers = new IManagedPeer?[options.Connections];
            _sendTicks = new long[options.Connections];
            _connectLatency = new LatencyHistogram(options.Connections);
            _roundTrip = new LatencyHistogram(options.Connections * Math.Max(1, options.TrafficRounds));
        }

        public long Confirmed => Volatile.Read(ref _confirmed);
        public long Failed => Volatile.Read(ref _failed);
        public long Declined => Volatile.Read(ref _declined);

        /// <summary>
        /// Opens connections in batches, waiting for each batch to be announced before starting the
        /// next.
        /// </summary>
        /// <remarks>
        /// The wait is the pacing, and it is not a courtesy: a ramp with no back pressure measures
        /// the listen backlog and the accept queue rather than the library's ability to hold
        /// connections, and it ends in refused sockets that look like a library failure. Returns false
        /// when it stopped early, with the reason in the returned string.
        /// </remarks>
        public async Task<(bool Completed, string Reason)> RampAsync()
        {
            var target = _options.Connections;
            var overall = Stopwatch.StartNew();
            var started = 0;

            while (started < target)
            {
                var thisBatch = Math.Min(_options.Batch, target - started);
                for (var k = 0; k < thisBatch; k++) StartOne(started + k);
                started += thisBatch;

                var wait = Stopwatch.StartNew();
                var want = started;
                while (Confirmed + Failed + Declined < want
                       && wait.Elapsed.TotalSeconds < _options.ConnectTimeoutSeconds)
                    await Task.Delay(5).ConfigureAwait(false);

                _jsonl.Write("ramp_step",
                    "\"started\":" + started + ",\"confirmed\":" + Confirmed + ",\"failed\":" + Failed
                    + ",\"declined\":" + Declined + ",\"batch_ms\":"
                    + wait.Elapsed.TotalMilliseconds.ToString("F1", CultureInfo.InvariantCulture)
                    + "," + SelfMetrics.Fields(""));

                if (_options.MaxRssMb > 0 && Environment.WorkingSet > (long)_options.MaxRssMb * 1024 * 1024)
                    return (false, $"stopped at {started} of {target}: RSS passed the {(_options.MaxRssMb / 1024.0):F1} GiB watchdog");

                if (Confirmed + Failed + Declined < want)
                    return (false, $"stalled at {started} of {target}: {want - (Confirmed + Failed + Declined)} attempts neither announced nor refused within {_options.ConnectTimeoutSeconds} s");

                if (_options.BatchPauseMs > 0) await Task.Delay(_options.BatchPauseMs).ConfigureAwait(false);
            }

            _jsonl.Write("ramp_done",
                "\"connections\":" + Confirmed + ",\"seconds\":"
                + (overall.Elapsed.TotalSeconds).ToString("F2", CultureInfo.InvariantCulture)
                + ",\"per_second\":" + (Confirmed / Math.Max(0.001, overall.Elapsed.TotalSeconds)).ToString("F0", CultureInfo.InvariantCulture)
                + "," + _connectLatency.Fields("connect_latency") + "," + SelfMetrics.Fields(""));

            return (true, "");
        }

        private void StartOne(int index)
        {
            var client = new DuneClientApp(_registry, encryptorFactory: null, new TransportOptions
            {
                SegmentSize = _options.SegmentSize,
                SegmentCount = _options.SegmentCount,
            });

            if (_options.ClientPipelines)
            {
                var pipeline = new DuneClientPipelineApp();
                var captured = index;
                pipeline.PacketHandler = packet =>
                {
                    if (packet is PongPacket pong && pong.Round == Volatile.Read(ref _round))
                    {
                        var now = Stopwatch.GetTimestamp();
                        _roundTrip.Add(pong.SendTimestamp, now);
                        Volatile.Read(ref _roundHistogram)?.Add(pong.SendTimestamp, now);
                        Interlocked.Increment(ref _answered);
                    }
                };
                // The pipeline's own drop report, counted rather than logged: a client at this scale
                // that starts dropping packets is the measurement, and a per-connection log line for
                // it would be the thing that slows the run down.
                pipeline.PacketDropped += _ => Interlocked.Increment(ref _clientDrops);

                _pipelines[index] = pipeline;
                client.Pipeline = pipeline;
            }

            var startTicks = Stopwatch.GetTimestamp();
            client.PeerConnected += peer =>
            {
                _peers[index] = peer;
                _connectLatency.Add(startTicks, Stopwatch.GetTimestamp());
                Interlocked.Increment(ref _confirmed);
            };
            client.PeerDisconnected += _ => Interlocked.Increment(ref _disconnected);
            client.ConnectFailed += error =>
            {
                Interlocked.Increment(ref _failed);
                _connectErrors.AddOrUpdate(error, 1, (_, n) => n + 1);
            };

            _clients[index] = client;
            if (!client.Connect(_options.Host, _options.PortBase + (index % _options.Servers)))
                Interlocked.Increment(ref _declined);
        }

        /// <summary>
        /// One ping per live connection per round, in paced batches, measuring the round trip from the
        /// sender's own clock to the answer's arrival.
        /// </summary>
        /// <remarks>
        /// A connection whose send queue refuses the packet is counted, not retried: at this scale a
        /// refusal is the measurement (it is the queue doing its job), and a retry loop in the harness
        /// would hide it.
        /// </remarks>
        public async Task RunTrafficAsync()
        {
            for (var round = 1; round <= Math.Max(1, _options.TrafficRounds); round++)
            {
                Volatile.Write(ref _round, round);
                var sent = 0; var refused = 0;
                var clock = Stopwatch.StartNew();

                // Per-round counters, because the cumulative ones hide the thing that matters here:
                // how many answers had NOT arrived when the round gave up. A round that reports
                // "sent 100, answered 100" from a counter that also counts the NEXT round's answers
                // is a report that cannot distinguish "all arrived" from "all arrived late".
                var roundTrip = new LatencyHistogram(_clients.Length + 1);
                var answeredBeforeRound = Volatile.Read(ref _answered);
                Volatile.Write(ref _roundHistogram, roundTrip);
                var expectedThisRound = 0;

                for (var from = 0; from < _clients.Length; from += _options.TrafficBatch)
                {
                    var to = Math.Min(from + _options.TrafficBatch, _clients.Length);
                    var expected = 0;

                    // Snapshot the answer counter BEFORE the first send, not after. Measured here
                    // because the wrong order is invisible in exactly the way that produces a
                    // frightening result: a warm round trip is about a millisecond, so answers land
                    // while the batch is still being sent, and a snapshot taken afterwards has already
                    // counted them — the wait then asks for `expected` answers that can never come and
                    // burns the whole timeout. That turned a 1 ms round trip into a reported 10 s one,
                    // and it made a healthy fleet look like it was draining at 400 messages a second.
                    var answeredBefore = Volatile.Read(ref _answered);

                    for (var i = from; i < to; i++)
                    {
                        if (_peers[i] is not DuneManagedPeer managed || !managed.IsConnected) continue;

                        var packet = new PingPacket
                        {
                            Index = i,
                            Round = round,
                            SendTimestamp = Stopwatch.GetTimestamp(),
                        };
                        _sendTicks[i] = packet.SendTimestamp;

                        var (segment, _) = managed.Peer.SerializeAndEncrypt(packet);
                        if (segment == null || !managed.EnqueueSend(packet, segment.Value, packet.PacketSize))
                        {
                            refused++;
                            Interlocked.Increment(ref _enqueueFailures);
                            continue;
                        }

                        expected++;
                        sent++;
                    }

                    var wait = Stopwatch.StartNew();
                    while (Volatile.Read(ref _answered) - answeredBefore < expected
                           && wait.ElapsedMilliseconds < _options.TrafficTimeoutMs)
                        await Task.Delay(2).ConfigureAwait(false);

                    expectedThisRound += expected;
                    Interlocked.Add(ref _trafficSent, expected);
                }

                var answeredThisRound = Volatile.Read(ref _answered) - answeredBeforeRound;
                _jsonl.Write("traffic_round",
                    "\"round\":" + round + ",\"sent\":" + sent + ",\"enqueue_refused\":" + refused
                    + ",\"answered\":" + (Volatile.Read(ref _answered))
                    + ",\"answered_in_round\":" + answeredThisRound
                    + ",\"missing_when_round_gave_up\":" + (expectedThisRound - answeredThisRound)
                    + ",\"timeout_ms\":" + _options.TrafficTimeoutMs
                    + ",\"seconds\":" + clock.Elapsed.TotalSeconds.ToString("F2", CultureInfo.InvariantCulture)
                    + ",\"messages_per_second\":" + (sent / Math.Max(0.001, clock.Elapsed.TotalSeconds)).ToString("F0", CultureInfo.InvariantCulture)
                    + "," + roundTrip.Fields("round_trip_in_round")
                    + "," + _roundTrip.Fields("round_trip") + "," + SelfMetrics.Fields(""));
            }
        }

        public void WriteSample(string kind, string extra) =>
            _jsonl.Write(kind, "\"confirmed\":" + Confirmed + ",\"disconnected\":" + Volatile.Read(ref _disconnected)
                + ",\"failed\":" + Failed + ",\"declined\":" + Declined
                + ",\"client_drops\":" + Volatile.Read(ref _clientDrops)
                + ",\"connect_errors\":" + JsonErrors() + (extra.Length == 0 ? "" : "," + extra)
                + "," + SelfMetrics.Fields(""));

        private string JsonErrors()
        {
            if (_connectErrors.IsEmpty) return "{}";
            var text = new StringBuilder("{");
            foreach (var pair in _connectErrors.OrderByDescending(p => p.Value))
                text.Append('"').Append(pair.Key).Append("\":").Append(pair.Value).Append(',');
            text.Length--;
            return text.Append('}').ToString();
        }

        /// <summary>Closes every connection, waits for the server side to notice, then reports what the process still holds.</summary>
        public async Task TeardownAsync(ServerHarness? servers)
        {
            var clock = Stopwatch.StartNew();
            var before = Environment.WorkingSet;

            for (var i = 0; i < _clients.Length; i++)
            {
                try { _clients[i]?.Disconnect(DisconnectReason.None); }
                catch (Exception ex) { _jsonl.Write("teardown_error", "\"index\":" + i + ",\"error\":\"" + ex.GetType().Name + "\""); }
            }

            var settle = Stopwatch.StartNew();
            while (servers != null && servers.LivePeers > 0 && settle.Elapsed.TotalSeconds < 30)
                await Task.Delay(50).ConfigureAwait(false);

            for (var i = 0; i < _clients.Length; i++)
            {
                try { _pipelines[i]?.Dispose(); } catch { }
                try { _clients[i]?.Dispose(); } catch { }
                _clients[i] = null!;
                _pipelines[i] = null;
                _peers[i] = null;
            }

            // Two passes: the first collects what the closures dropped, the second collects what the
            // first freed. Reporting after one pass would attribute the first pass's own garbage to
            // the library.
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();

            _jsonl.Write("teardown",
                "\"seconds\":" + clock.Elapsed.TotalSeconds.ToString("F2", CultureInfo.InvariantCulture)
                + ",\"server_live_peers_after\":" + (servers?.LivePeers ?? -1)
                + ",\"disconnected\":" + Volatile.Read(ref _disconnected)
                + ",\"rss_before_mb\":" + (before / 1048576.0).ToString("F1", CultureInfo.InvariantCulture)
                + ",\"retained_mb\":" + (Environment.WorkingSet / 1048576.0).ToString("F1", CultureInfo.InvariantCulture)
                + "," + SelfMetrics.Fields(""));
        }

        public string Summary() =>
            _connectLatency.Fields("connect_latency") + "," + _roundTrip.Fields("round_trip")
            + ",\"client_drops\":" + Volatile.Read(ref _clientDrops)
            + ",\"enqueue_refused\":" + Volatile.Read(ref _enqueueFailures)
            + ",\"traffic_sent\":" + Volatile.Read(ref _trafficSent)
            + ",\"declined\":" + Declined + ",\"failed\":" + Failed
            + ",\"connect_errors\":" + JsonErrors();

        public void Dispose()
        {
            for (var i = 0; i < _clients.Length; i++)
            {
                try { _pipelines[i]?.Dispose(); } catch { }
                try { _clients[i]?.Dispose(); } catch { }
            }
        }
    }
}
