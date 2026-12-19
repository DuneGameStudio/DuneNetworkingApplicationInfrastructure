using System;
using System.Collections.Generic;
using System.Globalization;

namespace DuneScaleBench
{
    /// <summary>
    /// Everything the harness can be told to do. One flat bag of knobs on purpose: this is a
    /// instrument, and the alternative — a hierarchy of option objects — is one more thing to read
    /// before running a measurement.
    /// </summary>
    /// <remarks>
    /// Every default is chosen so that the barest command line (<c>--connections 5000</c>) produces a
    /// measurement rather than an error, because a harness that needs a spell to run does not get run.
    /// </remarks>
    internal sealed class Options
    {
        public string Role = "both";            // both | server | client
        public int Connections = 5_000;
        public int Servers = 4;                 // listener ports; see the ephemeral-port note in Program
        public int PortBase = 24_000;
        public string Host = "127.0.0.1";
        public int Batch = 500;
        public int BatchPauseMs = 0;
        public int HoldSeconds = 10;
        public int RunSeconds = 600;            // server role: how long to stay up
        public int SampleMs = 1000;
        public int ConnectTimeoutSeconds = 60;
        public bool Traffic;
        public int TrafficRounds = 1;
        public int TrafficBatch = 2_000;
        public int TrafficTimeoutMs = 10_000;
        public bool ClientPipelines = true;
        public bool Teardown;
        public int MaxRssMb;                    // 0 = no watchdog
        public string Out = "";
        public string Label = "run";

        /// <summary>0 means "whatever the library's default is", so a run reports a choice rather than inventing one.</summary>
        public int ListenBacklog;

        public int SegmentSize = 256;
        public int SegmentCount = 32;

        public static Options Parse(string[] args)
        {
            var o = new Options();
            var known = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
            {
                "role","connections","servers","port-base","host","batch","batch-pause-ms","hold-seconds",
                "run-seconds","sample-ms","connect-timeout-seconds","traffic","traffic-rounds",
                "traffic-batch","traffic-timeout-ms","client-pipelines","teardown","max-rss-mb","out",
                "label","segment-size","segment-count","listen-backlog","help"
            };

            for (var i = 0; i < args.Length; i++)
            {
                var key = args[i].TrimStart('-').ToLowerInvariant();
                if (key == "help") { PrintUsage(); Environment.Exit(0); }
                if (!known.Contains(key))
                    throw new ArgumentException($"unknown option --{key} (try --help)");

                // Flags that read as flags, so `--teardown --traffic` works without a value each.
                if (key == "traffic" || key == "teardown")
                {
                    if (i + 1 < args.Length && bool.TryParse(args[i + 1], out var flag)) { o.Set(key, flag.ToString()); i++; }
                    else o.Set(key, "true");
                    continue;
                }

                if (i + 1 >= args.Length) throw new ArgumentException($"--{key} needs a value");
                o.Set(key, args[++i]);
            }

            if (o.Servers < 1) throw new ArgumentException("--servers must be at least 1");
            if (o.Batch < 1) throw new ArgumentException("--batch must be at least 1");
            return o;
        }

        private void Set(string key, string value)
        {
            switch (key)
            {
                case "role": Role = value.ToLowerInvariant(); break;
                case "host": Host = value; break;
                case "out": Out = value; break;
                case "label": Label = value; break;
                case "traffic": Traffic = bool.Parse(value); break;
                case "teardown": Teardown = bool.Parse(value); break;
                case "client-pipelines": ClientPipelines = bool.Parse(value); break;
                default:
                    var n = int.Parse(value, CultureInfo.InvariantCulture);
                    switch (key)
                    {
                        case "connections": Connections = n; break;
                        case "servers": Servers = n; break;
                        case "port-base": PortBase = n; break;
                        case "batch": Batch = n; break;
                        case "batch-pause-ms": BatchPauseMs = n; break;
                        case "hold-seconds": HoldSeconds = n; break;
                        case "run-seconds": RunSeconds = n; break;
                        case "sample-ms": SampleMs = n; break;
                        case "connect-timeout-seconds": ConnectTimeoutSeconds = n; break;
                        case "traffic-rounds": TrafficRounds = n; break;
                        case "traffic-batch": TrafficBatch = n; break;
                        case "traffic-timeout-ms": TrafficTimeoutMs = n; break;
                        case "max-rss-mb": MaxRssMb = n; break;
                        case "segment-size": SegmentSize = n; break;
                        case "segment-count": SegmentCount = n; break;
                        case "listen-backlog": ListenBacklog = n; break;
                        default: throw new ArgumentException("unhandled knob " + key);
                    }
                    break;
            }
        }

        public static void PrintUsage()
        {
            Console.Error.WriteLine(
                "DuneScaleBench --connections N [--role both|server|client] [--servers K] [--port-base P]\n" +
                "  [--batch B] [--batch-pause-ms X] [--hold-seconds S] [--sample-ms MS] [--traffic]\n" +
                "  [--traffic-rounds R] [--traffic-batch B] [--teardown] [--max-rss-mb M]\n" +
                "  [--segment-size N --segment-count N] [--client-pipelines true|false] [--out FILE] [--label NAME]\n" +
                "\n" +
                "Roles: server accepts and holds connections; client dials them; both is one process\n" +
                "doing both (fine up to a few tens of thousands, where one process's GC stops being a\n" +
                "neutral observer). The driver script uses server + client processes.\n");
        }

        public string Dump() =>
            $"role={Role} connections={Connections} servers={Servers} portBase={PortBase} host={Host} "
            + $"batch={Batch} batchPauseMs={BatchPauseMs} holdSeconds={HoldSeconds} runSeconds={RunSeconds} "
            + $"traffic={Traffic} rounds={TrafficRounds} trafficBatch={TrafficBatch} pipelines={ClientPipelines} "
            + $"teardown={Teardown} maxRssMb={MaxRssMb} segments={SegmentSize}x{SegmentCount}"
            + $" listenBacklog={(ListenBacklog == 0 ? "library-default" : ListenBacklog.ToString(CultureInfo.InvariantCulture))}"
            + $" label={Label}";
    }
}
