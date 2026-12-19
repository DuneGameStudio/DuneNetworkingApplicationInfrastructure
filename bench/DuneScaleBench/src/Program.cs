using System;
using System.Diagnostics;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;

namespace DuneScaleBench
{
    /// <summary>
    /// Measures this stack at connection counts: how long N connections take to come up, what one
    /// connection costs the process, what a round trip costs at the end of a hundred thousand of them,
    /// and what the process still holds after every one of them is closed.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>What a number here means.</b> The server half does the least an application can do (accept,
    /// register, echo a payload), so the footprint is the runtime's floor rather than a typical
    /// server's cost. The client half does everything a client does — its own transport, pipeline and
    /// send engine — because that is what a client is; running it in the same process as the servers
    /// (<c>--role both</c>) is convenient and small-N-correct, and running it in its own process is
    /// what the driver does at scale, because one process's garbage collector at 100 000 objects is
    /// itself a variable worth pinning down.
    /// </para>
    /// <para>
    /// <b>What it does not measure.</b> Kernel socket memory and file descriptors are read by the
    /// driver from outside the process: asking a process to enumerate its own 100 000 descriptors every
    /// second changes the thing being timed. Neither is measured anywhere in the library, and both are
    /// part of what a connection costs, so a report that left them out would be quoting a fraction of
    /// the bill.
    /// </para>
    /// <para>
    /// <b>Exit codes are data:</b> 0 completed, 2 stopped by the memory watchdog or a stall, 4
    /// completed with connection failures counted, 64 bad command line.
    /// </para>
    /// </remarks>
    internal static class Program
    {
        private static async Task<int> Main(string[] args)
        {
            Options options;
            try
            {
                options = Options.Parse(args);
            }
            catch (Exception ex)
            {
                Console.Error.WriteLine("bench: " + ex.Message);
                return 64;
            }

            using var jsonl = new JsonlWriter(options.Out);
            Console.Error.WriteLine("[bench] " + options.Dump());
            jsonl.Write("begin", "\"label\":\"" + options.Label + "\",\"options\":\"" + options.Dump() + "\""
                + ",\"processors\":" + Environment.ProcessorCount
                + ",\"framework\":\"" + RuntimeInformation.FrameworkDescription + "\""
                + ",\"x64\":" + (Environment.Is64BitProcess ? "true" : "false")
                + "," + SelfMetrics.Fields(""));

            // A cancellation token rather than an event: Task.Delay takes one, and Ctrl-C during a
            // 600-second hold has to interrupt the wait rather than be noticed a second later.
            using var stop = new CancellationTokenSource();
            Console.CancelKeyPress += (_, e) => { e.Cancel = true; stop.Cancel(); };

            ServerHarness? servers = options.Role == "client" ? null : new ServerHarness(options, jsonl);
            ClientHarness? clients = options.Role == "server" ? null : new ClientHarness(options, jsonl);

            var exit = 0;
            var clock = Stopwatch.StartNew();
            try
            {
                servers?.Start();

                if (clients != null)
                {
                    var (completed, reason) = await clients.RampAsync().ConfigureAwait(false);
                    if (!completed)
                    {
                        Console.Error.WriteLine("[bench] " + reason);
                        jsonl.Write("aborted", "\"reason\":\"" + reason.Replace("\"", "'") + "\"," + SelfMetrics.Fields(""));
                        exit = 2;
                    }

                    await HoldAsync(options.HoldSeconds, options.SampleMs, stop, jsonl, clients, servers).ConfigureAwait(false);

                    if (options.Traffic && !stop.IsCancellationRequested)
                        await clients.RunTrafficAsync().ConfigureAwait(false);

                    if (options.Teardown) await clients.TeardownAsync(servers).ConfigureAwait(false);
                    else clients.Dispose();
                }
                else
                {
                    await HoldAsync(options.RunSeconds, options.SampleMs, stop, jsonl, clients, servers).ConfigureAwait(false);
                }
            }
            catch (Exception ex)
            {
                Console.Error.WriteLine("[bench] FAILED " + ex);
                jsonl.Write("crashed", "\"error\":\"" + ex.GetType().Name + "\",\"message\":\"" + ex.Message.Replace("\"", "'") + "\"");
                exit = 3;
            }
            finally
            {
                servers?.StopAll();
                clients?.Dispose();
            }

            if (clients != null && clients.Failed + clients.Declined > 0 && exit == 0) exit = 4;

            jsonl.Write("end",
                "\"exit\":" + exit + ",\"seconds\":" + clock.Elapsed.TotalSeconds.ToString("F2", CultureInfo.InvariantCulture)
                + (clients == null ? "" : "," + clients.Summary())
                + (servers == null ? "" : "," + servers.Counters())
                + "," + SelfMetrics.Fields(""));

            Console.Error.WriteLine(
                $"[bench] done in {clock.Elapsed.TotalSeconds:F1}s exit={exit} "
                + $"confirmed={(clients?.Confirmed ?? 0)} server_live={(servers?.LivePeers ?? 0)} "
                + $"rss_mb={(Environment.WorkingSet / 1048576.0):F0}");
            return exit;
        }

        /// <summary>
        /// Sits steady, sampling, so the run reports a plateau rather than only a peak.
        /// </summary>
        /// <remarks>
        /// A measurement taken while the ramp is still settling says nothing about holding ten thousand
        /// connections open; the plateau samples are what show a leak (managed heap or RSS climbing
        /// with nothing happening) and what show the pool sizing being paid for or not.
        /// </remarks>
        private static async Task HoldAsync(int seconds, int sampleMs, CancellationTokenSource stop, JsonlWriter jsonl, ClientHarness? clients, ServerHarness? servers)
        {
            if (seconds <= 0) return;

            var clock = Stopwatch.StartNew();
            while (clock.Elapsed.TotalSeconds < seconds && !stop.IsCancellationRequested)
            {
                var remaining = seconds - clock.Elapsed.TotalSeconds;
                try
                {
                    await Task.Delay(TimeSpan.FromSeconds(Math.Min(sampleMs / 1000.0, remaining)), stop.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;   // Ctrl-C: stop sampling, start reporting
                }

                var extra = servers?.Counters() ?? "";
                if (clients != null) clients.WriteSample("sample", extra);
                else jsonl.Write("sample", extra + "," + SelfMetrics.Fields(""));
            }
        }
    }
}
