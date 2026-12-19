using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Text;
using System.Threading;

namespace DuneScaleBench
{
    /// <summary>
    /// One JSON object per line, appended as it happens.
    /// </summary>
    /// <remarks>
    /// Written by hand rather than through a serializer: a measurement log has to survive the process
    /// being killed mid-run (which is how a run that exceeded memory ends), and a line-oriented log
    /// written with a flush after each record does exactly that. A truncated JSON document loses
    /// everything; a truncated line loses one sample.
    /// </remarks>
    internal sealed class JsonlWriter : IDisposable
    {
        private readonly StreamWriter? _file;
        private readonly object _gate = new object();
        private readonly Stopwatch _clock = Stopwatch.StartNew();

        public JsonlWriter(string? path)
        {
            if (string.IsNullOrEmpty(path)) return;
            var dir = Path.GetDirectoryName(Path.GetFullPath(path!));
            if (!string.IsNullOrEmpty(dir)) Directory.CreateDirectory(dir!);
            _file = new StreamWriter(path!, append: true, encoding: new UTF8Encoding(encoderShouldEmitUTF8Identifier: false))
            { AutoFlush = true };
        }

        public double ElapsedMs => _clock.Elapsed.TotalMilliseconds;

        public void Write(string kind, string fields)
        {
            var line = $"{{\"t_ms\":{ElapsedMs.ToString("F1", CultureInfo.InvariantCulture)},\"kind\":\"{kind}\",{fields}}}";
            lock (_gate) _file?.WriteLine(line);
        }

        public void Dispose() => _file?.Dispose();
    }

    /// <summary>
    /// The numbers a process can report about itself, cheaply enough to ask every second.
    /// </summary>
    /// <remarks>
    /// Deliberately NOT the file-descriptor count or the kernel's socket memory: reading 100 000
    /// directory entries from inside the process being measured perturbs the thing being measured, so
    /// those are read from the driver instead, from outside. What is here is what only the process
    /// knows (managed heap, GC counts, its own counters) plus the one number it shares with the
    /// operating system (working set).
    /// </remarks>
    internal static class SelfMetrics
    {
        private static Process? _process;

        public static string Fields(string counters)
        {
            var wsMb = Environment.WorkingSet / (1024.0 * 1024.0);
            var heap = GC.GetTotalMemory(forceFullCollection: false);
            var allocated = GC.GetTotalAllocatedBytes(precise: false);
            // One Process object for the life of the run, refreshed: GetCurrentProcess() every
            // second would allocate the very thing the sample is trying to count.
            var process = _process ??= Process.GetCurrentProcess();
            process.Refresh();
            var threads = process.Threads.Count;

            // GetGCMemoryInfo rather than a guess per managed heap: it reports what the runtime has
            // committed to the operating system, which is the number competing with the other
            // 99 999 connections for a page, and it breaks the heap down by generation along with
            // the fragmentation a collection could not reclaim.
            // Five entries: gen0 through gen3 and the LOH. Before/after is what a collection left
            // behind, which is the pair that answers "is this memory reclaimable or is it held".
            //
            // Read the name out loud every time these numbers are quoted: GCMemoryInfo describes the
            // LAST collection, not this instant, so between collections it repeats the previous one
            // and before the first collection it is all zeroes. RSS and the managed-heap total above
            // are the live numbers; these are the "what did the GC see" numbers.
            var info = GC.GetGCMemoryInfo();
            var gen = info.GenerationInfo;
            var genSizes = new StringBuilder();
            for (var i = 0; i < gen.Length; i++)
            {
                genSizes.Append(",\"gen").Append(i).Append("_bytes\":").Append(gen[i].SizeAfterBytes)
                    .Append(",\"gen").Append(i).Append("_fragmented_bytes\":").Append(gen[i].FragmentationAfterBytes);
            }

            return "\"rss_mb\":" + wsMb.ToString("F1", CultureInfo.InvariantCulture)
                + ",\"managed_heap_bytes\":" + heap
                + ",\"allocated_bytes\":" + allocated
                + ",\"last_gc_committed_bytes\":" + info.TotalCommittedBytes
                + ",\"last_gc_heap_bytes\":" + info.HeapSizeBytes
                + ",\"last_gc_fragmented_bytes\":" + info.FragmentedBytes
                + ",\"last_gc_memory_load_bytes\":" + info.MemoryLoadBytes
                + ",\"last_gc_pinned_objects\":" + info.PinnedObjectsCount
                + ",\"last_gc_finalization_pending\":" + info.FinalizationPendingCount
                + genSizes
                + ",\"gen0_collections\":" + GC.CollectionCount(0)
                + ",\"gen1_collections\":" + GC.CollectionCount(1)
                + ",\"gen2_collections\":" + GC.CollectionCount(2)
                + ",\"server_gc\":" + (System.Runtime.GCSettings.IsServerGC ? "true" : "false")
                + ",\"threads\":" + threads
                + (string.IsNullOrEmpty(counters) ? "" : "," + counters);
        }

    }

    /// <summary>
    /// Percentiles over a buffer of millisecond durations, filled by whoever measured them.
    /// </summary>
    internal sealed class LatencyHistogram
    {
        private readonly long[] _ticks;
        private int _count;

        public LatencyHistogram(int capacity)
        {
            _ticks = new long[Math.Max(1, capacity)];
        }

        public void Add(long startTimestamp, long nowTimestamp)
        {
            var index = Interlocked.Increment(ref _count) - 1;
            if (index < _ticks.Length) _ticks[index] = nowTimestamp - startTimestamp;
        }

        public int Count => Volatile.Read(ref _count);

        public int Overflowed => Math.Max(0, _count - _ticks.Length);

        /// <summary>Reports p50 / p90 / p99 / max in milliseconds, over what was recorded.</summary>
        public string Fields(string name)
        {
            var n = Math.Min(_count, _ticks.Length);
            if (n == 0) return $"\"{name}\":null";

            var sample = new long[n];
            Array.Copy(_ticks, sample, n);
            Array.Sort(sample);
            var second = Stopwatch.Frequency;

            return $"\"{name}\":{{\"n\":{n},\"overflowed\":{Overflowed}"
                + $",\"p50_ms\":{At(sample, 0.50, second)}"
                + $",\"p90_ms\":{At(sample, 0.90, second)}"
                + $",\"p99_ms\":{At(sample, 0.99, second)}"
                + $",\"max_ms\":{At(sample, 1.00, second)}"
                + "}";
        }

        private static string At(long[] sorted, double quantile, long frequency)
        {
            var index = Math.Min(sorted.Length - 1, (int)Math.Ceiling(quantile * sorted.Length) - 1);
            if (index < 0) index = 0;
            return (sorted[index] * 1000.0 / frequency).ToString("F2", CultureInfo.InvariantCulture);
        }
    }
}
