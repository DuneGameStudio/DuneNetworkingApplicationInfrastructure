#!/usr/bin/env python3
"""Drive DuneScaleBench at connection counts, sampling from OUTSIDE the measured processes.

Why the driver does the sampling: file-descriptor counts and the kernel's socket memory are
half of what a connection costs, and asking a process with 100 000 descriptors to enumerate
them every second changes the run it is measuring. The harness therefore reports only what
only it can know (managed heap, GC, its own counters, and the timings), and this script
reads /proc for the rest.

Every run writes one directory under --outdir with the raw JSONL of each process, the
driver's own samples, and a summary.json. The numbers in docs/reports/Scale-Measurement.md
come from those files, so any of them can be re-derived instead of taken on trust.
"""
import argparse
import json
import os
import re
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
BINARY = REPO / "bench" / "DuneScaleBench" / "bin" / "Debug" / "net8.0" / "DuneScaleBench"


def env():
    e = dict(os.environ)
    e["DOTNET_ROLL_FORWARD"] = "LatestMajor"
    e["DOTNET_gcServer"] = os.environ.get("DOTNET_gcServer", "0")
    return e


# ---------------------------------------------------------------- /proc readers
def read_status(pid):
    out = {}
    try:
        with open(f"/proc/{pid}/status") as fh:
            for line in fh:
                m = re.match(r"(VmRSS|VmHWM|VmSize|VmData):\s+(\d+) kB", line)
                if m:
                    out[m.group(1)] = int(m.group(2)) * 1024
                    continue
                # Threads has no " kB" unit — matching it with the memory pattern silently reported
                # zero threads, which is the sort of number that looks like a result.
                m = re.match(r"Threads:\s+(\d+)", line)
                if m:
                    out["Threads"] = int(m.group(1))
    except OSError:
        pass
    return out


def fd_count(pid):
    try:
        return len(os.listdir(f"/proc/{pid}/fd"))
    except OSError:
        return -1


def sockstat():
    """Kernel view of TCP: mem is in pages, established/orphan/tw are counts."""
    out = {}
    try:
        with open("/proc/net/sockstat") as fh:
            for line in fh:
                if not line.startswith("TCP:"):
                    continue
                parts = line.split()
                for i in range(1, len(parts), 2):
                    out[parts[i]] = int(parts[i + 1])
    except OSError:
        pass
    return out


def kernel_tcp_slab_bytes():
    """Bytes the kernel's TCP socket cache holds, from slabinfo.

    This is the part of a connection's cost that no process's RSS can show: every socket is a
    kernel object, and at 100 000 connections the number is worth more than the difference between
    two pool settings. /proc/slabinfo is root-readable on many systems, so it returns -1 when it
    cannot be read and the report says "not measured" instead of guessing.
    """
    try:
        with open("/proc/slabinfo") as fh:
            for line in fh:
                fields = line.split()
                if fields and fields[0] in ("tcp_cache", "TCP"):
                    active, objsize = int(fields[1]), int(fields[2])
                    return active * objsize
    except (OSError, ValueError, IndexError):
        pass
    return -1


def mem_info_value(name):
    try:
        with open("/proc/meminfo") as fh:
            for line in fh:
                if line.startswith(name + ":"):
                    return int(line.split()[1]) * 1024
    except (OSError, ValueError, IndexError):
        pass
    return -1


def mem_available():
    try:
        with open("/proc/meminfo") as fh:
            for line in fh:
                if line.startswith("MemAvailable:"):
                    return int(line.split()[1]) * 1024
    except OSError:
        pass
    return -1


def page_bytes():
    return os.sysconf("SC_PAGE_SIZE")


# ---------------------------------------------------------------- processes
def spawn(args, out_path, label):
    out_path.parent.mkdir(parents=True, exist_ok=True)
    log = open(out_path.with_suffix(".log"), "w")
    proc = subprocess.Popen(args, stdout=log, stderr=log, env=env())
    return proc, log


def wait_listening(host, ports, timeout=60.0):
    import socket

    deadline = time.time() + timeout
    for port in ports:
        while time.time() < deadline:
            try:
                with socket.create_connection((host, port), timeout=1.0):
                    break
            except OSError:
                time.sleep(0.1)
        else:
            raise RuntimeError(f"listener on {host}:{port} never answered")


def jsonl(path, malformed=None):
    records = []
    if not path.exists():
        return records
    with open(path) as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            try:
                records.append(json.loads(line))
            except json.JSONDecodeError as exc:
                # A run killed by the OOM killer ends mid-line, so a truncated TAIL is expected and
                # must not be turned into a zero. A malformed line is a different thing: the harness
                # wrote a record the driver cannot read, and every number derived from it would be
                # quietly missing from the summary. Count it, then say so out loud.
                if malformed is not None:
                    malformed.append(f"{path.name}: {exc.msg} at offset {exc.pos}: {line[:120]}")
    return records


def tcp_counters():
    """Established connections from the SNMP counters.

    /proc/net/sockstat has no 'established' field on this kernel — it reports inuse, orphan, tw,
    alloc and mem — and asking it for a field that is not there yields zero, which is the sort of
    number a scale report must never contain: it looks like a measurement.
    """
    out = {}
    try:
        with open("/proc/net/snmp") as fh:
            names = None
            for line in fh:
                if not line.startswith("Tcp:"):
                    continue
                parts = line.strip().split()
                if names is None:
                    names = [part.strip(":") for part in parts[1:]]
                elif len(parts) - 1 == len(names):
                    for key, value in zip(names, parts[1:]):
                        if value.isdigit():
                            out[key] = int(value)
    except OSError:
        pass
    return out


# ---------------------------------------------------------------- the sampler
class Sampler(threading.Thread):
    """The outside view, and the brake.

    The brake matters as much as the numbers: these runs share a working machine with whatever else
    is running, and a ramp that outruns available memory does not fail politely inside the harness —
    the kernel OOM-kills the harness along with the user's editor. So the loop that samples is also
    the loop that decides, from the machine's own MemAvailable, when to stop the ramp, and it reports
    the connection count it stopped at instead of leaving a run that died for no stated reason.
    """

    def __init__(self, pids, path, period=0.5, memory_floor_bytes=0, on_low_memory=None):
        super().__init__(daemon=True)
        self.pids = pids
        self.path = path
        self.period = period
        self.memory_floor_bytes = memory_floor_bytes
        self.on_low_memory = on_low_memory
        self.low_memory_at_sockets = None
        self.stop = threading.Event()

    def run(self):
        pages = page_bytes()
        start = time.time()
        with open(self.path, "w") as fh:
            while not self.stop.is_set():
                rss = hwm = fds = threads = 0
                for pid in self.pids:
                    st = read_status(pid)
                    rss += st.get("VmRSS", 0)
                    hwm = max(hwm, st.get("VmHWM", 0))
                    fds += max(fd_count(pid), 0)
                    threads += st.get("Threads", 0)
                sk = sockstat()
                snmp = tcp_counters()
                available = mem_available()
                sunreclaim = mem_info_value("SUnreclaim")
                slab_tcp = kernel_tcp_slab_bytes()
                fh.write(json.dumps({
                    "t_ms": round((time.time() - start) * 1000, 1),
                    "rss_bytes": rss,
                    "max_process_rss_bytes": hwm,
                    "fds": fds,
                    "tcp_retrans_segs": snmp.get("RetransSegs", 0),
                    "threads": threads,
                    "tcp_mem_bytes": sk.get("mem", 0) * pages,
                    "tcp_established": snmp.get("CurrEstab", 0),
                    "tcp_inuse": sk.get("inuse", 0),
                    "tcp_orphan": sk.get("orphan", 0),
                    "tcp_tw": sk.get("tw", 0),
                    "tcp_retrans_segs": snmp.get("RetransSegs", 0),
                    "mem_available_bytes": available,
                    "kernel_sunreclaim_bytes": sunreclaim,
                    "kernel_tcp_slab_bytes": slab_tcp,
                }) + "\n")
                fh.flush()

                if (self.memory_floor_bytes and self.low_memory_at_sockets is None
                        and 0 <= available < self.memory_floor_bytes):
                    self.low_memory_at_sockets = snmp.get("CurrEstab", 0)
                    fh.write(json.dumps({
                        "t_ms": round((time.time() - start) * 1000, 1),
                        "kind": "low_memory",
                        "mem_available_bytes": available,
                    "kernel_sunreclaim_bytes": sunreclaim,
                    "kernel_tcp_slab_bytes": slab_tcp,
                        "tcp_established": self.low_memory_at_sockets,
                    }) + "\n")
                    fh.flush()
                    if self.on_low_memory:
                        self.on_low_memory(available, self.low_memory_at_sockets)

                self.stop.wait(self.period)


# ---------------------------------------------------------------- one run
def run_one(args, connections, outdir):
    outdir.mkdir(parents=True, exist_ok=True)
    ports = [args.port_base + i for i in range(args.servers)]
    client_procs = max(1, args.client_procs)
    per_client = -(-connections // client_procs)  # ceil
    planned = per_client * client_procs

    common = ["--servers", str(args.servers),
              # the backlog is the server's setting, but it is decided per run, so it travels in the
              # shared argument list and lands in both roles' begin records
 "--port-base", str(args.port_base),
              "--host", args.host, "--segment-size", str(args.segment_size),
              "--segment-count", str(args.segment_count),
              "--listen-backlog", str(args.listen_backlog)]

    server_args = [str(BINARY), "--role", "server", "--run-seconds", str(args.run_seconds),
                   "--sample-ms", str(args.sample_ms), "--out", str(outdir / "server.jsonl"),
                   "--label", "server"] + common
    server, server_log = spawn(server_args, outdir / "server.jsonl", "server")

    try:
        wait_listening(args.host, ports)

        # The kernel's view before a single connection exists, so "per connection" below is a
        # difference against an idle machine rather than against the middle of the ramp.
        time.sleep(0.6)
        idle_snapshot = {"tcp_mem_bytes": sockstat().get("mem", 0) * page_bytes(),
                         "kernel_tcp_slab_bytes": kernel_tcp_slab_bytes(),
                         "tcp_established": tcp_counters().get("CurrEstab", 0),
                         "mem_available_bytes": mem_available()}

        clients = []
        for i in range(client_procs):
            extra = []
            if args.traffic:
                extra += ["--traffic", "--traffic-rounds", str(args.traffic_rounds),
                          "--traffic-batch", str(args.traffic_batch)]
            if args.teardown:
                extra += ["--teardown"]
            client_args = [str(BINARY), "--role", "client", "--connections", str(per_client),
                           "--batch", str(args.batch), "--batch-pause-ms", str(args.batch_pause_ms),
                           "--hold-seconds", str(args.hold_seconds), "--sample-ms", str(args.sample_ms),
                           "--max-rss-mb", str(args.max_rss_mb),
                           "--out", str(outdir / f"client{i}.jsonl"), "--label", f"client{i}"] + common + extra
            clients.append(spawn(client_args, outdir / f"client{i}.jsonl", f"client{i}"))

        pids = [server.pid] + [c[0].pid for c in clients]

        def brake(available_bytes, established):
            # SIGINT, so each client ends its own run and writes its own numbers: the count it
            # reached is a result, and a killed process reports nothing at all.
            print(f"  ! MemAvailable fell to {available_bytes / 1048576:.0f} MiB at ~{established} "
                  f"established sockets — stopping the ramp", file=sys.stderr)
            for proc, _log in clients:
                if proc.poll() is None:
                    proc.send_signal(subprocess.signal.SIGINT)

        sampler = Sampler(pids, outdir / "driver.jsonl",
                          memory_floor_bytes=args.memory_floor_mb * 1048576,
                          on_low_memory=brake if args.memory_floor_mb else None)
        sampler.start()

        # A client that finishes has measured everything it can; the server keeps its own
        # plateau and is stopped once they all have.
        exits = {}
        for i, (proc, log) in enumerate(clients):
            exits[f"client{i}"] = proc.wait()
        for name, code in exits.items():
            if code not in (0, 2, 4):
                print(f"  ! {name} exited {code}; see {outdir}", file=sys.stderr)

        deadline = time.time() + args.hold_seconds + 5
        while time.time() < deadline:
            if server.poll() is not None:
                break
            time.sleep(0.5)
        # SIGINT, not SIGTERM: the harness answers it by ending the hold loop and writing its own
        # closing record, so the server's counters arrive in the server's own file rather than being
        # reconstructed from the driver's outside view.
        server.send_signal(subprocess.signal.SIGINT)
        try:
            server.wait(timeout=30)
        except subprocess.TimeoutExpired:
            server.kill()
        exits["server"] = server.returncode

        time.sleep(0.3)
        sampler.stop.set()
        sampler.join(timeout=5)

        summary = summarise(outdir, planned, exits, idle_snapshot)
        summary["stopped_for_low_memory_at_sockets"] = sampler.low_memory_at_sockets
        (outdir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
        if summary.get("stopped_for_low_memory_at_sockets"):
            print(f"  note: the machine ran low on memory; the ramp stopped, this is the largest "
                  f"that fit, not a failure of the library", file=sys.stderr)
        if summary["unreadable_records"]:
            print(f"  ! {summary['unreadable_records']} unreadable record(s): "
                  + "; ".join(summary["unreadable_examples"][:3]), file=sys.stderr)
        return summary
    finally:
        server_log.close()
        for _, log in clients:
            log.close()


def summarise(outdir, planned, exits, idle_snapshot):
    """Fold the harness records and the driver's samples into the numbers the report quotes."""
    malformed = []
    server = jsonl(outdir / "server.jsonl", malformed)
    clients = [jsonl(outdir / f"client{i}.jsonl", malformed)
               for i in range(200) if (outdir / f"client{i}.jsonl").exists()]
    driver = jsonl(outdir / "driver.jsonl", malformed)

    def last(records, kind):
        for record in reversed(records):
            if record.get("kind") == kind:
                return record
        return {}

    def first(records, kind):
        for record in records:
            if record.get("kind") == kind:
                return record
        return {}

    confirmed = sum(last(c, "ramp_done").get("connections", 0) for c in clients)
    ramp_seconds = [last(c, "ramp_done").get("seconds") for c in clients]
    ramp_seconds = [s for s in ramp_seconds if s]

    # Baseline is each process's own "begin" record: the runtime is up, no connection exists.
    # Everything after it is attributable to connections rather than to starting .NET.
    base_rss = sum(first(c, "begin").get("rss_mb", 0) * 1048576 for c in clients)
    if server:
        base_rss += first(server, "begin").get("rss_mb", 0) * 1048576

    plateau_rss = 0
    for records in clients + [server]:
        samples = [r for r in records if r.get("kind") == "sample"]
        if samples:
            plateau_rss += statistics.median(s.get("rss_mb", 0) for s in samples) * 1048576

    plateau_heap = 0
    for records in clients + [server]:
        samples = [r for r in records if r.get("kind") == "sample"]
        if samples:
            plateau_heap += statistics.median(s.get("managed_heap_bytes", 0) for s in samples)

    base_heap = sum(first(c, "begin").get("managed_heap_bytes", 0) for c in clients)
    if server:
        base_heap += first(server, "begin").get("managed_heap_bytes", 0)

    def driver_peak(key):
        vals = [d.get(key, 0) for d in driver if d.get("kind") != "truncated"]
        return max(vals) if vals else 0

    def driver_baseline(key):
        return idle_snapshot.get(key, driver_start(key))

    def driver_plateau(key):
        vals = [d.get(key, 0) for d in driver if d.get("kind") != "truncated"]
        if not vals:
            return 0
        tail = vals[len(vals) // 2:]
        return statistics.median(tail)

    def driver_start(key):
        vals = [d.get(key, 0) for d in driver if d.get("kind") != "truncated"]
        return vals[0] if vals else 0

    latencies = [c for cl in clients for c in [last(cl, "ramp_done").get("connect_latency")] if c]
    merged = merge_latency(latencies)

    rtts = [r for cl in clients for r in [last(cl, "traffic_round").get("round_trip")] if r]
    merged_rtt = merge_latency(rtts)

    n = max(1, confirmed)
    out = {
        "planned_connections": planned,
        "options": first(server, "begin").get("options", first(clients[0], "begin").get("options", "") if clients else ""),
        "established_connections": confirmed,
        "ramp_seconds_max": max(ramp_seconds) if ramp_seconds else None,
        "connections_per_second": round(confirmed / max(ramp_seconds), 1) if ramp_seconds else None,
        "connect_latency": merged,
        "round_trip": merged_rtt,
        "processes": len(clients) + 1,
        "rss_baseline_bytes": round(base_rss),
        "rss_plateau_bytes": round(plateau_rss),
        "rss_per_connection_bytes": round((plateau_rss - base_rss) / n),
        "managed_heap_baseline_bytes": round(base_heap),
        "managed_heap_plateau_bytes": round(plateau_heap),
        "managed_heap_per_connection_bytes": round((plateau_heap - base_heap) / n),
        "driver_rss_peak_bytes": driver_peak("rss_bytes"),
        "driver_fds_peak": driver_peak("fds"),
        "driver_tcp_mem_plateau_bytes": round(driver_plateau("tcp_mem_bytes")),
        "kernel_tcp_mem_per_connection_bytes": round((driver_plateau("tcp_mem_bytes") - driver_baseline("tcp_mem_bytes")) / n),
        "kernel_tcp_mem_idle_bytes": idle_snapshot.get("tcp_mem_bytes", 0),
        "tcp_established_idle": idle_snapshot.get("tcp_established", 0),
        # The evidence for what a short backlog actually costs. A listener whose accept queue is full
        # does not refuse a connection — it drops the SYN, and the client retransmits about a second
        # later. So the retransmit count over the ramp is the number that says whether the tail latency
        # in this run was the queue or something else entirely.
        "tcp_retrans_segs_over_run": driver_peak("tcp_retrans_segs") - driver_start("tcp_retrans_segs"),
        # The kernel's own bill for the sockets, and the reason sockstat's 'mem' is not quoted as a
        # per-connection number: it stays near zero for idle connections, because the send and
        # receive buffers are allocated on demand. What idle sockets really cost is their slab
        # objects, which is what these two fields measure (-1 when slabinfo is unreadable).
        "kernel_tcp_slab_idle_bytes": idle_snapshot.get("kernel_tcp_slab_bytes", -1),
        "kernel_tcp_slab_plateau_bytes": driver_peak("kernel_tcp_slab_bytes"),
        "kernel_tcp_slab_per_connection_bytes": (
            round((driver_peak("kernel_tcp_slab_bytes") - idle_snapshot.get("kernel_tcp_slab_bytes", -1)) / n)
            if driver_peak("kernel_tcp_slab_bytes") >= 0 and idle_snapshot.get("kernel_tcp_slab_bytes", -1) >= 0 else -1),
        "kernel_sunreclaim_growth_bytes": (
            driver_peak("kernel_sunreclaim_bytes") - driver_start("kernel_sunreclaim_bytes")
            if driver_peak("kernel_sunreclaim_bytes") >= 0 else -1),
        "tcp_established_plateau": driver_plateau("tcp_established"),
        "tcp_orphan_peak": driver_peak("tcp_orphan"),
        "mem_available_min_bytes": min([d.get("mem_available_bytes", 1 << 62) for d in driver] or [0]),
        # The server is asked to stop with SIGINT and writes its own "end" record on the way out.
        # If it was killed instead, the last plateau sample carries the same counters, and if neither
        # is there then 0 would be a lie — so the source is recorded next to the number.
        "server_counters_from": "end" if last(server, "end") else ("sample" if last(server, "sample") else "missing"),
        "listen_backlog": (last(server, "end") or last(server, "sample") or first(server, "begin")).get("listen_backlog", 0),
        "server_accepted": (last(server, "end") or last(server, "sample")).get("server_accepted", 0),
        "server_live_peers_at_end": last(server, "sample").get("server_live_peers", 0),
        "server_drops": (last(server, "end") or last(server, "sample")).get("server_drops", 0),
        "server_pipeline_errors": (last(server, "end") or last(server, "sample")).get("server_pipeline_errors", 0),
        "server_accept_failures": (last(server, "end") or last(server, "sample")).get("server_accept_failures", 0),
        "client_drops": sum(last(c, "end").get("client_drops", 0) for c in clients),
        "unreadable_records": len(malformed),
        "unreadable_examples": malformed[:10],
        "traffic_sent": sum(last(c, "end").get("traffic_sent", 0) for c in clients),
        "traffic_enqueue_refused": sum(last(c, "end").get("enqueue_refused", 0) for c in clients),
        "teardown_retained_mb": [last(c, "teardown").get("retained_mb") for c in clients],
        "exits": exits,
    }
    return out


def merge_latency(records):
    """Percentiles cannot be averaged; merge them by the only honest means available here —
    report the worst of each percentile across processes and say so."""
    if not records:
        return None
    return {
        "n": sum(r.get("n", 0) for r in records),
        "p50_ms": max(r.get("p50_ms", 0) for r in records),
        "p90_ms": max(r.get("p90_ms", 0) for r in records),
        "p99_ms": max(r.get("p99_ms", 0) for r in records),
        "max_ms": max(r.get("max_ms", 0) for r in records),
        "note": "worst process per percentile, not a pooled distribution",
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sweep", default="", help="comma separated connection counts, e.g. 1000,5000,20000")
    ap.add_argument("--connections", type=int, default=1000)
    ap.add_argument("--servers", type=int, default=4)
    ap.add_argument("--port-base", type=int, default=24000)
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--client-procs", type=int, default=1)
    ap.add_argument("--batch", type=int, default=500)
    ap.add_argument("--batch-pause-ms", type=int, default=0)
    ap.add_argument("--hold-seconds", type=int, default=10)
    ap.add_argument("--run-seconds", type=int, default=600)
    ap.add_argument("--sample-ms", type=int, default=1000)
    ap.add_argument("--max-rss-mb", type=int, default=0)
    ap.add_argument("--memory-floor-mb", type=int, default=1536,
                    help="stop the ramp when the machine's MemAvailable drops below this")
    ap.add_argument("--segment-size", type=int, default=256)
    ap.add_argument("--segment-count", type=int, default=32)
    ap.add_argument("--listen-backlog", type=int, default=0, help="0 = the library's default")
    ap.add_argument("--traffic", action="store_true")
    ap.add_argument("--traffic-rounds", type=int, default=1)
    ap.add_argument("--traffic-batch", type=int, default=2000)
    ap.add_argument("--teardown", action="store_true")
    ap.add_argument("--outdir", default=str(REPO / "bench" / "out"))
    args = ap.parse_args()

    if not BINARY.exists():
        sys.exit(f"build the harness first: {BINARY} is missing")

    counts = [int(x) for x in args.sweep.split(",") if x.strip()] or [args.connections]
    stamp = time.strftime("%Y%m%d-%H%M%S")
    rows = []
    for connections in counts:
        outdir = Path(args.outdir) / f"{stamp}-{connections}c-{args.servers}s-procs{args.client_procs}"
        print(f"== {connections} connections over {args.servers} listeners, {args.client_procs} client process(es)", flush=True)
        summary = run_one(args, connections, outdir)
        rows.append((connections, summary))
        print(json.dumps(summary, indent=2), flush=True)

    print("\n== sweep")
    for connections, s in rows:
        per_conn = s["rss_per_connection_bytes"]
        print(f"{connections:>8}c  established={s['established_connections']:>8}  "
              f"ramp={s['ramp_seconds_max']}s  per_conn_rss={per_conn / 1024 if per_conn else 0:.1f} KiB  "
              f"per_conn_heap={s['managed_heap_per_connection_bytes'] / 1024:.1f} KiB  "
              f"kernel_tcp/conn={s['kernel_tcp_mem_per_connection_bytes'] / 1024:.1f} KiB  "
              f"peak_rss={s['driver_rss_peak_bytes'] / 1048576:.0f} MiB  "
              f"lat p50/p99={s['connect_latency']['p50_ms'] if s['connect_latency'] else '-'}/"
              f"{s['connect_latency']['p99_ms'] if s['connect_latency'] else '-'} ms  {outdir.name}")


if __name__ == "__main__":
    main()
