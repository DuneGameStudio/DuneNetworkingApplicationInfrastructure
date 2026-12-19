# Scale Measurement — what a connection costs, and what 100 000 of them do

**What this document is.** The first measurement of this stack at connection counts, with the
method written down so that any number in it can be re-derived instead of trusted. Before this, the
capacity numbers in the roadmap and the spec (the 256-byte × 32 segment pools, the 1 024-stage
queues, "100 000+ loopback connections") were chosen without a measurement to choose them against.

**The headline:** 100 000 simultaneous connections came up in **6.29 seconds (15 898 connections per
second)** with a **p50 of 0.51 ms / p99 of 31.5 ms**, at **19.8 KiB of process memory per
connection** across all sides, with **zero** drops, **zero** pipeline errors, **zero** accept
failures and **zero** TCP retransmissions. That is not the interesting part. The interesting parts
are the two defects it found and the shape of the cost curve, below.

---

## How to reproduce it

- **Harness:** `bench/DuneScaleBench` (in the solution, so it cannot rot the way an
  out-of-solution demo did). Roles: `server`, `client`, `both`.
- **Driver:** `bench/run_scale.py` — starts the processes, samples `/proc` from **outside** them,
  and writes one directory per run under `bench/out/` containing each process's JSONL, the driver's
  own samples, and `summary.json`. Every number below is in one of those files.
- **The 100 000-connection run:**

  ```bash
  DOTNET_ROLL_FORWARD=LatestMajor python3 bench/run_scale.py \
      --connections 100000 --servers 8 --client-procs 2 \
      --segment-size 256 --segment-count 4 --listen-backlog 2048 \
      --batch 1000 --hold-seconds 20 --run-seconds 600 --teardown
  ```

- Why the driver samples from outside: file-descriptor counts and kernel socket memory are half of
  what a connection costs, and a process that enumerates its own 200 000 descriptors every second
  changes the run it is measuring.
- Why the ramp is batched and confirmed batch by batch: a ramp with no back pressure measures the
  listen backlog and the accept queue, not the library, and ends in refused sockets that look like
  library failures.
- `--memory-floor-mb` (default 1536) is a brake, not a cosmetic: the same loop that samples decides
  from the machine's own `MemAvailable` when to stop, and stops the run with a stated connection
  count instead of letting the kernel OOM-kill it.

## The machine, because it bounds everything below

- 8 cores, 15 351 MiB RAM, of which ~4 400 MiB was available for these runs (the rest was the
  owner's session, which is why the brake exists).
- `ulimit -n` 524 288 — file descriptors were never the limit.
- `net.ipv4.ip_local_port_range = 32768 60999` — about **28 000 local ports per
  (source, destination, destination-port) tuple**. One listener therefore caps a loopback experiment
  at ~28 000 connections, and the cap measured would have been the machine's. Every large run here
  uses multiple listeners (8 for the 100 000-connection runs), which is also how a server of this
  size is deployed.
- `net.core.somaxconn = 4096` — the ceiling on what any `Listen()` backlog can become.
- Loopback only, one host, no encryption, plaintext, and a server whose `HandlePacket` does nothing
  but echo a payload. That is the runtime's floor, not a typical application's cost.

## 100 000 connections

Conditions: 8 listeners, 1 server process + 2 client processes, 256-byte × 4 segments, backlog 2048.

- **Established: 100 000 of 100 000 planned.** `server_accepted` 100 008 (the extra 8 are the
  driver's readiness probes).
- **Ramp: 6.29 s → 15 898 connections/second.**
- **Connect latency** (from the `Connect()` call to the connection being announced): p50 **0.51 ms**,
  p90 3.32 ms, p99 **31.5 ms**, max 178 ms.
- **Process memory: 19.8 KiB per connection** summed over all three processes (16.8 KiB of it managed
  heap). Peak 2 201 MiB across the three; the server process alone ended at 1 617 MiB, each client at
  ~690 MiB.
- **File descriptors: 200 250** — 2.00 per connection, one per endpoint, nothing leaking alongside.
- **Threads: 24–41 per process at peak** (8 at idle). 100 000 connections cost no threads: the server
  peaked at 41 threads on 8 cores. This is the number that matters most for the "millions of
  connections" target, and it is the one that did not grow.
- **Losses: 0 packet drops, 0 pipeline errors, 0 accept failures, 0 TCP retransmissions.**
- GC over the whole ramp: 2–4 gen-2 collections per process.
- `MemAvailable` never fell below 1 958 MiB during this run — the machine had room, and the run was
  not living in the danger zone.

## What one connection costs, and what that cost is made of

Measured at 20 000 connections (where the fixed cost of starting .NET is a rounding error), sweeping
the pool sizing, backlog 2048:

- `256 × 32` segments (**today's default**): **60.5 KiB** per connection, 45.3 KiB managed.
- `256 × 16`: 40.2 KiB, 28.6 KiB managed.
- `256 × 8`: 30.1 KiB, 21.5 KiB managed.
- `256 × 4`: 26.4 KiB, 17.8 KiB managed.

The arithmetic fits the measurement almost exactly:

- **Pooled buffer memory per connection = `SegmentCount × SegmentSize × 2 directions × 2 endpoints`.**
  At the default that is 32 KiB of the 60.5 KiB — the single largest line item, and the one the
  application can already set through `TransportOptions` on both sides.
- What is left over at `256 × 4` (4 KiB pooled) is **~22 KiB per connection of objects**: about half
  on the client (`DuneClient`, its pipeline, transport, peer, managed peer) and about half on the
  server (peer, managed peer with its 64-slot send queue, and the pipeline's bookkeeping). That is
  the floor the sizing knob cannot go below, and it is what a "millions of connections" deployment
  hits: 1 000 000 connections is ~22 GiB of objects before a single buffer.

**At the current defaults, 50 000 connections is where a 15 GiB laptop runs out of room:** 50 000
established in 4.01 s (12 469/s), p50 1.18 ms / p99 46.6 ms, 56.8 KiB per connection, **2 865 MiB**
peak RSS, 100 248 descriptors, 0 retransmissions. Reaching 100 000 on a box like this needs the
pools reduced (or a bigger box): at the default sizing 100 000 connections project to ~6 GiB.

## The kernel's share — and a number that is not one

- **Unreclaimable kernel memory grew 114 MiB for 20 000 connections (40 000 sockets) = ~2.7 KiB per
  socket**, and 318 MiB for 50 000 connections = ~3.8 KiB per socket. That is the socket objects, and
  it is a real per-connection cost that no process's RSS shows. `/proc/slabinfo` is root-only here, so
  the per-cache breakdown is not measured — the report says "not measured" rather than guessing at it.
- **`/proc/net/sockstat`'s `TCP: mem` reported ~52 bytes per connection.** That is not a measurement
  error and it is not the kernel's per-connection cost either: socket send/receive buffers are
  allocated on demand, so idle established sockets contribute almost nothing there. A report that
  quotes `sockstat mem` divided by connection count as "kernel cost per connection" is measuring an
  empty queue and calling it the whole bill.
- `/proc/net/sockstat` on this kernel has **no `established` field** at all (it reports inuse, orphan,
  tw, alloc, mem). The driver reads `Tcp: CurrEstab` from `/proc/net/snmp` instead; reading the field
  that is not there would have reported zero established connections, which is the kind of number a
  scale report must never contain.

## Connection establishment: the backlog finding (a real defect, found and fixed)

`DuneServer` constructed its connector without a backlog, which meant the library's default of
**128**, and gave an application no way to change it. The failure mode is the least visible one
available: a full accept queue does **not** refuse a connection, it drops the SYN, and the client's
stack retransmits — so every connection still succeeds about a second later, nothing reports an
error anywhere, and the only trace is a connection tail latency nobody can attribute.

20 000 connections, 4 listeners, everything else identical:

- backlog **128**: ramp **9.61 s**, p50 1.45 ms, **p99 1081 ms**, **3629 TCP segments retransmitted**.
- backlog **1024**: ramp **1.65 s**, p50 1.34 ms, **p99 54.6 ms**, **0** retransmitted.
- backlog **2048**: ramp **1.60 s**, p50 0.89 ms, **p99 37.8 ms**, **0** retransmitted.

One number, six times the establishment rate and a twenty-times better tail, with the retransmit
counter as the mechanism rather than an inference. **Fixed:** `DuneServer`'s constructor takes
`listenBacklog` (default `DuneServer.DefaultListenBacklog = 2048`, validated ≥ 1, reported by the
read-only `ListenBacklog` property, and passed to the connector that actually calls `Listen()` —
pinned by `ListenBacklogTests`, five tests, one of which reaches the connector by reflection
precisely because "the property says 2048" is not evidence that anyone was told).

Two caveats recorded with the fix: the kernel caps the request at `somaxconn` (4096 here) silently,
and a deep queue only buys time — this server accepts on a single pump, so a queue that is
*persistently* full is saying the accept pump is the limit, and a deeper queue moves the latency from
the kernel's queue into the application's rather than removing it.

## Messages at scale, and the backpressure that reported itself

Traffic = one 24-byte ping per connection per round, echoed by the server, sent in batches of 2 000,
RTT measured on the sender's own clock (the payload carries the send timestamp, so the echo needs no
server-side bookkeeping).

- **20 000 connections:** 23 394–35 621 messages/second per client process, so **≈47 000–71 000
  round trips per second** across the fleet; in-round RTT p50 4.5–7.3 ms, p99 18–27 ms. One round on
  one client showed p99 704 ms.
- **100 000 connections:** 23 889–30 029 messages/second per client process, so
  **≈48 000–58 000 round trips per second** for the whole fleet; in-round RTT p50 2.7–5.8 ms,
  p99 240 ms on the first round and 29–51 ms on the later ones.
- **Warm-up is not noise:** the first measured round at 100 connections had p50 89 ms, the second
  22.6 ms, the third 5.6 ms. Reading a first round as steady state overstates a round trip by more
  than an order of magnitude; rounds after the first are the steady-state numbers, and that is what
  is quoted above. (Interpretation, not measurement: the shape — falling across rounds inside one
  process, unrelated to connection count — points at runtime warm-up, and an unmeasured warm-up round
  would settle it.)
- **The interesting one:** in the 100 000-connection run, one round of one client never completed —
  2 000 answers, exactly one batch, never came. Nothing was lost silently and the totals reconcile
  exactly: clients sent 300 000 pings, the server's handler received **298 001** and echoed 298 001,
  and the server pipeline reported **2 000 drops** through `PacketDropped`. A bounded queue refused
  0.67 % of a burst at 100 000 connections and said so, which is the observability contract doing its
  job under the load it was written for. The client could not see those drops (they are server-side),
  which is why its wait expired — noted below as a harness/observability gap worth closing.

## Teardown

With `--teardown` at 100 000 connections: every connection closed, the server's peer count returned
to **0**, and after two full collections each client process sat at **217 MiB** of resident memory
(down from ~690 MiB), i.e. the connections were given back rather than parked in a pool that keeps
them alive. The server process exited with the run, so its post-teardown figure is not measured.

## What the defaults should be

Not applied — these are recommendations with numbers under them, for the owner to accept or refuse.

- **`ListenBacklog`: raise to 2048 (done, measured above).** This is the only one of these that was a
  defect rather than a trade.
- **`TransportOptions.SegmentCount`: the default of 32 costs 32 KiB per connection across the two
  endpoints, which is over half of the total per-connection footprint.** `8` costs 24 KiB/conn less —
  100 000 connections goes from ~6 GiB to ~3 GiB — at the cost of 8 packets in flight per direction
  instead of 32. Servers whose connections are mostly idle should default lower than ones that stream.
  `SegmentSize` is the one that must not shrink (it caps the maximum packet); `SegmentCount` is a
  pure concurrency-versus-memory dial and it is the dial to choose per deployment.
- **The ~22 KiB per connection of objects is the real ceiling on the "millions" target** (≈22 GiB per
  million connections, before any buffer). If that target is to be met on one machine, the client and
  server per-connection object sets are the thing to redesign, and this measurement is the baseline
  to redesign against. It is a roadmap item, not a tweak.
- **`MaxPeers`/capacity**: nothing here refused a connection for a capacity reason; 100 000 is not a
  wall in this stack on this machine, memory is.

## What this does not measure (so the numbers are not over-read)

- Loopback only. No NIC, no switch, no real RTT, no packet loss, no MTU effects; connect latency here
  is process scheduling, not the network.
- One machine, so every connection is two sockets on the same kernel; the kernel figures above are
  therefore ~2× what one side of a real deployment carries.
- Workstation GC (the default for a console app). Server GC trades memory for pause time and would
  change the footprint numbers; it was not swept.
- Plaintext, and a `HandlePacket` that only echoes. Any real handler's cost is on top of these
  numbers, and a handler that blocks the processing loop will dominate them.
- The client side is 2 processes for 100 000 clients — 50 000 per process. That is aggressive on
  purpose; a deployment with one client per process would pay more per connection in runtime fixed
  cost, and this harness would overstate the savings.
- No soak. These are minutes-long runs. Hour-scale leak behaviour is a different experiment
  (`docs/reports/Cleanup-Plan.md` S15 and the close-race soaks cover correctness under churn, not
  drift over hours).

## Corrections made while measuring (kept in, because they are how the numbers got trustworthy)

- **The backlog defect** above — the reason the first ramp was 6× slower than the second.
- **A harness bug that made round trips look 10 000× slower than they are.** The per-batch wait
  snapshotted the answer counter *after* the send loop; a warm round trip is about a millisecond, so
  answers landed while the batch was still being sent, were counted as already-done, and the wait
  then asked for answers that could never come and burned its full 10-second timeout. The first
  version of this document therefore said the fleet drained at ~400 messages/second with a 757 ms
  p99. The true figures are ~50 000 messages/second with a p99 of tens of milliseconds. The fix is
  one moved line with a comment about why the order is the whole bug.
- **A JSON serialisation bug in the harness** (one extra closing brace on every latency record) made
  those records unparseable; the driver now counts unreadable records and prints them instead of
  silently treating a missing number as zero, which is what had been hiding it.
- **A `Threads:` regex that never matched** (`Threads` has no ` kB` unit in `/proc/<pid>/status`)
  reported zero threads. The thread figures above come from the processes' own samples, and the
  driver's regex is fixed for future runs.
- **The `sockstat established` field that does not exist** on this kernel: the driver now reads
  `Tcp: CurrEstab` from `/proc/net/snmp`, and this document says why the difference matters.
- **`dotnet sln add` silently deleted two test projects** from this solution, because their GUIDs
  contain characters that are not hexadecimal; the solution then built with "configuration not
  specified" warnings and `dotnet test` reported one passing suite while the other two had not been
  built at all. The solution is hand-edited now, and the lesson is the general one: a green test run
  that covers fewer projects than it used to is not green.
