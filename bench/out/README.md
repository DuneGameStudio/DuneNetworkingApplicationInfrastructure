# Measurement runs kept for `docs/reports/Scale-Measurement.md`

One directory per run, each holding the harness's own records (`*.jsonl`, one JSON object per line),
the driver's outside-in samples (`driver.jsonl`), the process logs (`*.log`) and the folded result
(`summary.json`). Every number quoted in the report comes from one of these; if a report number and
its directory disagree, the directory wins and the report is wrong.

- `scale-100k` — the headline: 100 000 connections, 6.29 s ramp, 19.8 KiB per connection, teardown.
- `defaults-50k` — the same at today's `256 × 32` defaults, which is where the default-sizing ceiling
  (~50 000 on this machine) comes from.
- `kernel-20k` — the kernel-side numbers (unreclaimable memory growth, descriptor count).
- `backlog-128`, `backlog-1024`, `backlog-2048` — the accept-backlog A/B/C at
  20 000 connections that turned into `DuneServer.DefaultListenBacklog = 2048`.
- `seg-16`, `seg-8`, `seg-4` — the pool-sizing sweep (20 000 connections each) behind the
  `SegmentCount × SegmentSize × 2 × 2` model.
- `traffic-20k`, `traffic-100k-fixed` — message rate and round-trip latency with the corrected harness
  (the earlier 100 000-connection traffic run was measured through a harness bug that made every
  batch wait out its timeout, and was deleted rather than kept as a misleading artefact; the bug and
  its effect are in the report's corrections section).
- `warmup-100` — the four-round run behind the warm-up claim (first round p50 89 ms, third 5.6 ms).

Re-run any of them with the command in the report's "How to reproduce it" section; each new run lands
in a timestamped directory here and nothing overwrites what is already committed.
