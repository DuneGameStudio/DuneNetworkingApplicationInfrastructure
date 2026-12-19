# DuneNetworkingApplicationInfrastructure — Roadmap

**What this document is.** A high-level, long-horizon plan for taking this solution from its
current state (a spec-complete networking backend) to an Entity Component System (ECS) based
backend that supports multi-room, multi-node deployments. It deliberately contains no granular
design detail: each phase begins by producing its own detailed spec of the finished product, and
this document only fixes the order, the shape of each phase, and its exit criteria.

**Documents.**

- [`specs/Project-Spec.md`](specs/Project-Spec.md) — the **source of truth** for what the
  library does: the current target contract the code must meet.
- This roadmap's own status table (section "Status") — the record of what Phase 1 found and
  resolved. The structure report that gathered it was a staging document for the spec and Phase 1,
  and was removed once both had absorbed it: nothing left in it was a live contract.
- This roadmap — the phase plan.

**Operating method (applies to every phase).**

1. **Scan.** Re-read, fresh, every file relevant to the phase (code, docs, tests). Never trust
   this roadmap or any summary over the current files.
2. **Spec.** If the phase's deliverable is complex, write a detailed spec in `specs/` describing
   exactly what the finished thing should look like — decision-complete, every branch defined —
   and iterate with the user until sign-off. Simple phases may skip straight to execution.
3. **Execute.** Implement against the spec in small, reviewable steps; tests are part of the
   work, not an afterthought.
4. **Record.** Update the phase status below when the exit criteria are met.

If a phase requires a new capability from the underlying DuneNetworking library, that work
happens in the DuneNetworking repository first, under its own process, before this phase
proceeds.

***

## Phases

### Phase 1 — Spec-complete backend

Bring the current code fully in line with `Project-Spec.md`. The work list was the three
code-vs-spec deviations found while writing that spec (items A, B, C); all three are resolved, and
the record of what they were is in the status table below. From here on a deviation from
`Project-Spec.md` is a defect, not a documented variant. The underlying DuneNetworking library is
the stable base and is not modified in this phase.

**Done when:** every spec requirement the code currently deviates from is implemented; the full
test suite is green; `Project-Spec.md` itself is unchanged (it is the target, not something to
be revised).

### Phase 2 — ECS and threading model (design only)

Design the homegrown .NET ECS that the backend will be rebuilt on, fused with the threading
model. This phase produces a detailed architecture spec — no code. The spec must cover: the ECS
core primitives (worlds, entities, components, systems, queues); how the current pipeline workers
and bounded queues map onto the ECS tick (every existing worker and queue gets a named
counterpart); the connection pattern (connection objects held in a subsystem table, small handle
components on entities, per-connection state as component data); and the handoff from the
transport's callbacks into the tick via bounded queues.

Worlds are first-class from the start (a room is a world), so the design carries the
multi-room/multi-node direction from day one rather than bolting it on.

**Done when:** the user signs off on the architecture spec and the existing threading model is
fully accounted for with no unexplained behavior left behind.

### Phase 3 — ECS rebuild

Rebuild the backend on the Phase 2 design: a new project holding the ECS core primitives
(worlds, entities, components, systems, scheduling, queues), with the server and client runtimes
re-implemented on top of it. Public behavior stays exactly what `Project-Spec.md` promises — the
spec is the regression contract; the internals become worlds, components, and systems.

**Done when:** the full test suite passes against the new internals; the spec's invariants hold;
the old pipeline/stage internals are removed, not kept side by side.

### Phase 4 — Multi-room, multi-node

New capability on the ECS foundation: multiple independent room worlds per process (each running
a full pipeline), node-to-node communication over the same networking library, and a sync path to
a shared database (every node reports to the same database). Includes partitioned rooms
(within-map partitioning) where the Phase 4 spec calls for them.

**Done when:** the Phase 4 spec's scenarios pass — N rooms in one process, N nodes sharing one
database, partitions where specified — with the full suite green.

### Phase 5 — Scale validation

Measure the rebuilt backend at large connection counts (target: 100,000+ loopback connections):
memory per connection (including pool sizing), worker and queue behavior under load, and send
throughput headroom. Implement and re-measure whatever the numbers show; if a fix requires a new
DuneNetworking capability, that work happens there first (see the operating method).

**Done when:** the measured per-connection cost and throughput are documented, and all required
changes are implemented and re-measured.

**Baseline already taken against the CURRENT backend (2026-12-19), so the rebuild has numbers to
improve on rather than to discover.** [`reports/Scale-Measurement.md`](reports/Scale-Measurement.md)
holds the method, the runs and the caveats; the shape of it:

- 100 000 simultaneous loopback connections established in 6.29 s (15 898/s), connect p50 0.51 ms /
  p99 31.5 ms, 0 drops, 0 pipeline errors, 0 accept failures, 0 retransmissions.
- **19.8 KiB of process memory per connection** at 256×4 segments; **56.8 KiB at today's 256×32
  defaults**, which is what puts the ceiling at ~50 000 connections on a 15 GiB laptop rather than at
  anything the library refuses.
- The pooled buffers are `SegmentCount × SegmentSize × 2 directions × 2 endpoints`, i.e. over half
  the per-connection cost; **the remainder is ~22 KiB per connection of objects**, which is the term
  that decides whether "millions of connections" is a configuration problem or a redesign problem.
  Phase 3 should treat that 22 KiB as the thing to beat.
- **Threads do not scale with connections**: 100 000 connections peaked at 41 threads in the server
  on 8 cores. Whatever the ECS design does, it must keep that true.
- The first run of this measurement found and fixed a real defect: `DuneServer` hard-wired the accept
  backlog at 128 with no way to change it, which cost 6× the establishment rate and a ~1 s p99 with
  3629 TCP segments retransmitted at 20 000 connections. It is now a constructor argument
  (`listenBacklog`, default 2048, reported by `ListenBacklog`).
- Not yet done for Phase 5 proper: the same measurement on the ECS backend, a soak long enough to
  talk about drift, and a GC-mode sweep (workstation GC is what all the numbers above used).

***

## Status

| Phase | State |
| --- | --- |
| 1 — Spec-complete backend | **Done (2026-12)** — all three code-vs-spec deviations resolved and verified; the correlation subsystem was deferred to its add-on spec (Project-Spec 3.6) and the spec/structure docs were re-aligned with that scope change; full suite green (241 tests, net8). |
| 2 — ECS and threading model design | Pending (next) |
| 3 — ECS rebuild | Pending |
| 4 — Multi-room, multi-node | Pending |
| 5 — Scale validation | **Baseline taken (2026-12-19)** against the current backend: 100 000 connections measured end to end, per-connection cost decomposed, accept-backlog defect found and fixed (`reports/Scale-Measurement.md`). The phase itself stays open until the same numbers exist for the Phase 3 backend, plus a soak and a GC-mode sweep. |
