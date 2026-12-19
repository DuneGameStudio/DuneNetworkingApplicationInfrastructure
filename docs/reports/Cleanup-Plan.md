# Infra cleanup plan — file by file, then path by path

The file-by-file pass over `DuneNetworking` (core) is finished and recorded in
`../../DuneNetworking/docs/reports/Hardening-Plan.md`; that file stays as its record. **This is the
active plan for the infrastructure repo**: every file read, every finding recorded, then fixed.
Every file of `src/` (21 files, ~3,500 lines) was read end to end on 2026-12-19 before a single item
below was written; the findings are the reading's, not a guess about what is probably wrong.

## Mandate

- **Do not stop until every item is `DONE` or `CLOSED`.** Do not report to the user before then.
- Read this file first after any context loss. Act on the first item that is not finished. Update
  its status **and** the ledger at the bottom in the same turn as the change.
- Stage everything. Commit nothing. Push nothing. The user reviews the staged set.
- No subagents. Plain language. Bullet points, no tables, in anything shown to the user.
- Never change the goal: this repo is multithreaded networking infrastructure on top of
  `DuneNetworking` — engine-level, allocation-conscious, built for **millions of connections**,
  with every lost packet reported because a silently dropped packet is invisible to the application
  that asked for it. API breaks are fine; nothing is in production.
- **Prefer restructuring to patching.** No helper added to paper over a symptom. A symptom found in
  two places means the two places were the problem.
- The demo (`../DuneNetworkingApplicationDemo`) is out of scope: it is in neither solution, it may
  stop compiling, it is never edited and never counted as a regression.
- A green run is not evidence. Every fix gets a test that would fail without it, and any test that
  can pass while the thing it names is broken is itself a finding.
- No `graphify` in this repo (its graph lives in the core repo).

## Commands

- `export DOTNET_ROLL_FORWARD=LatestMajor` and `ulimit -c 0` — the latter as its **own statement**;
  `ulimit -c 0 dotnet test …` runs zero tests and looks green.
- Build honestly: `dotnet build DuneNetworkingApplicationInfrastructure.sln -t:Rebuild --nologo -v n`
  then `grep -cE ' warning '` / `' error '`. An incremental build reports 0 warnings falsely.
- Suites: `tests/Dune{Application,Client,Server}.Tests/*.csproj` with
  `--no-build --nologo -v q --logger "console;verbosity=normal"`, counted with
  `grep -cE '^  Passed '` / `'^  Failed '`.
- Core changes are not expected. If any are made, the core solution must be re-verified too
  (`150 + 75 + 82`) and `graphify update .` re-run there.
- **Baseline to beat, measured 2026-12-19:** 0 warnings / 0 errors, and **261 infra tests** green —
  `DuneApplication` 47, `DuneClient` 65, `DuneServer` 149.
- **Current, measured 2026-12-19 after Phase 3 (D1–D4):** 0 warnings / 0 errors, **269 green** —
  48 / 68 / 153. Core untouched in behaviour (doc fixes only), re-verified at 150 + 75 + 82.

## Invariants these fixes must not break

- **Answer channel** (inherited from the core library and applied everywhere here): what the caller
  can learn in its own frame returns from the call; events carry only what could not be known there.
- **One owner per buffer**, moved by claim. `EnqueueSend` takes the segment on `true` and has
  already returned it to the pool on `false`; a caller that "helpfully" releases after `false`
  double-releases. A packet the transport actually holds is released by the transport.
- **No lost traffic without a report.** Every drop names itself through `PacketDropped` — inbound
  refusals, queue refusals, enqueue refusals, transport declines and failures.
- **Nothing blocks a packet's path**, no lock across a socket call, no allocation per packet on the
  hot path, no wait handle forced into existence by a cancellation token source.
- **Late callbacks land on their own generation.** `ReceiveGeneration` is an immutable snapshot;
  receive-path code reads no field of the pipeline. Keep it that way.
- **Teardown always finishes and never double-settles**: claim by `Interlocked.Exchange`, release
  what you claimed, report a failure rather than swallowing it.

## Phase 0 — per-file verdicts from the read

- `Peer/Data/ConnectionState.cs` — Clean but **undocumented** (6 states an application switches on). Unused `using System;`. → L1, D2
- `Peer/Data/DisconnectReason.cs` — Same: unused `using`, 5 of 6 members undocumented. → L1, D2
- `Peer/Data/ReconnectPolicy.cs` — Validating constructor whose rules the public setters bypass (`MaxAttempts = 0` after construction). Members undocumented. Its doc contradicts `IConnectionManager`'s. → S9, D2
- `Pipeline/PipelineReports.cs` — Clean, complete. Nothing.
- `Pipeline/PacketDropInfo.cs` — Half-documented: 3 of 8 enum members, the ctor and 4 of 6 properties. → D2
- `Peer/Interfaces/IPeerManager.cs` — Complete. Documents only the interface; the concrete class has three members it does not (→ L4, S1).
- `Peer/Interfaces/IConnectionManager.cs` — Complete, but `ReconnectPolicy`'s doc contradicts the struct's. → S9
- `Peer/Interfaces/IManagedPeer.cs` — `Uptime`'s doc describes behaviour the code does not have. Unused `using`. → S7, L1
- `Session/Interfaces/ISession.cs` — Complete. Nothing.
- `Session/Interfaces/ISessionManager.cs` — `AddPeerToSession` vs `MovePeer` docs imply two behaviours where the implementation is one method. → S12
- `Peer/DuneManagedPeer.cs` — The send state machine is sound. Findings: no class doc; **a comment claims a gap that the line below it contradicts**; `Uptime`; `ConfigurePipeline` re-hooks if called twice; `ArmSendOnce` has two identical returns; unused `using`. → L1, L5, L7, S7, S8, D1
- `DuneServer/DuneSession.cs` — Sound. No class doc. → D1
- `DuneServer/DunePeerManager.cs` — Sound. **Duplicated `<inheritdoc/>` pair**, two of them on members that are not on the interface (so they inherit nothing). Off-interface members undocumented. `RemovePeer` is a second name for `DisconnectPeer`. → L4, S1, D1
- `DuneServer/DuneSessionManager.cs` — Sound. Redundant `IDisposable`. No class doc. → L3, D1
- `DuneServer/DuneServer.cs` — **The least documented file in the repo**: no class doc, and ~25 public/protected members without any, including the three `protected virtual` extension points an application overrides. Plus: a second copy of `MaxPeers` that can diverge; `StartPipeline`'s once-only check is not atomic; `SetupRunLoop` goes silently deaf on an unexpected fault; sync `Dispose` can throw partway and strand resources that the async path disposes. → S2, S5, S6, D1, D2, S13
- `DuneServer/DuneServerPipeline.cs` — Well documented. `Start` mutates `_peerServer` on the path that refuses to start; `ArmAccept` can double-release and throw; the decode/send loops die in silence on an unexpected fault (the processing loop does not). Stray blank line. → L2, L8, S3, S4
- `Stages/ConnectionStage.cs` — Clean.
- `Stages/ProcessingStage.cs` — Reads the `_packetHandler` field twice (null-test then call); `?.` on a handler that is never null. → L6
- `Stages/SerializationStage.cs` — Clean except the loop-fault asymmetry (L8).
- `DuneClient/DuneClientPipeline.cs` — The best file in the repo. One asymmetry: `_stopped` is written plainly and read with `Volatile.Read`. Loop-fault reporting (L8).
- `DuneClient/DuneClient.cs` — `Connect`/`Disconnect`/reconnect are well reasoned. Findings: no class doc; `ReconnectPolicy` is an auto-property of a mutable struct read from pool threads (**torn read**) and re-read 5× while scheduling one retry; `Dispose`/`DisposeAsync` touch `_pipeline`/`_servingPipeline` outside the lock that guards them everywhere else; `DisposeAsync` swallows every teardown failure that the server's equivalent reports; redundant `IDisposable`. → L1, L3, S9, S10, S11, D1

Tests: reviewed intensively during the previous pass (blocking waits, false positives, churn windows).
This pass re-reads only what an item above touches, plus the vacuity sweep P2.

## Phase 1 — file-local cleanups (no behaviour change)

- **L1 — unused usings** — `DONE`: `DuneManagedPeer` (`System.Collections.Generic`),
  `IManagedPeer` (`System.Collections.Generic`), `ConnectionState.cs` and `DisconnectReason.cs`
  (`System`). Verified by rebuilding, not by eye.
- **L2 — stray blank line** — `DONE`: the one after the opening brace of `DuneServerPipeline`.
- **L3 — redundant `IDisposable`** — `DONE`: dropped from
  `DuneSessionManager : ISessionManager, IDisposable` and
  `DuneClient : IConnectionManager, IDisposable, IAsyncDisposable` — both interfaces already extend
  `IDisposable`, so listing it twice told a reader there were two disposal contracts to honour.
- **L4 — the `<inheritdoc/>` pair that inherits nothing** — `DONE`: `DunePeerManager.AddPeer` carries
  two `<inheritdoc/>` tags and none of the class-only members (`AddPeer`, `MaxPeers`,
  `FirePeerConnected`) has a member on the interface to inherit from. Real `<summary>` on each,
  saying why it is off-interface (the server holds the concrete manager because announcing and
  gating are the server's decisions — `FirePeerConnected` already documents that).
- **L5 — two identical returns** in `ArmSendOnce`  — `DONE`: `if (CAS(...) != Loading) return false;
  return false;` twice. The CAS has the effect; the branch reads like a difference that does not
  exist. One CAS, one return, comment kept.
- **L6 — `_packetHandler` read twice** in `ProcessingStage.ProcessPacket`  — `DONE`: null-test then
  call on a field a caller could clear in between is a null-reference window; read once into a
  local. Drop `?.` on the registered handler, which `PacketRegistry` never hands out as null (the
  same rule applied to `ErrorSink` last pass).
- **L7 — the comment that contradicts the code**  — `DONE`: `DuneManagedPeer.ArmSendOnce` says
  "Known gap: the application is not told this packet was dropped" two lines above
  `ReportDrop(declinedPacket, PacketDropReason.SendDeclined, decline)`. Delete the stale claim; the
  code already does the thing, and `PacketDropReason.SendDeclined` documents it.
- **L8 — loop faults reported, not silenced** — `DONE`: the client's `ProcessLoop`, the server's
  inbound and outbound loops, and `DuneServer.SetupRunLoop` all exited on an unexpected fault with no
  report, while the server's *processing* loop logged and continued — and that catch-all around the
  wait was itself a hot spin: a queue completed WITH an error throws on every wait, forever.
  One shape now, in all five: cancellation → exit quietly, an ordinary close (`false`, or a
  `ChannelClosedException`) → exit quietly, a *per-item* fault → report with that item's peer id and
  keep consuming, anything else out of the wait → leave the loop (which runs its `finally` drain on
  the way out) and get reported once by the funnel that started it (S15). A server that quietly stops
  decoding is the failure an application cannot notice for itself; a server that reports the same
  closed queue ten thousand times a second is the same failure with noise on it.
  Loop-level report names are fixed: `ConnectionLoop`, `InboundLoop`, `OutboundLoop`,
  `ProcessingLoop`, `ProcessLoop`, `SetupPeer`; per-item names stay `ProcessInbound`,
  `ProcessOutbound`, `ProcessPacket`, which the stage tests assert.

## Phase 2 — the real fixes

- **S1 — one way to end a peer** — `DONE`: `DunePeerManager` exposes `RemovePeer(IManagedPeer,
  DisconnectReason)` next to `DisconnectPeer(Guid, DisconnectReason)`; they are the same method — one
  line each, both calling `EndPeerLockedOut`. **Correction to this item as written:** it claimed the
  method had "no test"; it had eight call sites in `DunePeerManagerTests`, which is why the reading
  pass must check `tests/` as well as `src/` before claiming anything is untested. Deleted; the one
  production caller uses `DisconnectPeer(managedPeer.PeerId, …)`, and the eight tests now exercise the
  one door (`RemovePeer_*` renamed to `DisconnectPeer_*`, same assertions, nothing lost). It was never
  on `IPeerManager`, and it carried an `<inheritdoc/>` that inherited nothing.
- **S2 — one `MaxPeers`** — `DONE`: `DuneServer` keeps `_maxPeers` while the gate reads
  `_peerManager.MaxPeers`, which is publicly settable — so `DuneServer.MaxPeers` can report a number
  the server is not enforcing. Read it from the manager.
- **S3 — a refused `Start` must not mutate** — `DONE`: `DuneServerPipeline.Start` assigns
  `_peerServer` (and throws on null) *before* the once-only check, so a second `Start` re-points the
  field at a listener the loops are not attached to. Null-check first, then the claim, then the
  assignment.
- **S4 — `ArmAccept` double release** — `DONE`: `if (CurrentCount == 0) Release()` tests and acts,
  so two callers can both pass the test and the second `Release()` throws
  `SemaphoreFullException` on the listener's thread. The contract is idempotence, so the already
  -permitted case is caught and ignored rather than raced.
- **S5 — `StartPipeline` once-only is not atomic** — `DONE` (no test; see the reason in the entry):
  two threads can both see
  `_setupTask == null` and both start a second setup loop over a `SingleReader` channel. Claim with
  an interlocked flag, keep the volatile write for the accept-thread readers.
- **S6 — `SetupRunLoop` fault reporting** — `DONE`, folded into L8 and S15.
- **S7 — `Uptime`'s doc describes behaviour it does not have** — `DONE`: both `IManagedPeer` and the
  implementation's own comment say it "keeps counting after the connection dies" while the code
  returns `TimeSpan.Zero`, and `Uptime_WhenDisconnected_ReturnsZero` pins the code. **Decision: the
  behaviour is right and the doc is wrong** — uptime answers "how long has this peer been
  connected", and Zero answers "it is not connected" without pretending to measure a dead
  connection. Rewrite both docs to say that, and say why the other reading was rejected.
- **S8 — `ConfigurePipeline` re-hooks** — `DONE`: called twice it subscribes the send handlers
  twice, so one completion pumps the queue twice; the interface says once. Install the hooks at most
  once (interlocked claim) while still handing the newest token to the peer, and base
  `IsPipelineWired` on that claim rather than on `token.CanBeCanceled` — which also fixes the case
  where a peer wired with `CancellationToken.None` reported itself unwired.
- **S9 — `ReconnectPolicy`: validation that does not hold, and a torn read** — `DONE`:
  the constructor clamps `MaxAttempts ≥ 1`, the delays to positive and the multiplier into
  [0.1, 10], and every one of those clamps is defeated by the public setters
  (`policy.MaxAttempts = 0`). `DuneClient` exposes it as an auto-property of a five-field struct
  and reads it from pool threads while the application can write it — a torn read that hands the
  retry math a policy no constructor would have produced — and `HandleConnectFailure` reads it five
  times across two statements, so a swap mid-calculation mixes two policies into one delay. Fix:
  back the property with a field normalised on write and read under `_lock`, snapshot it once per
  decision, and reconcile the struct's doc with `IConnectionManager`'s (which currently say opposite
  things about whether it may be changed at runtime).
- **S10 — pipeline fields touched outside their lock** — `DONE`: `DuneClient.Dispose` and
  `DisposeAsync` read and null `_pipeline`/`_servingPipeline` with no lock, while the setter, the
  connect path and the disconnect path all take `_lock`. Claim them inside the section, then stop
  and dispose outside it (never dispose while holding the lock that an event handler may want).
- **S11 — teardown failures reported, not swallowed** — `DONE`: `DuneClient.DisposeAsync` wraps
  everything in bare `catch { }`, including the awaited pipeline stop, so an engine that throws on
  the way out leaves no trace — the exact problem `DuneServer.DisposeQuietly`/`ReportTeardownFailure`
  already solves. Give the client the same shape (report to the engine's `ErrorSink`, keep going) and
  delete the catches that cannot fire (an event unsubscribe, a claim-based `CancelPendingRetry`).
- **S12 — two documents for one operation** — `DONE`: `ISessionManager` presents
  `AddPeerToSession` as a placement and `MovePeer` as "the explicit form … the one that fires
  `PeerMoved`", but both call the same method and a real move fires `PeerMoved` whichever name it
  arrived under. State it once, accurately.
- **S13 — sync `Dispose` must strand nothing** — `DONE`: `DuneServer.Dispose` waits with
  `setupTask.Wait()` and catches nothing, so a faulted setup loop throws out of `Dispose` and leaves
  the peer server, the managers, the pipeline and both token sources undisposed — while
  `DisposeAllAsync` on the next screen reports the same fault and carries on. Same containment in
  both paths (S11's `DisposeQuietly` shape, shared rather than copied twice).
  *Partly closed already by S15:* the setup loop runs inside a funnel that reports and ends the task
  COMPLETED, so `setupTask.Wait()` has no fault left to throw; what is still owed is the containment
  of the *other* teardown steps so one throw cannot skip the rest.
- **S14 — `Stop()` must not abandon the queues behind it** — `DONE` (found while testing L8):
  `DuneServerPipeline.Stop` and `DuneServer.Stop` closed their queues with `ChannelWriter.Complete()`,
  which **throws** on a queue that is already closed — and a queue is already closed whenever a loop
  faulted, a generation was retired, or `Stop` raced itself past the claim. Throwing there abandoned
  every queue after the throw, so their loops never saw the close and a caller sitting in `StopAsync`
  waited forever on a server that had already asked them to stop. Both now use `TryComplete()`, which
  reports the already-closed case instead of throwing, matching `DuneClientPipeline.CompleteChannel`.
  `ProcessingStageTests.RunLoop_QueueCompletedWithAFault_ExitsRatherThanReportForever` is what forces
  it: without `TryComplete` its `pipeline.Stop()` throws.
- **S15 — no pipeline loop task may end faulted** — `DONE` (found by the close-chaos soak, 3 of 3
  rounds, on the first version of L8): a loop task that faults must be observed by someone, and
  nothing observes them on the paths that do not wait — `DuneServerPipeline.Dispose` and a retired
  generation's `ProcessLoop` never await their task — so the exception reached the host process from a
  finalizer as an *unobserved task exception*, where the host cannot catch it and our error sink never
  mentions it. Each owner now starts its loops through a funnel — `DuneServerPipeline.StartLoop`,
  `DuneClientPipeline.StartProcessLoop`, `DuneServer.StartSetupLoop` — that reports what escapes, once,
  through the pipeline's error sink and lets the task end COMPLETED. The loops' `finally` drains still
  run (the exception unwinds through them), so no pooled buffer changes ownership.
  `ProcessingStageTests.RunLoop_QueueCompletedWithAFault_ExitsRatherThanReportForever` pins all three
  halves: the loop exits, it ends completed rather than faulted, and exactly one report arrives. The
  soak is the process-wide check that no other loop leaks one.
- **S16 — a retry cycle that quietly never happened** — `DONE` (found while trying to write the test
  for S9, which is how you know the test was doing its job): `HandleConnectFailure` published the
  retry timer inside the critical section but wrote `State = Reconnecting` AFTER releasing it, while
  the timer's own continuation asks `_state == ConnectionState.Reconnecting` before it connects. A
  wait of `TimeSpan.Zero` hands back an already-completed task, so with
  `TaskContinuationOptions.ExecuteSynchronously` the continuation ran INLINE, on the thread still
  holding the lock, and saw the state of the attempt that had just failed. It did nothing, and the
  cycle ended there — `ConnectFailed` already reported, `Reconnecting` announced, no further attempt
  ever made or mentioned. Reachable through the public clamped surface, not only through a struct
  built by hand: a policy with `BackoffMultiplier < 1` makes the waits SHRINK, and after enough
  attempts `1ms * 0.1^n` underflows to zero however positive both ends of the policy are. Two changes:
  the state is now written in the same critical section as the timer (the field, not the property, so
  `StateChanged` still fires outside the lock, and with the property's "only when it changed" rule),
  and `CalculateReconnectDelay` never returns zero — the policy's own "delays are positive" rule
  applied to the number the arithmetic produced. Pinned by
  `DuneClientReconnectTests.ReconnectPolicy_ShrinkingWaits_StillRunToTheCeiling`, which without the
  fix sits in `Reconnecting` until its 30 s timeout instead of reaching `FailedMaxRetries`, and with
  it lands in 35 ms.
- **S17 — the wiring claim must be true after disposal** — `DONE` (found on the P1 path walk):
  `ConfigurePipeline` hooked a peer that had already been disposed — a setup racing a teardown, which
  at this scale is routine — and `Dispose` detached the completions while leaving the claim at
  "wired". Neither half was dangerous on its own (a dead peer's pump finds a completed queue), but
  together they meant the one field that says *is anyone going to pump this peer's sends* could be
  read wrong in both directions: a subscription whose only remover has already run, and a peer
  reporting a pump that cannot happen. `ConfigurePipeline` now refuses a disposed peer and `Dispose`
  retires the claim with the hooks. Pinned by
  `DuneManagedPeerTests.ConfigurePipeline_AfterDispose_TakesNoHooksAndClaimsNone`, which fails
  without the fix on the second assertion.

- **Items closed without a test, and why** (each one is a discipline fix whose failure has no
  externally visible signature, or a throw the tests cannot be given a seam to cause — recorded here
  rather than left as a silent gap):
  - **S5** — two setup loops over the same queue each take *different* items, so nothing observable
    differs; what forbids the second loop is the channel's declared `SingleReader` contract. The claim
    replaced a check that was wrong by inspection.
  - **S11 (reporting half)** — `DuneClientPipeline` is `sealed` and the client builds its own
    `_peerClient`, so a test has no seam to make a teardown step throw. The bare `catch { }` blocks are
    gone and every remaining one names what it contains; the deletions (an event `-=` cannot throw, a
    claim-based `CancelPendingRetry` cannot double-cancel) are verified by the whole suite still
    passing.
  - **S13** — same absence of a seam on the server side. Its main hazard is closed structurally: the
    wiring loop can no longer end faulted (S15), and the sync path now runs the same
    `ReleaseOwnedResources`/`DisposeQuietly` list the async path does, so one throw cannot skip the
    listener, the managers, the pipeline or the token sources.

## Phase 3 — documentation to the standard the rest of the repo is held to

- **D1 — class summaries** — `DONE`: `DuneServer`, `DuneClient`, `DuneManagedPeer`,
  `DunePeerManager`, `DuneSession`, `DuneSessionManager`. Each says what the type owns, who owns it,
  and what its teardown means — not what the first method does.
- **D2 — members** — `DONE`: everything Phase 0 flagged, plus the whole of `DuneServer`'s 23
  undocumented public/protected members (class doc, ctor, five properties, four extension points,
  `ShutdownWaitHandle`, `TryStartListening`, `StartPipeline`, `DisconnectPeer`, the seven session
  facades, `DisposeAsync`), `ConnectionState`'s six states, `DisconnectReason`'s six undocumented
  members, `ReconnectPolicy`'s five members and its clamp rules (and its summary, which claimed the
  opposite of the interface it lives on — the contradiction S9 settled), `PacketDropDirection`,
  `PacketDropReason`'s `QueueFull`/`PipelineStopped`/`PeerUnavailable`, `PacketDropInfo`'s constructor
  and four plain properties, and `DuneManagedPeer`'s `OutboundSendItem`. The priority was the
  extension surface an application actually touches: `DuneServer`'s ctor and `protected virtual` `OnServerPeerConnected`
  / `SetupPeer` / `HandlePacket` / `EnqueueResponse` / `ShutdownWaitHandle` (which forces a wait
  handle into existence, contrary to the rule noted twice in this repo — its doc has to say who
  should call it and why it is protected), its six properties and ten session facades;
  `ConnectionState`'s six states (which are terminal, which a manual `Connect` can leave);
  `DisconnectReason`'s remaining members; `ReconnectPolicy`'s five members and its clamp rules;
  `PacketDropDirection`, `QueueFull`, `PipelineStopped`, `PeerUnavailable`, and `PacketDropInfo`'s
  constructor and four plain properties.
- **D3 — cross-check the specs** — `DONE`: `docs/specs/Project-Spec.md` and `docs/Roadmap.md`
  against anything Phase 2 changed (the peer-removal door, `MaxPeers`, runtime policy changes, the
  reconnect-delay snapshot). No spec sentence may survive a behaviour it no longer describes —
  that is how the core repo's "future option" line survived until it was deleted last pass.
  Done: the two `ReconnectPolicy` sentences (one in the client-lifecycle flow, one in the defaults
  table) now state the contract S9/S16 made true; §3.7 gained the teardown-containment and
  nothing-survives-disposal rules; §4 gained invariants 11–14 (a loop never ends by throwing, an
  ended wait and a faulted wait are different news, one number and one door, one policy per decision
  and no zero wait). `docs/Roadmap.md` and `docs/specs/Correlation/` were read against the same list
  and hold nothing that changed. `docs/design/` is empty.
- **D4 — the docs themselves were lying, and nothing could tell us** — `DONE` (found while writing
  D2): neither repo sets `GenerateDocumentationFile`, so the compiler never parses the XML comments —
  which had let **seven real defects** through, three of them in files this pass had touched:
  `<remarks>` closed by `</summary>` (`SegmentedBuffer.cs`), an unclosed `<para>` inside
  `CloseSocket`'s summary (`Transport.cs`), `<see cref>` on members that do not exist
  (`ITransport.MaxPacketSize` and `OnPacketSent` from a file with no `using` for their namespace,
  `SocketConnectors.Connection` from an assembly that must not name it, `PacketSize` on `IPacket`,
  `Dispose` on `ISession`), an `///` block on a **private field** (`Connection._disconnectingState`,
  which renders nowhere by definition), a duplicated `<inheritdoc/>` pair (`Connection.Disconnected`),
  and — worst — a `<summary>` in the core's `TransportTests.cs` describing a test that had been
  **deleted**, left standing directly above a different test's doc comment. All fixed, in both repos.
  **The check, to re-run any time:** build with `/p:GenerateDocumentationFile=true` and grep for
  `warning CS15` excluding `CS1591` (missing-comment noise, which is all `tests/` and is not a
  defect here). Zero is the expected result; it is not a suggestion to turn doc generation on.

## Phase 4 — path walks and the vacuity sweep

- **P1 — walk each path end to end** — `DONE`. What guarantees each one, and which test holds it:
  - **Accept → gate → setup → session → arm → announce.** The gate counts peers *plus* what is queued
    (`_setupChannel.Reader.Count`), so a burst cannot slip six thousand through a limit of five
    thousand; the wiring loop then does wire-pipeline → callbacks → register → session-place → arm in
    that order and only then announces (`DuneServer.SetupPeer`, whose doc now says why that order is
    not stylistic). `ServerWiringTests` holds the order and the "unwired peer reports itself unwired"
    half; `DuneServerTests` holds the gate. A peer that cannot be queued is disposed there rather than
    left unowned.
  - **Receive → re-arm → enqueue → decode → handler.** The re-arm decision is made from the receive
    decline, never from what happens to the enqueue, so a full queue cannot stall the socket; the
    segment has exactly one owner at every step — refused enqueue releases it and reports
    `QueueFull`/`PipelineStopped` from `ReasonForRefusal`, a refused decode is released by the library
    and only *reported* here (`Rejected`, with the library's code travelling with it), a throw
    releases it again which is safe because release is idempotent, and a full processing queue reports
    `QueueFull` with the packet in hand. `DropObservabilityTests`, `CarrierEndToEndTests` and
    `DuneClientPipelineDropTests` hold those four branches, and the soaks check the pool arithmetic at
    the end of every round (`CloseRaceSoakTests.AssertPoolsClean`, including the "a slot listed twice"
    case that a leaked-count check cannot see).
  - **Enqueue send → pump → accept/decline → completion → next.** One send slot, claimed
    `Idle → Loading → InFlight` under `Interlocked`, and whoever holds the claim releases the buffer.
    `ManagedPeerSendOwnershipTests` and `SendDropReportingTests` hold single-flight, the decline path,
    the throwing observer, and the oversized packet; `SendDropWiringTests` holds that the server
    actually subscribes the drop observer it claims to.
  - **Teardown from every entry point.** `Stop` closes the listener first and is terminal; `Dispose`
    and `DisposeAsync` release the same list (`ReleaseOwnedResources`) with every step contained; the
    client claims its two pipelines inside the lock and releases them outside; a pipeline assigned to a
    disposed client is retired on the spot; a peer removed by id is announced exactly once before
    disposal. `CloseRaceSoakTests` (three chaos modes, per-peer report counts equal to per-peer
    establishments, pools clean, no unobserved exceptions) and `DuneClientLifecycleTests` hold it.
  - **Disconnect by FIN / RST / protocol violation.** The classification lives in one place
    (`DuneManagedPeer.ReasonForReceiveFailure`) so both engines tell one story; the fatal class ends
    the peer through the peer manager, the recoverable class re-arms. Held by the core repo's
    `CloseChaosSoakTests`/`SocketFailureClassificationTests` and here by `DuneServerTests` and
    `CloseRaceSoakTests`.
  - **Reconnect racing `Disconnect`/`Dispose`.** The retry's token source is *claimed*
    (`Interlocked.Exchange`) so two settle paths cannot both cancel it; the continuation checks
    `_disposed` and the state, and since S16 the state it checks is published in the same critical
    section as the timer that starts it. `DuneClientReconnectTests` holds the ordering contract, the
    cancel-from-inside-`ConnectFailed` case, and (new) the shrinking-wait cycle.
  - **Session create / move / destroy, from the manager and directly.** One `MovePeerTo` behind both
  names, announcements fired outside the lock, and a `PeerLeft` subscription per session so a peer
    removed straight through `ISession` still leaves the map corrected. `DuneSessionTests` and
    `DuneSessionManagerTests` hold both routes, including the direct-mutation one.
  - **One hole found**, recorded and fixed as **S17** (above). Nothing else on this list was open.
- **P2 — vacuity sweep over the tests** — `DONE`. What was checked, and what came of it:
  - **Bounded waits fail loudly.** Every `WaitFor(...)` helper in the three suites *throws*
    `TimeoutException` with the reason the caller wrote; every `WaitUntil(...)` (the bool-returning
    shape) appears only inside `Assert.True`/`Assert.False` — zero bare calls, so no wait in this repo
    can pass by timing out. Every `await Task.WhenAny(work, Task.Delay(n))` is followed by
    `Assert.True(work.IsCompleted, …)`; the one in the new spin test also asserts
    `IsCompletedSuccessfully`, which is what catches a fault escaping where a finalizer would find it.
  - **A report cannot be satisfied by the wrong path.** Each `PacketDropReason` is produced by at most
    two sites, and those two are always the server side and the client side — which live in different
    test projects, so a test cannot be satisfied across them. `QueueFull` and `PipelineStopped` do
    share `PipelineReports.ReasonForRefusal`, and the two tests that assert them build genuinely
    different states (a queue filled to capacity while its loop is parked inside a decode, versus a
    generation stopped under a late delivery). Error-sink names asserted by tests (`ProcessInbound`,
    `ProcessOutbound`, `ProcessPacket`, `ProcessingLoop`, `ProcessLoop`) each match a name the source
    emits, and L8's loop rename made one test fail on the spot rather than pass quietly — which is the
    proof this check was worth doing rather than asserting.
  - **The soaks prove the churn ran.** `CloseRaceSoakTests.AssertInvariants` demands
    `ServerEstablished.Count > 0`, `establishedAtCensus > 0`, transports present, and per-peer report
    counts *equal* to establishments — so a round where nothing connected, or where a death went
    unannounced, fails rather than reports a clean run. Its unobserved-exception collector is what
    caught S15.
  - **No test asserts the deleted "known gap"** — the phrase survives only in this plan.
  - **A test that could pass both ways was deleted, not kept.** The first version of the S9
    behavioural test (zero-delay retry) passed with the fix AND without it, because an unclamped zero
    delay degenerated into a silently-dropped retry rather than a fast one. Chasing *why* it passed led
    to S16; the test became `ReconnectPolicy_ShrinkingWaits_StillRunToTheCeiling`, which fails the old
    code in two of two runs (stuck in `Reconnecting` to its 30 s timeout) and passes the new in 35 ms.
  - Housekeeping: four empty leftover directories under `tests/DuneServer.Tests/src/`
    (`Integration`, `Peer`, `Pipeline`, `Session`) and an empty `docs/design/` were removed — untracked
    by git, but they told the next reader that structure existed where there was none.

## Decisions — the owner's call, not the pass's

These are choices about what the libraries should *be*, not defects. Each keeps its original wording so
the reasoning that went into it is not lost, with an **Outcome** line saying what was decided and where
it landed. Full prose for reviewing the staged set: `docs/reports/Review-Guide.md` (both repos).

**Before committing anything**

1. **Commit policy.** 128 files are staged across two repos and nothing is committed, on instruction.
   When you want commits, the split that reviews well is three per repo: behaviour fixes, tests,
   documentation. Say the word and I will make them (still no push).
   *Outcome: still open — nothing committed, nothing pushed (core 51 → 52 files, infra 80 → 88).*
2. **`global.json` in core** moved from SDK `8.0.128` to `10.0.400`. `rollForward: latestMajor` was
   already set, so the old pin builds here too — my recommendation is to revert it, because a low pin
   costs this machine nothing and a high one costs every other machine something.
   *Outcome: applied. Reverted to `8.0.128`. Infra has no `global.json` of its own, so this was the only
   pin in either repository.*
3. **The correlation deletion** is in the staged set: `src/DuneApplication/src/RequestResponse/` (11
   files), `DuneCorrelatorManager`, eight test classes, with the design kept as
   `docs/specs/Correlation/`. Confirm deferred-rather-than-abandoned, or say so and I will remove the
   spec too.
   *Outcome: still open.*
4. **`tests/manifest.json`** claimed to be the authoritative test specification while disagreeing with
   the source in 143 places. It is now accurate and `tests/manifest_check.py` enforces it. Keep it as a
   spec you maintain, or delete it and let the tests be the specification — both are honest; a stale
   "authoritative" document is neither.
   *Outcome: kept as a spec, with the checker. Re-synced this turn after the decision 5/6/10 tests moved.*

**API and behaviour vocabulary (each one is a real fork, and each is cheap to change now, expensive
later)**

5. **`BackoffMultiplier` may be below 1**, which makes each wait *shorter* — legal today, clamped to
   [0.1, 10]. Since S16, a wait that underflows to zero can no longer kill the cycle, so the remaining
   question is whether the field should mean "backoff" strictly (clamp to ≥ 1.0) or keep allowing a
   shrinking schedule. Recommendation: clamp to ≥ 1.0; a client that wants fast retries can set a small
   `InitialDelay`, and a policy that accelerates into a wall of connection attempts is not a shape a
   server wants to be on the receiving end of.
   *Outcome: applied — clamped to [1.0, 10]. Two more holes in the same field closed on the way: `Math.Clamp`
   hands a NaN straight back and a NaN wait outruns every comparison the delay math makes (it now reads as
   "not given" → 2.0), and a legal-but-enormous `MaxDelay` could produce a tick count too large for a
   `TimeSpan`, which threw `OverflowException` out of a connection's failure path (now compared in double
   space before the cast). `ReconnectPolicyTests.Constructor_ClampsBackoffMultiplierLow` expects 1.0, and
   `Constructor_NaNBackoffMultiplier_UsesTheDefault` plus
   `Constructor_InfiniteBackoffMultiplier_LandsOnTheEndOfTheRange` cover the rest.*
6. **Retry jitter.** There is none. With the same policy, every client of a restarting server retries in
   lockstep — which is the failure mode this library's scale target makes interesting. Recommendation:
   add a `Jitter` (0.0–1.0, default 0.0 so nothing changes unless asked) applied to the computed wait.
   Not done here because it is a new public field, not a fix.
   *Outcome: applied. `ReconnectPolicy.Jitter`, default 0.0, clamped [0, 1], drawn symmetrically around the
   computed wait and capped AFTER the draw so no band can lift a wait past `MaxDelay`. The draw is a CAS'd
   xorshift64 (`DuneClient.NextJitterUnit`): netstandard2.1 has no `Random.Shared` and a plain `Random` is
   documented unsafe to share, so it is one word of state, no lock and no allocation. The first version
   narrowed its 53-bit output through an `int`, which made half the draws negative — the range assertion in
   `NextJitterUnit_UnderConcurrency_IsInRangeVariesAndNeverWedges` is what said so, and it is the reason the
   test is written as a range-and-spread check rather than a call to the arithmetic it came from.
   `CalculateReconnectDelay_FullJitter_StaysInsideTheCeilingAndActuallyVaries` pins the cap-after-draw order
   on the case that separates the two orders (a computed wait four times the ceiling).*
7. **The floor on a computed wait** is currently the smallest positive `TimeSpan`, which honours the
   documented "delays are positive" rule without inventing a number. If you would rather guarantee a
   practical floor (10 ms, 100 ms), say which: it is one line in `CalculateReconnectDelay` plus its test.
   *Outcome: kept as is, and the comment about what the floor buys was wrong and is now correct. Rounding up
   to 1 ms would not have been a guarantee either — `Task.Delay` answers a one-tick `TimeSpan` with an
   already-completed task too, because the due time is measured in whole milliseconds. What the floor is for
   is the three values that cost something (negative throws, infinite casts to a negative, NaN outruns both
   comparisons), and what makes an inline retry safe is the S16 ordering, not the number. Spec invariant 14
   now says it that way, and `CalculateReconnectDelay_EveryDegenerateProduct_StillReturnsAPositiveWait`
   walks the edges.*
8. **Assigning a pipeline to a disposed client** retires the engine quietly and stores nothing. The
   alternative is `ObjectDisposedException`, which is the more common BCL convention. I chose silence
   because the callers that hit it are teardown races the caller cannot order, and a throw there
   disguises a normal event as a bug. Your style call.
   *Outcome: unchanged (silence), as recommended. `Pipeline_AssignedAfterDispose_IsRetiredNotWired` pins it.*
9. **Error reporting has one sink per pipeline** (`DuneServerPipeline.ErrorSink`,
   `DuneClientPipeline.ErrorSink`), and both engines route their teardown failures to the pipeline they
   own rather than exposing a second sink of their own. That keeps one thing to wire. The alternative is
   a façade `ErrorSink` on `DuneServer`/`DuneClient` for discoverability. Recommendation: keep as is and
   say so in the README; a second sink is a second thing that goes unwired.
   *Outcome: applied — kept, and documented in the README's new **Observability** section: one `ErrorSink`
   and one `PacketDropped` per pipeline, why there is no per-connection subscription, and the honest cost of
   swallowing a faulting handler (a broken handler fails silently, so the sinks are wired in tests first).
   The README also had a dead link to the deleted `Structure-Report.md`; the report links are current now.*
10. **`DuneServer.ShutdownWaitHandle`** is `protected` and reading it forces a kernel wait handle into
    existence (documented, with the warning about reading it per frame). The modern shape is
    `WaitForShutdownAsync(CancellationToken)`, which allocates nothing and composes. Recommendation: add
    the async form and keep the handle for one release, or drop the handle outright — it is protected
    surface, so removing it is an API break, and API breaks are allowed here.
    *Outcome: applied — the handle is gone outright, one release is worth nothing on protected surface in a
    library nothing has shipped against. `WaitForShutdownAsync(CancellationToken)` waits through two
    registrations that are released when the WAIT ends (not when the server is disposed), completes
    immediately for a server that already stopped or was disposed, and treats the caller's token as
    "abandon the wait", never as "stop the server". Two things the first draft got wrong and the tests
    caught: `CancellationTokenSource.Token` THROWS once the source is disposed (so the signal is read
    through `ShutdownSignal`, which answers "it came down"), and this library targets netstandard2.1, which
    has neither `Task.WaitAsync` nor `static` lambdas — hence the explicit caller-token registration.
    `ShutdownWaitHandle_SignalsOnStop` is replaced by three tests: completes on stop, immediate after
    stop/dispose, and caller-token-gone leaves the server running.*

**Capacity and roadmap — the open questions a "millions of connections" library still owes**

11. **Nobody has measured it.** `docs/Roadmap.md` targets 100,000+ loopback connections and the number
    that falls out — per-connection footprint, the 256-byte × 32 slot pool defaults, the 1,024-stage
    queues — is the number those defaults should be chosen against. Recommendation: build the harness
    next (a measuring method is documented in the core spec; the infra side needs the real one). It is
    the largest remaining unknown in both libraries, and it is a day of compute, so it is your call
    rather than a side quest.
    *Outcome: DONE. `bench/DuneScaleBench` (in the solution) + `bench/run_scale.py` (samples from
    outside the measured processes, and brakes on `MemAvailable`), results in
    `docs/reports/Scale-Measurement.md`. 100 000 connections: 6.29 s to establish (15 898/s), connect
    p50 0.51 ms / p99 31.5 ms, 19.8 KiB per connection, 0 drops / 0 pipeline errors / 0 accept
    failures / 0 retransmissions, 41 threads peak. It found a real defect on the way — `DuneServer`
    hard-wired the accept backlog at 128 — now fixed, measured (9.61 s → 1.60 s ramp, p99 1081 ms →
    37.8 ms, 3629 retransmits → 0) and covered by five tests. It also left three capacity questions
    that are the owner's, not the pass's, added as decisions 14–16 below.*
12. **The demo project** stays out of scope by your instruction. For the record: nothing in it uses the
    one API this pass removed (`DunePeerManager.RemovePeer`), and its `ReconnectPolicy` construction is
    still valid, so it is not the reason anything fails. Decide eventually: repair it, or delete it so
    the next reader does not wonder whether it is load-bearing.
   *Outcome: still open, still untouched. Note that `ReconnectPolicy`'s constructor gained an optional
   `jitter` parameter, which a positional call cannot break; the demo compiles against neither solution.*
13. **Suite cost.** The three infra suites run in about 25 s; the soaks take most of it and already
    accept an environment override for their round counts. If CI needs to be quicker, use that knob
    rather than deleting coverage — the soaks are what found S15 and the unobserved-exception class.
   *Outcome: still open. The suites are 281 tests now (54 + 72 + 155) and still about 22 s.*

14. **`TransportOptions.SegmentCount` default (32)** is over half of a connection's cost:
    `SegmentCount × SegmentSize × 2 directions × 2 endpoints` = 32 KiB of the 56.8 KiB measured per
    connection at defaults. `8` costs 24 KiB/conn less and takes 100 000 connections from ~6 GiB to
    ~3 GiB, at the price of 8 packets in flight per direction instead of 32. Whether the default
    should stay generous (a game server that streams) or get leaner (a server whose connections idle)
    is a product call about who this library is for. Recommendation: keep 32 for now, say in the spec
    that it is the footprint dial with the measured numbers next to it, and revisit when the phase
    that targets "millions" starts — the wrong time to change a default is while nobody is measuring.
15. **~22 KiB per connection of objects** is the part the sizing knob cannot reach, and at a million
    connections it is ~22 GiB before a single buffer: `DuneClient` + pipeline + transport + peer +
    managed peer on one side, peer + managed peer (with its 64-slot send queue) + pipeline
    bookkeeping on the other. Meeting the stated target on one machine is a redesign of those sets,
    not a tuning of defaults. Recommendation: make it an explicit Phase 3 exit criterion with 22 KiB
    as the number to beat, so the ECS rebuild inherits a budget instead of an aspiration.
16. **A client cannot see the server's drops.** At 100 000 connections one burst had 2 000 pings
    refused by a bounded queue on the server; the server reported all 2 000 through its
    `PacketDropped`, and the client waited out its timeout knowing nothing, because a server-side drop
    has no client-visible counterpart. That is correct layering (the server's queue is the server's
    business) and it is also the one place in the load path where "nothing happened" and "2 000
    packets were refused" look identical to the sender. Recommendation: leave the layering alone and
    put it in the Roadmap as a Phase 4 (multi-node) design question — a fleet that cannot tell its
    peers "I am refusing you" cannot shed load cooperatively.

## Ledger (append one entry per finished item, same turn)

- 2026-12-19 — plan written after reading all 21 `src/` files end to end. Nothing changed yet.
  Baseline re-measured before starting: 0 warnings / 0 errors, 261 infra tests green (47 + 65 + 149).
- 2026-12-19 — **Phase 1 (L1–L8) done**, plus two items the work itself produced (S14, S15).
  L1–L7 are the file-local cleanups as written. L8 restructured five channel loops: the wait is
  guarded apart from the work, per-item faults are reported with their peer id and the queue keeps
  being consumed, and a fault in the wait ends the loop after its drain. The first version let such a
  fault fault the loop task; the close-chaos soak failed 3 of 3 rounds with `unobserved task
  exception(s) … closed with a fault`, which is the leak S15 records — the soak caught a real defect in
  my own change rather than my asserting it away, which is what it is for. The containment went into
  the three places that start loops (S15), the queue-close throw became `TryComplete` (S14), and
  `ProcessingStageTests` gained `RunLoop_QueueCompletedWithAFault_ExitsRatherThanReportForever`
  (exit + completed-not-faulted + exactly one report) and now also asserts the peer ids that travel
  with per-packet reports, which the old test let stay `Guid.Empty`.
  Verified: `-t:Rebuild` 0 warnings / 0 errors; 47 + 65 + 150 = 262 green, twice, soak included.
  Staged; nothing committed.

- 2026-12-19 — **Phase 2 done (S1–S13 as planned, S14–S16 as found).** The plan's own numbers moved
  from 262 to 269 tests: eight new tests, one replaced (the zero-delay retry test that passed with and
  without the fix — a test that can pass while the thing it names is broken is a finding, so it became
  the shrinking-waits test that does discriminate).
  Verified by reverting each fix and watching its test fail: S3 (`Assert.Same` fails, the pipeline kept
  the second listener), S4 (`SemaphoreFullException` in 4 of 4 runs, in the very first round), S8
  (3 sends where 2 belong, i.e. one completion pumping two packets), S9 normalisation (an unclamped
  `MaxAttempts = 0` stored as 0), S10 (a live pipeline parked on a disposed client), S16 (a client stuck
  in `Reconnecting` for 30 s instead of `FailedMaxRetries` in 35 ms). S2 is a property that now reads
  the manager instead of a cached field, mechanically incapable of passing the old way.
  Two of the three S9 findings were not on the plan: `HandleConnectFailure` published the retry timer
  before the state that authorises it (S16), and a `BackoffMultiplier` below 1 turns "backoff" into a
  countdown to a zero wait. Both are silent-death bugs in the reconnect path, which is the one path an
  application only discovers is broken at 3 a.m.
  Suite: 48 + 68 + 153 = 269 green, `-t:Rebuild` 0 warnings / 0 errors. Staged; nothing committed.

- 2026-12-19 — **Phase 3 done (D1, D2, D3, plus D4 which the work produced).** Every class named in
  D1 has a summary that says what the type owns, who owns it and what its teardown means; every
  member D2 listed has one; the specs say what the code now does.
  The finding worth keeping is D4: with no doc generation anywhere in either repo, an XML comment can
  be malformed, can reference a member that does not exist, or can describe a test that was deleted,
  and the build stays silent. Seven such defects were found and fixed — and the check that finds them
  (`/p:GenerateDocumentationFile=true`, grep `CS15` minus `CS1591`) is recorded in this file so the
  next pass does not have to rediscover it. Two of the seven were in files this pass had edited, so
  the reading was not a sweep for old rot: writing docs into this repo is what exposed that nothing
  checks them.
  Behaviour is unchanged by this phase (documentation and one `Uptime`-doc decision, no code path),
  so the suite count stands at 269 (48 + 68 + 153) with 0 warnings / 0 errors; core re-verified after
  its doc fixes. Staged; nothing committed.

- 2026-12-19 — **Phase 4 done: P1 path walks and P2 vacuity sweep. The plan is now closed — every
  item is DONE, none CLOSED-unfixed.**
  P1 found one real hole (S17: a disposed peer could take new send hooks, and reported itself "wired"
  after its teardown had detached them) and confirmed the other seven paths hold, each with the test
  that holds it recorded above. P2's sweep found nothing that could pass falsely — with one exception
  worth keeping as the reason the sweep exists at all: the first S9 behavioural test passed both with
  and without the fix, and the reason it passed was a *different, undiscovered bug* (a zero-delay
  retry ran its continuation inline and dropped the cycle). Deleting the false test is what turned up
  S16. A test that cannot fail is not a neutral thing; it is where the next finding hides.
  Final state: 0 warnings / 0 errors on `-t:Rebuild`; 269 + the S17 test = **270 infra tests green**
  (49 / 68 / 153); core re-verified at 307 (150 + 75 + 82) after its documentation fixes, behaviour
  unchanged there. Both repos staged; nothing committed, nothing pushed.

- 2026-12-19 — **Open decisions applied (2, 5, 6, 7, 8, 9, 10), 11 built and run.** `global.json`
  back to `8.0.128` (infra has no pin of its own). `BackoffMultiplier` floored at 1.0 — below it the
  waits shrank and then underflowed to back-to-back retries, which is the hammering the policy exists
  to stop — with NaN normalised (Math.Clamp hands it straight back, and a NaN wait outruns every
  comparison the delay math makes) and the tick product compared in double space so an enormous
  `MaxDelay` cannot throw `OverflowException` out of a connection's failure path. New
  `ReconnectPolicy.Jitter` (default 0.0) drawn symmetrically and capped AFTER the draw; the draw is a
  CAS'd xorshift64 because netstandard2.1 has no `Random.Shared` and a shared `Random` is documented
  unsafe — **and the first version narrowed its 53-bit output through an `int`, which made half the
  draws negative; the range assertion in
  `NextJitterUnit_UnderConcurrency_IsInRangeVariesAndNeverWedges` is what said so.**
  `DuneServer.ShutdownWaitHandle` replaced by `WaitForShutdownAsync(CancellationToken)` (no kernel
  handle, no parked thread, caller's token abandons the WAIT not the server; two things the tests
  caught before they were green: `CancellationTokenSource.Token` throws once the source is disposed,
  and netstandard2.1 has neither `Task.WaitAsync` nor `static` lambdas). The sub-millisecond-retry
  test was retargeted off the now-unreachable multiplier and re-verified against the S16 ordering
  reverted: it fails stuck in `Reconnecting`, passes with the fix. README gained the Observability
  section (decision 9) and lost a dead link.
- 2026-12-19 — **Scale measurement (decision 11) DONE.** `bench/DuneScaleBench` +
  `bench/run_scale.py`, results in `docs/reports/Scale-Measurement.md`. 100 000 loopback connections:
  6.29 s / 15 898 per second, p50 0.51 ms / p99 31.5 ms, 19.8 KiB per connection, 41 threads peak,
  0 drops / 0 pipeline errors / 0 accept failures / 0 retransmissions, 2 fds per connection, teardown
  back to 217 MiB per client. Defaults (256×32) measured at 50 000: 56.8 KiB per connection, 2 865 MiB
  peak — so the default ceiling on a 15 GiB laptop is ~50 000, not the library refusing.
  **Found and fixed one real defect:** `DuneServer` had no way to set the accept backlog and inherited
  the connector's 128. Measured at 20 000 connections: 128 → 9.61 s ramp, p99 1081 ms, 3629 TCP
  segments retransmitted; 1024 → 1.65 s, 54.6 ms, 0; 2048 → 1.60 s, 37.8 ms, 0. Default is now
  `DefaultListenBacklog = 2048`, a constructor argument, reported by `ListenBacklog`, five tests
  including one that reaches the connector by reflection because "the property says 2048" is not
  evidence that anyone was told. Three new owner decisions (14–16) came out of the numbers.
- 2026-12-19 — **Two measurement bugs, both in the direction that fabricates a problem, recorded in
  the report's corrections section.** (a) The traffic batch snapshotted its answer counter AFTER the
  send loop, so answers arriving during the send counted as already-done and every batch burned its
  10-second timeout: the first draft of the report said ~400 messages/second and a 757 ms p99 where
  the truth is ~50 000 messages/second and a p99 of tens of milliseconds. (b) One extra closing brace
  made every latency record unparseable, and the driver had been turning unreadable lines into
  missing numbers silently; it now counts and prints them. Also fixed: a `Threads:` regex that never
  matched (no ` kB` unit, so it reported zero threads) and `/proc/net/sockstat`'s non-existent
  `established` field (now `Tcp: CurrEstab` from `/proc/net/snmp`, because a field that is not there
  reads as zero and zero looks like a measurement).
- 2026-12-19 — **`dotnet sln add` silently deleted two test projects** from this solution — their
  GUIDs contain non-hex characters — leaving a solution that warned `MSB4121 … configuration was not
  specified` and where `dotnet test` reported one passing suite while the other two had not been
  built. Hand-edited the solution instead (bench project added, both test projects back). Suite total
  after all of this: **286 green (54 + 72 + 160), 0 warnings, 0 errors on `-t:Rebuild`**;
  `manifest_check.py` 0 mismatches; XML-doc validation clean on all three libraries. Core untouched
  this turn except `global.json`. Staged; nothing committed; nothing pushed.
