# Review guide — the staged set (both repos)

Nothing here is committed. The staged set is the deliverable: **186 files in this repo, 51 in
`DuneNetworking`** — and of the 186, **91 are measurement data** under `bench/out/` (12 named runs, listed
and explained in `bench/out/README.md`, 1.4 MB total) while the other 95 are the code, tests, harness and
documentation a review actually reads. Filter with `git diff --cached --stat -- bench ':!bench/out'` to see
the harness itself. This file is the reading order and the "look here specifically" list; the record of
*what* changed and *why* is `docs/reports/Cleanup-Plan.md` (this repo) and
`../../DuneNetworking/docs/reports/Hardening-Plan.md` (core).

## Re-verify in one block

- `export DOTNET_ROLL_FORWARD=LatestMajor` then `ulimit -c 0` — the second on its **own** line;
  `ulimit -c 0 dotnet test …` runs zero tests and looks green.
- `dotnet build DuneNetworkingApplicationInfrastructure.sln -t:Rebuild --nologo -v m` → expect **0
  warnings / 0 errors**. An incremental build reports 0 falsely.
- `dotnet test DuneNetworkingApplicationInfrastructure.sln --no-build --nologo` → **286 green**
  (54 / 72 / 160).
- **Expect three `Passed!` lines, one per suite.** Fewer than three means the solution file lost a
  project, not that the tests are quick: `dotnet sln add` silently *deletes* projects whose GUIDs are not
  valid hex, which is the case for two of this solution's test projects, and the build that follows
  warns `MSB4121 … configuration was not specified` while `dotnet test` cheerfully reports the one suite
  it still has. The solution is hand-edited in the staged set for that reason.
- `python3 tests/manifest_check.py` → **0 mismatches** between `tests/manifest.json` and the tests that
  actually exist.
- Optional, and the one nothing else catches:
  `dotnet build <solution> -t:Rebuild /p:GenerateDocumentationFile=true 2>&1 | grep 'warning CS15' | grep -v CS1591`
  → expect nothing. Neither repo turns documentation generation on, so this is the only thing that ever
  parses an XML comment here.
- Core repo: same two commands, **307 green** (150 + 75 + 82), then `graphify update .`.

## Read these first — behaviour changed here

- `src/DuneServer/src/DuneServer.cs` (again, two more changes) — `listenBacklog` is now a constructor
  argument passed to the connector that calls `Listen()`, with `DefaultListenBacklog = 2048` and a
  read-only `ListenBacklog`; and `ShutdownWaitHandle` is **gone**, replaced by
  `WaitForShutdownAsync(CancellationToken)`. The backlog number is not a preference: see
  `docs/reports/Scale-Measurement.md` for 9.61 s vs 1.60 s and 3629 retransmitted segments vs 0.
- `src/DuneApplication/src/Peer/Data/ReconnectPolicy.cs` — `BackoffMultiplier` is clamped to **[1.0, 10]**
  (it was [0.1, 10]: a multiplier below 1 shrank the waits and then underflowed them into back-to-back
  retries), NaN and Infinity are normalised instead of reaching the timer, and there is a new `Jitter`
  field (default 0.0 = no behaviour change unless asked).
- `src/DuneClient/src/DuneClient.cs` — the jitter draw (`NextJitterUnit`, a CAS'd xorshift64 because
  netstandard2.1 has no `Random.Shared`), the delay cap applied **after** the draw, and a comment
  correction: the wait floor does not prevent an inline continuation (a one-tick `TimeSpan` still arms a
  zero-millisecond timer) — the S16 ordering is what makes an inline retry safe, and the invariant says
  so now.

- `src/DuneServer/src/DuneServer.cs` — `MaxPeers` now reads through to the peer manager (it can report
  a different number than the constructor was given, which is the point); `StartPipeline` claims with an
  interlocked exchange instead of testing a field; `Dispose` waits on the wiring loop inside a guard and
  then runs the same `ReleaseOwnedResources` list the async path runs, every step contained.
- `src/DuneServer/src/DuneServerPipeline.cs` — the four loops start through `StartLoop`, which reports
  anything that escapes and lets the task end **completed**; `Stop()` uses `TryComplete`; a second
  `Start` is refused before it writes anything; `ArmAccept` tolerates an already-granted permission.
- `src/DuneServer/src/Stages/*.cs` — every loop splits the wait from the work: an ended wait leaves
  quietly, a per-item fault is reported with its peer and the queue keeps being consumed, anything else
  unwinds to the funnel. The report names are the contract the tests assert.
- `src/DuneClient/src/DuneClient.cs` — the biggest single change: `ReconnectPolicy` is stored behind the
  lock and normalised on write; one snapshot per retry decision; the retry state is published in the
  same critical section as the timer that acts on it (this is **S16** — without it a short-enough wait
  ended the reconnect cycle silently); `CalculateReconnectDelay` never returns zero; teardown claims
  both pipelines inside the lock and releases them outside; a pipeline assigned after disposal is
  disposed and refused; the bare `catch { }` blocks report instead.
- `src/DuneApplication/src/Peer/DuneManagedPeer.cs` — send completions hooked at most once, refused
  after disposal, and the wiring claim retired by `Dispose` (**S8**, **S17**).
- `src/DuneServer/src/DunePeerManager.cs` — `RemovePeer(IManagedPeer, …)` is **gone** (public on the
  concrete class, never on `IPeerManager`); one door, `DisconnectPeer(Guid, …)`.

## Read these second — documentation only

No behaviour: `ConnectionState.cs`, `DisconnectReason.cs`, `ReconnectPolicy.cs`, `PacketDropInfo.cs`,
`IManagedPeer.cs`, `IConnectionManager.cs`, `IPeerManager.cs`, `ISession.cs`, `ISessionManager.cs`,
`DuneSession.cs`, `DuneSessionManager.cs`, `DuneClientPipeline.cs`. What to check is whether the prose
says what you mean — the class summaries make ownership and teardown claims, and a claim that stops
being true is worse than none.

## Tests

- **New in this pass** (each was confirmed to fail with its fix reverted):
  `ProcessingStageTests.RunLoop_QueueCompletedWithAFault_ExitsRatherThanReportForever`,
  `DuneServerPipelineTests.Start_WhenAlreadyStarted_LeavesTheFirstListenerInPlace`,
  `DuneServerPipelineTests.ArmAccept_GrantedFromSeveralThreads_NeverThrows_AndGrantsOne`,
  `DuneServerTests.MaxPeers_ReportsWhatTheGateIsApplying`,
  `DuneManagedPeerTests.ConfigurePipeline_Twice_CompletionsPumpTheQueueOnce`,
  `DuneManagedPeerTests.ConfigurePipeline_AfterDispose_TakesNoHooksAndClaimsNone`,
  `DuneClientReconnectTests.ReconnectPolicy_AssignedUnclamped_IsStoredClamped`,
  `DuneClientReconnectTests.ReconnectPolicy_SubMillisecondWaits_StillRunToTheCeiling`
  (retargeted from `…_ShrinkingWaits_…` when the multiplier was floored at 1.0 — re-verified the same
  way: with the S16 publication order reverted it fails, stuck in `Reconnecting`),
  `DuneClientLifecycleTests.Pipeline_AssignedAfterDispose_IsRetiredAndNeverStored`.
- **New after the scale pass** (286 tests total now, up from 270):
  `ListenBacklogTests` (5 — including the one that reads the connector's field by reflection, because
  `ListenBacklog` reporting 2048 would still pass if nobody had been told),
  `DuneServerTests.WaitForShutdownAsync_*` (3, replacing `ShutdownWaitHandle_SignalsOnStop`: completes on
  stop, immediate after stop/dispose, caller's token abandons the wait without stopping the server),
  `ReconnectPolicyTests.Constructor_{NaNBackoffMultiplier_UsesTheDefault,
  InfiniteBackoffMultiplier_LandsOnTheEndOfTheRange, ClampsJitterToItsRange, NaNJitter_ScattersNothing,
  JitterDefaultsToNoScatter}`,
  `DuneClientReconnectTests.CalculateReconnectDelay_{NoJitter_FollowsTheCurveAndStopsAtTheCeiling,
  FullJitter_StaysInsideTheCeilingAndActuallyVaries, EveryDegenerateProduct_StillReturnsAPositiveWait}`
  and `NextJitterUnit_UnderConcurrency_IsInRangeVariesAndNeverWedges` — the last of which is what caught
  the `(int)` narrowing that made half the jitter draws negative.
- **Renamed, not rewritten**: `DunePeerManagerTests.RemovePeer_*` → `DisconnectPeer_*`, same assertions.
- **Strengthened**: `RunLoop_HandlerFaults_LogsAndKeepsConsuming` now asserts the peer ids that travel
  with a report (they used to be allowed to arrive as `Guid.Empty`).
- `tests/manifest.json` was resynchronised: it claimed authority over the test set while disagreeing
  with the source in **143 places**, including ten classes whose feature was deleted. `--write` keeps
  hand-written prose and derives the rest; the checker is now in the repo so it cannot rot quietly.

## The scale harness — new, and the source of every number in the new report

- `bench/DuneScaleBench/` (in the solution) and `bench/run_scale.py`. Read `run_scale.py`'s module
  docstring first: it explains why the driver samples `/proc` from outside the measured processes and why
  the ramp is batched.
- `docs/reports/Scale-Measurement.md` is the write-up; `bench/out/README.md` maps each cited number to the
  run directory it came from. **The report's last section lists four bugs the measurement found in
  itself** — including one that made round trips look 10 000× slower than they are — kept in deliberately,
  because a scale report whose numbers moved for harness reasons and says nothing about it is not
  reviewable.

## Deletions in the staged set — confirm these are intended

- The whole of `src/DuneApplication/src/RequestResponse/` (11 files) plus `DuneCorrelatorManager` and
  eight correlation test classes: request/response correlation is deferred, and its spec moved to
  `docs/specs/Correlation/`. Nothing in either solution referenced it.
- `docs/reports/Structure-Report.md`, superseded by `Cleanup-Plan.md`.

## The core repo (`../DuneNetworking`)

- `src/DuneTransport/src/Transport/Transport.cs` is the large one (~1,000 added lines): the operation
  slot state machine, continuous receive mode, the close protocol. Then `Peer.cs`
  (`DecryptAndDeserialize`, length bound before decrypt), the connector `Try*` conversions, and
  `IPacketEncryptor.Encrypt/Decrypt` returning `bool`.
- `global.json` was changed from SDK `8.0.128` to `10.0.400`. `rollForward: latestMajor` was already
  set, so the old pin would still build here — see the decisions list.
