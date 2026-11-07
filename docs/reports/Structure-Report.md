# DuneNetworkingApplicationInfrastructure — Verified Structure & Known Issues

> Created 2026-11-04. Pass 1: full read of all 31 source files plus the test inventory. Pass 2: an
> independent re-read that checked every claim against the file bytes — all structural claims
> confirmed, corrections folded in (see §8).
>
> How to read this: sections 1–6 describe the **as-built structure** (read as the intended design,
> since behavior is not yet trusted). Section 7 is the verified gap list. The functional spec
> (next deliverable) states the *target* design; the delta between the two is the work list.

## 1. What this library is

A multithreaded application-infrastructure backend built on DuneNetworking. The consuming app
implements the packet types with its logic in the packet execution delegate, registers them in a
packet registry, and starts the server (and/or client), which runs the send/receive pipeline. The
library owns connection lifecycle, the pipeline, request/response correlation, and packet-drop
observability; the app owns packet semantics.

## 2. Solution layout

| Project        | Target         | Depends on                          | Role |
| -------------- | -------------- | ----------------------------------- | ---- |
| `DuneApplication` | netstandard2.1 | DuneNetworking (presentation layer), `System.Threading.Channels` 6.0 | Shared engine: managed peer, correlation engine, session interfaces, drop types. No pipeline here. |
| `DuneServer`   | netstandard2.1 | `DuneApplication`, DuneNetworking   | Server-side composition root (subclassable) + 3-stage pipeline. |
| `DuneClient`   | netstandard2.1 | `DuneApplication`, DuneNetworking   | Client-side composition root + per-connection-generation pipeline. |
| 3 test projects | net8.0        | matching layer                      | 278 test methods across 26 files (unit, race, integration). |

## 3. Type catalog

### 3.1 DuneApplication

- `ConnectionState` (enum): Disconnected, Connecting, Connected, Reconnecting, FailedInitial, FailedMaxRetries — the client-side connection lifecycle.
- `ReconnectPolicy` (struct): enabled flag, max attempts, initial/max delay, backoff multiplier; constructor clamps (attempts < 1 → 1; zero/negative delays → 1 s / 30 s defaults; multiplier clamped 0.1–10).
- `DisconnectReason` (enum): None, ServerShutdown, Kick, Timeout, AuthenticationFailed, RemoteDisconnect.
- `IManagedPeer` (public, IDisposable): peer identity + `IPeer`, IsConnected, ConnectedAt, Uptime, reason; `DisconnectAsync(reason)`; C# 8 default-interface methods `EnqueueSend` / `ArmReceive` / `ConfigurePipeline` with no-op bodies (the send-pump contract).
- `IPeerManager`, `IConnectionManager` (public interfaces).
- `DuneManagedPeer` (public): the per-connection engine. Wraps `IPeer`; a 64-slot bounded
  `Channel<OutboundSendItem>` send queue; a 4-state send state machine (Idle / InFlight / Retrying /
  Dead) driven by compare-and-swap (CAS) on an int; transient send failures (SendAlreadyPending,
  PoolExhausted) retried up to 8 times with a 2 ms backoff (a mutable internal static shared by
  every peer); `ArmReceive` offloads `transport.ReceiveAsync()` into a `Task.Run`;
  `IsRecoverableReceiveError` = PoolExhausted / ReceiveAlreadyPending; `Dispose` drains the queue
  and releases the retry-held segment; uses `Segment.SegmentIndex == 0` as the "no item" sentinel.
- `PacketDropInfo` (struct) + `PacketDropDirection` / `PacketDropReason` (QueueFull, PipelineStopped, PeerUnavailable, SerializeFailed, DecryptFailed).
- `CorrelationIdGenerator` (internal): sequential integer IDs with wrap-around.
- `ICorrelatedPacket` (public: `int CorrelationId`); `ICorrelationStrategy` / `CorrelationStrategy` (default: sequential).
- `CorrelatedPacketBase` (public abstract, extends `IPacket`): carries Segment/PacketSize, abstract `PacketId`, 4-byte little-endian correlation-ID write/read helpers.
- `CorrelationRequest` (struct snapshot); `CorrelationResult<T>` (struct: success/failure + elapsed time); `CorrelationFailureReason` (7): Timeout, ConnectionLost, SerializationError, Mismatch, Cancelled, SendDropped, ReceiveDropped.
- `IRequestCorrelator` (public) / `RequestCorrelator` (public): `ConcurrentDictionary` pending table; `ExternalSendCallback` hook so sending can be routed through the pipeline; typed-mismatch detection; every failure path names a reason; the ~100 ms timeout sweep is caller-driven.
- `ISession`, `ISessionManager` (interfaces only; the concrete implementations live in DuneServer).

### 3.2 DuneServer

- `DuneServer` (public, IAsyncDisposable, subclassable): the composition root. Owns DuneNetworking's `PeerServer`, `DunePeerManager`, `DuneSessionManager`, a default session, the `DuneServerPipeline`, a 1,024-slot setup channel + setup task, and MaxPeers. Constructors: a public no-arg one (creates an empty registry — issue A1) and a protected `(PacketRegistry, Func<IPacketEncryptor>?, int maxPeers)`. `HandlePacket(Guid, IPacket)` (protected virtual, default false) is the global intercept; `EnqueueResponse(Guid, IPacket)` sends out; `StartListening` / `StopListening` / `StartPipeline` (once-only) / `Stop`; sync `Dispose` + `DisposeAsync(reason)`.
- `DuneServerPipeline` (public partial, IDisposable): three 1,024-slot bounded channels — deserialize `(Guid, Segment)`, process `(Guid, IPacket, Action<IPacket>)`, serialize `(Guid, IPacket)`; four pipeline tasks (connection, inbound, outbound, processing); an accept semaphore; a `PacketDropped` event; an `ErrorSink`.
- The stages (nested static classes):
  - `ConnectionStage` (private static): the accept pump — semaphore-wait → `AcceptConnection()`, exponential backoff 10 → 1,000 ms on failure, re-released by peer-connected/accept-failed events.
  - `ProcessingStage` (internal static): routes each packet — app `HandlePacket` first, then the correlator, then the per-type registry handler; also runs the ~100 ms correlation timeout sweep.
  - `SerializationStage` (internal static): InboundLoop (decrypt → process channel; failures fail the correlated request with a named reason) and OutboundLoop (serialize → the managed peer's 64-slot queue).
- `DunePeerManager` (public sealed): `ConcurrentDictionary` of peers; `AddPeer` (no event), `RemovePeer` / `DisconnectPeer` (event, then dispose), `DisconnectAll`, predicate finds.
- `DuneCorrelatorManager` (internal): per-peer correlator cache; `WirePeer` (configures the pipeline with the shutdown token); `GetOrCreateCorrelator` (sets `ExternalSendCallback` → `EnqueueSerialize`); `SweepTimeouts`; `RemoveCorrelator` (OnConnectionLost, then dispose); `CleanupAll`.
- `DuneSession` / `DuneSessionManager` (public sealed): peer grouping with join/leave/moved/destroy events; move logic under a lock.

### 3.3 DuneClient

- `DuneClient` (public, IConnectionManager + IDisposable + IAsyncDisposable): owns DuneNetworking's `PeerClient`; a lock-guarded `ConnectionState` machine; reconnect with exponential backoff via `Task.Delay` continuations (per `ReconnectPolicy`); per generation creates a `DuneManagedPeer` + `RequestCorrelator` (sends routed through the managed peer's outbound queue); the `Pipeline` property carries the **deferred retirement** of the serving pipeline (generation binding: a mid-generation reassignment retires the old pipeline only at generation end).
- `DuneClientPipeline` (public sealed): the reusable per-generation engine. `Start(managedPeer)` is re-entrant: clears the stop flag, detaches the old transport, completes the channel exactly once, cancels (never disposes) the old cancellation token source (CTS), allocates a fresh 1,024-slot segment channel, `ConfigurePipeline`, arms receive, and spawns a `ProcessLoop` bound by value to this generation. `ProcessLoop`: `WhenAny(read, 100 ms)` → drain → `DecryptAndDeserialize` → `PacketHandler` (the app's per-packet delegate); invokes the `TimeoutSweep` hook on cadence; drains in `finally`. `OnPacketReceived` re-arms, then enqueues; a full queue releases the segment and fires the drop event.

## 4. Intended flows

### 4.1 Server

1. **Accept pump** (dedicated task) waits on the accept semaphore → `AcceptConnection()`; exponential backoff 10 → 1,000 ms on accept failure.
2. **Connection established** (completion thread): max-peers gate (current peers + queued setup items ≥ MaxPeers → dispose and reject); wrap in a `DuneManagedPeer`; enqueue on the setup channel — or, if the pipeline hasn't started, set up synchronously (the racy fallback, issue B1).
3. **Setup** (setup task): wire the correlator, wire the transport callbacks, register in the peer manager and the default session, create the per-connection correlator, arm the first receive, fire `PeerConnected` (guarded).
4. **Inbound**: each transport completion (thread-pool thread) immediately re-arms the receive and enqueues the segment; the inbound task decrypts and hands the packet to the process channel.
5. **Processing**: routes each packet (app intercept → correlator → per-type handler); runs the correlation timeout sweep every ~100 ms.
6. **Outbound**: `EnqueueResponse` or the correlator's send callback → serialize task → the peer's 64-slot queue → the per-connection send state machine → `peer.Send`.

Threading: five `Task.Run` loops total (accept pump, setup, inbound, processing, outbound); no dedicated OS threads; DuneNetworking's completions arrive on thread-pool threads.

### 4.2 Client

1. `Connect` → DuneNetworking connector callback → under the lock: create the managed peer + per-connection correlator, start the pipeline (claims the serving slot, wires the transport, arms receive, spawns the process loop).
2. **Receive**: the transport completion re-arms and enqueues into the 1,024-slot segment channel; the process loop decrypts and invokes `PacketHandler` (the app's logic).
3. **Disconnect** (only on SocketDisconnected / SocketError): tear down the generation — settle the serving pipeline, fail pending requests with ConnectionLost, dispose the correlator + peer — then reconnect with backoff if the policy allows; a fresh generation starts clean.

## 5. Where the app plugs in

- **Server:** subclass `DuneServer` (registry via the protected constructor); register packet types + handlers in the registry; optionally override `HandlePacket` (global intercept); send via `EnqueueResponse`. Optional: encryptor factory, `PacketDropped`, `ErrorSink`, MaxPeers.
- **Client:** `Connect`; set the `Pipeline.PacketHandler` delegate (the per-packet app logic). Optional: encryptor factory, `ReconnectPolicy`, `PacketDropped`.
- **Both:** request/response correlation is available per connection (sequential int IDs, ~100 ms timeout sweep, named failure reasons).

## 6. DuneNetworking API surface in use

`PeerClient` / `PeerServer` (no `TransportOptions` passed anywhere — the default 256 × 32 pool is
used); `PacketRegistry`; `IPacket` / `ISegmentManager`; `Segment` ownership; the tuple returns of
`SerializeAndEncrypt` / `DecryptAndDeserialize` (the `PacketError` half is discarded — issue C2);
the transport events `OnPacketReceived` / `OnPacketSendFailed` / `OnPacketReceiveFailed` /
`OnPacketSent`; `SendArmed`; `Transport.ReceiveAsync()`; `peer.Send(segment, size)`.

## 7. Known issues (all verified in pass 2)

### A. Functional bugs

1. **Empty-registry default constructors.** `DuneServer()` (DuneServer.cs:57) and the `DuneClient` no-arg constructor (DuneClient.cs:133) create an empty registry — a bare `new` decrypts and routes nothing; contradicts the subclass-and-pass-a-registry design.
2. **Correlator cache null poisoning.** `GetOrAdd` can store `null` (peer missing at creation time); the entry stays null until `RemoveCorrelator`, so one transient miss kills that peer's correlation permanently. (DuneCorrelatorManager.cs:17, 39–48)
3. **Client receive drops are not correlation-aware.** A full client receive channel releases the segment and fires the drop event but does **not** fail the pending correlated request with `ReceiveDropped` (the server side does) — the request hangs until the timeout sweep. (DuneClientPipeline.cs:131–140)
4. **DisconnectPeer force-closes immediately.** It starts a graceful close (FIN — the TCP "finish" flag) and then `Dispose()`s, so the graceful path is unobservable; the name is a misnomer. (call site DunePeerManager.cs:24–32; DuneManagedPeer.cs:224–228 only starts the close)
5. **Max-peers gate leaks the peer wrapper.** It disposes `peer.Connection` but never the `Peer` wrapper itself. (DuneServer.cs:99)
6. **`FailedInitial` is unreachable.** The `address == null` branch that sets it is dead: `Connect()` sets the address before calling `ConnectAsync`. (DuneClient.cs:333–337, 391–400)

### B. Race and robustness hazards

1. **`_setupTask` is unsynchronized.** A non-volatile field written in `StartPipeline` and read in `OnServerPeerConnected` (completion thread); the fallback branch (direct `SetupPeer`, no pipeline tasks) behaves differently from the channel path; the max-peers gate's queued count inherits the same read. (DuneServer.cs:36, 96, 104, 264)
2. **Non-atomic send transitions.** `_currentItem` and `_sendState` are updated separately from the compare-and-swap; correctness leans on transport event ordering. (DuneManagedPeer.cs:139–216)
3. **Shared mutable static backoff.** `TransientBackoff` is a mutable internal static shared by every peer (tests mutate it globally). (DuneManagedPeer.cs:52)
4. **Hot-path task churn.** A `Task.Run` per receive arm (DuneManagedPeer.cs:117) plus a 100 ms `Task.Delay` sweep inside both pipelines (ProcessingStage.cs:27, DuneClientPipeline.cs:161).

### C. Design smells and missing wiring

1. **No `TransportOptions` threading.** DuneNetworking's configurable-pool feature is unused; the maximum packet stays 254 bytes. (grep: zero usages in src/)
2. **`PacketError` discarded everywhere.** Every `SerializeAndEncrypt` call site uses `var (segment, _)` — the exact failure reason the new tuple API provides is thrown away; diagnosis relies on `segment == null` alone. (RequestCorrelator.cs:132, DuneClient.cs:199, SerializationStage.cs:126)
3. **Silent correlated-response fall-through.** A correlated packet arriving with no correlator or no pending entry goes to the per-type handler instead of being reported. (ProcessingStage.cs:72–84)
4. **Undocumented cross-library invariant.** The `Segment.SegmentIndex == 0` empty sentinel depends on DuneNetworking's 1-based pool indexing. (DuneManagedPeer.cs:142, 151, 246)
5. **Asymmetric contracts + leftovers.** `IConnectionManager` is implemented only by `DuneClient` (no server counterpart); `ISession` / `ISessionManager` live in DuneApplication but the concretes in DuneServer; an empty if-branch remains in `SerializationStage.ProcessInbound`. (SerializationStage.cs:96–98)

## 8. Verification notes

- **Pass 1** (structure extraction): read every source file in full; produced the structural report.
- **Pass 2** (independent validation): re-read every file and checked each claim against the file bytes. Verdict: all structural claims **confirmed**; every issue above is a real, located code fact. Corrections folded into this document: (a) 278 test methods (the first pass estimated ~250); (b) stage visibility — `ConnectionStage` is private static, the other two internal static; (c) the immediate dispose in A4 is attributed to the call site, not to `DisconnectAsync` itself.
- Residual risk: none material — this document is safe as the foundation for the functional spec.
