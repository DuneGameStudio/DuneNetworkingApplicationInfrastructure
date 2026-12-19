# DuneNetworkingApplicationInfrastructure — Project Specification

**What this document is.** The functional specification of the library: what the application must
do, what the library does, and how packets flow end to end. It deliberately contains no
implementation names and no mechanisms — no class names, no queue or synchronization internals,
no threading details. Where a flow branches, every branch has a defined outcome.

**Companion documents:** [`../Roadmap.md`](../Roadmap.md) — the phase plan and the record of what
Phase 1 resolved. Request/response correlation is a
**deferred add-on** with its own specification —
[`Correlation/Correlation-Spec.md`](Correlation/Correlation-Spec.md) — and is described here only
where its absence shapes current behavior (3.6).

> This specification states the **intended** behavior — the target contract the code must meet.
> It documents no deviations: Phase 1 closed the ones that were open, so anything the code does
> differently from this document is a defect to fix, not a variant to record.

***

## 1. Purpose and Scope

This library is a **library** (not an application). It is a multithreaded application-infrastructure
backend that the user's future apps and games build on. It sits on **DuneNetworking**, the
underlying networking library, which owns the low-level parts: establishing connections, framing
bytes into packets, delivering framed packets to this library by callback, pooled packet buffers,
and optional in-place encryption.

What this library adds:

- A **threading model for the networking backend** — the library runs its own workers: the
  pipeline stages and the per-connection send engines. The application supplies packet logic and
  callbacks and never schedules networking work itself. The underlying library is
  callback-driven and thread-agnostic; this library is the model that drives it.
- A **server runtime** — listens, accepts connections, and runs a send/receive pipeline over them.
- A **client runtime** — connects, tracks connection state, reconnects when the connection is
  lost, and runs a send/receive pipeline over the connection.
- A **per-connection send engine** — a small bounded send queue per connection, one packet in
  flight at a time, and bounded retries with backoff for transient send failures.
- **Drop observability** — every packet that never reaches the app's logic is reported with a
  direction and a reason.
- **Sessions** (server) — named groupings of connections so the app can organize them.
- **Reconnect with policy** (client) — bounded retry attempts with an exponentially growing delay.

Request/response correlation (send a request, await the matching response or a named failure) is
a **deferred add-on**, removed from the runtime and specified for a future revision (3.6). What
remains is the plain carrier shape: any side sends any registered packet; the receiving side's
registered logic answers it, and answers are sent back with the normal send path.

What this library deliberately does **not** do:

- Own packet semantics. The app defines the packet types, decides what each means, and implements
  the application logic in the packet execution delegates.
- Design the wire protocol or the packet framing. That is the underlying library's concern.
- Thread the application beyond the networking backend. The library's workers cover networking;
  the application's other threads are its own concern (Design Principle 2).
- Provide reliability or ordering beyond TCP: no retransmit or acknowledgment layer, no
  cross-connection ordering, and no protocol semantics (heartbeat, authentication, matchmaking).

**The application's contract.** The app (1) implements the packet types, (2) registers each type
in the library's packet registry together with the logic that should run when that type arrives,
(3) optionally enables encryption, and (4) starts the server and/or the client. That is the whole
of what is asked of the app.

### Design Principles

These are the implementation requirements the library must satisfy (mirroring the style of the
underlying library's specification):

1. **The library owns the threading model of the networking backend.** The pipeline stages and
   the per-connection send engines run as the library's own workers. The application supplies
   packet logic (registered handlers, the per-packet delegate) and callbacks; it never schedules
   networking work itself. The underlying library is callback-driven and thread-agnostic — this
   library is the threading model that drives it.
2. **The application owns the rest.** The library's workers cover networking; the application's
   own threads (game loop, UI, anything else) are its own concern, and the application owns
   thread-safety for its own state, because the library's callbacks arrive on the library's
   workers.
3. **Handlers run on the library's workers.** A slow or blocking handler delays its stage — and
   the packets queued behind it, including other connections' packets on shared stages. Keep
   handler work short, or offload it to the application's own threads. A throwing handler is
   contained: reported, and the pipeline continues.
4. **No silent loss.** Every packet that does not reach the application's logic is reported as
   a named drop.
5. **Everything is bounded, and "full" means drop-and-report.** Every queue is finite; the
   delivery path never blocks the underlying transport.
6. **Retries live where the state for them lives.** Reconnects retry a bounded number of times with
   backoff (the client owns that policy); a send does **not** retry — every way a send can fail says
   the socket is gone, so resending only delays the disconnect the application is about to be told.
   A receive that cannot be armed right now (pool momentarily empty, slot held by another arm) is
   re-armed after a short backoff, by the peer that owns the connection.
7. **Teardown follows the underlying library's close protocol.** Exactly-once disconnect
   reports; idempotent, single-shot close and disposal; safe to race an in-flight operation;
   never hangs. Both runtimes close their socket directly on teardown: with nothing in flight
   the peer observes a graceful close; with work in flight the close cancels it (3.7).

***

## 2. Actors

- **The application** — implements packets and logic; registers them; starts the runtimes; reacts
  to events (packet delivered, packet dropped, connection made or lost).
- **The server side** — one listening endpoint; one pipeline shared by all accepted connections;
  per-connection facilities (send engine, packet-delivered and connection-lost reports).
- **The client side** — one connection; one pipeline per *generation* (one generation per live
  connection); per-connection facilities.
- **The underlying transport (DuneNetworking)** — establishes the connection, delivers framed
  packets to this library by callback, reports send success/failure, provides the pooled buffers,
  the optional in-place encryption, and one in-flight send per direction per connection.

**Announcements pair.** Every connection the client side announces as made is later announced as
lost, and nothing that was never announced as made is announced as lost. A generation that dies
before it is handed over — the peer closing while the pipeline is still starting — was never the
application's connection: it is settled quietly, and the outcome is reported as a failed connect
attempt rather than as a disconnect. The application is therefore never told it lost a peer it was
never given, and never left holding one it was not told went away.

***

## 3. Flows

Each flow is numbered; every decision point has a defined outcome.

### 3.1 Server lifecycle

1. The app constructs the server with: the packet registry (packet types + their logic),
   optionally an encryption factory, optionally a maximum connection count, and optionally the
   underlying transport's buffer-pool options.
2. The app starts the pipeline. Starting is **once-only**: a running pipeline cannot be restarted
   — restarting means closing this server and starting a new one (a new instance).
3. The app starts listening on an address and port. The server **cannot listen before its
   pipeline is running**: starting to listen while the pipeline is not started is refused
   (reported through the same refusal channel the underlying connector uses for state
   refusals — a false return with a catch-all error code and no event). Once listening has
   started, the accept pump is handed its single token: exactly one accept is armed at a time,
   and the pump re-arms only when an accept completes (connected or failed). Stopping the
   listener is **terminal for accepting**: the listener cannot restart on this server instance.
4. When a connection is accepted, it goes through a **setup step**:
   1. The per-connection facilities are wired (send engine, and the packet-delivered and
      connection-lost reports).
   2. The connection is registered in the server's connection registry and in the default session.
   3. The first receive is armed (the connection can now accept packets).
   4. The connection is announced to the app as *connected* — unless a disconnect already removed
      it while setup was in flight, in which case nothing is announced.
5. If the server has reached its maximum connection count (connections in use plus connections
   waiting in the setup step), the new connection is **rejected**: fully released, and never
   announced as connected.
6. The app stops the server: every connection is disconnected with the reason the app gave (or
   "none"), listening stops, and the pipeline winds its workers down. Connections still queued
   for setup at that moment are **released by the wind-down itself** — a stop never leaks a
   queued socket. The server may then be disposed (synchronously or asynchronously — both
   implement the dispose contract).

**Disposal.** The server can be disposed synchronously (the caller waits for the wind-down) or
asynchronously (the caller awaits it). Both are idempotent, and both guarantee the same final
state: nothing running, nothing leaked, nothing hanging.

### 3.2 Client lifecycle

1. The app constructs the client with: the packet registry, optionally an encryption factory, and
   optionally the underlying transport's buffer-pool options. The reconnect policy is a property,
   readable and writable at any time including mid-retry: it is stored behind the client's lock and
   normalised on write (attempt ceiling at least 1, both delays positive, multiplier within 1–10,
   scatter within 0–1, and a NaN in either double read as "not given" rather than as a wait of no
   duration), and **one retry decision reads one snapshot of it** — so a policy changed while a wait
   is in progress applies to the waits that follow and can never split across the decision in
   flight.
2. The app connects to an address and port. The connection state moves *disconnected →
   connecting* **before the attempt is issued**, and then:
   - **On success:** state → *connected*, settled **before** the connected event fires — and
     because the underlying connector may complete a connection **synchronously on the calling
     thread**, the state may already be *connected* (or one of the failure states) by the time
     the connect call itself returns. Any state the call returns with is an honest, already
     settled outcome of the attempt. A new pipeline **generation** begins: the per-connection
     send engine is created, the first receive is armed, and the processing worker starts.
   - **A refused call** (already connected, an attempt in flight, or disposed) is **invisible**:
     the call returns false and the state is exactly what it was.
   - **On failure (reconnect enabled):** state → *reconnecting*. The client retries with an
     exponentially growing delay (per the reconnect policy, for a bounded number of attempts),
     optionally scattered by the policy's jitter so a fleet that dropped together does not come back
     together; the scatter is applied **before** the ceiling, so widening a band can never lift a
     wait past the maximum the app named.
     When the attempts are exhausted, state → *failed (retries exhausted)*. The retry cycle —
     resulting state and scheduled retry together — is settled **before** the connect-failed
     event fires, so an app that disconnects from inside that event cancels a cycle that
     already exists instead of racing one that is about to be created.
   - **On failure (reconnect disabled — the default):** state → *failed (initial)* for a bad
     address or port; a plain failure with no retry possible.
3. While connected, packets flow as in 3.3/3.4 (receive) and 3.5 (send).
4. **Connection torn down** (the remote closed, a socket error, or a **remote protocol
   violation** — see 3.3.8): the current generation is torn down (3.7) and — while reconnect
   attempts remain per the policy — the client returns to step 2. The disconnect report names
   the kind of death: *remote disconnect* for a gone peer or socket error, *protocol violation*
   when the remote's framing was fatally malformed.
5. **Deliberate disconnect** (the app): state → *disconnected*, the current generation is torn
   down (3.7), and no reconnect is attempted.
6. **Disposal** (synchronous or asynchronous, idempotent): no further reconnects; the current
   generation is torn down; the underlying connection is released.

### 3.3 Receive — both sides (server in full; client identical unless noted)

1. A packet arrives on a connection. The underlying transport hands this library ownership of the
   packet buffer.
2. The receive for that connection is **re-armed immediately** (so the next packet can be read) —
   before any processing of this packet.
3. The packet is enqueued to the pipeline's **inbound stage** (a bounded queue; the client's
   single receive queue).
   - *Queue full or stopped:* the buffer is released and the packet is **dropped** and reported
     (direction: inbound; reason: queue full, or pipeline stopped).
4. The inbound stage **decodes** the packet: decrypt (when encryption is on), read its header,
   resolve its type, and deserialize its fields.
   - *The library rejects it:* the buffer was already released by the decode itself; the drop is
     reported (reason: **rejected**) **carrying the library's exact error code** — protocol
     violation (segment too small to hold the header), registry error (unregistered type), or
     deserialize error (malformed fields). Rejections are ordinary, remote-influenced outcomes:
     they never reach a throw and never stop the pipeline.
   - *User codec code throws mid-decode* (breaking the underlying library's never-throw
     contract): the buffer is released, the exception goes to the error sink, and the drop is
     reported (reason: **deserialize failed**). The loop survives.
   - *Success:* the server hands the packet to its **processing stage** (a bounded queue; the
     same drop-and-report behavior applies when it is full, with the packet named in the report);
     the client runs its per-packet delegate directly (3.4).
5. The server's processing stage **routes** the packet, in priority order:
   1. **The app's global intercept** (when the app supplies one): the app sees the connection
      identity and the packet, and may answer *consumed* (routing stops) or *not consumed*
      (routing continues).
   2. **The registered per-type handler:** the app's logic for that packet type runs.
      - *No handler is registered for the type:* the packet is dropped and reported (reason:
        rejected, library code: registry error) — no silent loss.
6. **A throwing app handler never stops the pipeline:** the exception is reported to the app's
   error sink and processing continues with the next packet.
7. **Every segment has exactly one owner at every step**, and every exit path — delivered,
   rejected, dropped, faulted, drain-on-shutdown — releases the buffer to its pool. A shutdown
   that catches packets mid-queue **drains and releases them** on every stage's exit path.
8. **Receive-failure classification is total.** Every failure the underlying transport can
   report belongs to exactly one class: *recoverable* (buffer momentarily exhausted, read
   already in flight) → the read is restarted; *fatal* (socket gone, graceful close, a **remote
   protocol violation** that destroyed the framing, or a completion settled against a disposed
   transport) → the connection is torn down (3.7) with the matching reason. There is no third
   class: no failure may leave the connection neither reading nor torn down.

### 3.4 Client — receive

The same shape as 3.3, without the routing hierarchy: the app's **per-packet delegate** (the
registered logic for that type) runs after a successful decode, and a throwing delegate is
contained and reported to the error sink. Queue-full, rejection, fault, drain, and the total
receive-failure classification all behave as on the server; a fatal classification ends the
generation and engages the reconnect policy.

### 3.5 Server — send (outbound)

1. The app hands a packet to the server to send to a connection (this is also how a handler
   answers a packet it received — the answer is just another send).
2. The **outbound stage** serializes the packet into the connection's pooled buffer (and
   encrypts, when enabled).
   - *Serialization fails or user codec code throws:* the packet is not sent; it is reported as
     dropped (reason: serialize failed — a throw additionally goes to the error sink); the
     buffer is released.
3. The buffer is handed to the connection's **send queue** (bounded, and small).
   - *Queue full or peer gone:* dropped and reported (reason: queue full, or peer unavailable);
     the buffer is released.
4. The **send engine** sends one packet at a time (the underlying transport allows one send in
   flight per connection). Its states:
   - **Idle → loading → in flight:** the engine claims the slot, takes the next packet, commits
     it, and hands it to the transport. Item ownership follows the state: the engine owns the
     packet until the transport has it.
   - **In flight → idle:** on send success, the buffer is released and the engine moves to the
     next packet.
   - **In flight → idle:** on a failure report, the buffer is released and the engine moves on. A
     send the transport **declined** in the call (never accepted) is settled the same way, in the
     same frame, by the same code — the decline is a return value, so the engine is never re-entered
     through its own failure handler. There is no retrying state: see principle 6.
   - Both of those exits **report the lost packet** (reason: send declined, or send failed — either
     carrying the transport's own reason code). They are the engine's only two ways to lose a packet,
     and the application would otherwise hear about neither. One of them has no other channel at all:
     a packet refused for being larger than the connection can frame leaves the connection alive and
     healthy, so nothing else says the packet is gone. The disconnect announcement speaks about the
     connection; this speaks about the packet, and both being true is correct, not duplicated.
   - The **receive pump** follows the same shape from the other side: the peer arms the next receive
     and reads the answer. A recoverable decline (pool momentarily empty, or another arm holds the
     slot) is retried after a short backoff — a decline means nothing is in flight, so nothing else
     will ever wake that connection again. A terminal decline means the peer is gone, and the
     disconnect path owns what follows.
   - **→ dead:** disposal marks the engine dead; a dead engine releases whatever packet it holds
     (consulting the transport for who owns an in-flight buffer) and drains its queue. No claim
     transition ever overwrites the dead state.
5. **Enqueue is non-blocking by contract** — callers may be pipeline threads; a full queue is an
   observable drop, never a block or a deadlock.

### 3.6 Request/response correlation — deferred add-on

The correlation subsystem (per-connection request tables, correlation ids, timeout sweeps,
typed response matching, named request failures) was **removed** from the runtime. The supported
pattern today is the **carrier shape**: any side sends any registered packet; the receiver's
registered logic recognizes it (application-defined request fields, if the app wants them) and
answers with a normal send. The add-on — send-a-request / await-a-matching-response with named
failure reasons, timeouts, and cancellation — is fully specified for a future revision in
[`Correlation/Correlation-Spec.md`](Correlation/Correlation-Spec.md) and will ship as an
additive layer, not a re-architecture.

### 3.7 Disconnect and teardown (both sides)

- **Who can initiate:** the app (a deliberate disconnect, with a reason), the remote side (a
  graceful close or a socket error), a **remote protocol violation** (reason: protocol
  violation), the pipeline stopping, or the server stopping (all connections, with the app's
  reason).
- **Per-connection teardown order:**
  1. The connection is no longer *connected* (no new work is accepted for it).
  2. Its per-connection facilities are released (send queue and its queued buffers, any held
     buffer, the receive pump ends).
  3. The connection is removed from the registry and from its session.
  4. **Exactly one** "disconnected" notification fires for that connection, carrying the reason:
     the app's reason on a deliberate disconnect, *remote disconnect* for a gone peer or socket
     error, *protocol violation* for a fatal framing violation.
- **The close contract follows the underlying library's documented protocol**, so the two
  libraries agree:
  - **Direct close semantics.** Both runtimes close their socket directly on teardown. Per the
    platform, closing cancels pending IO — with nothing in flight the peer observes a graceful
    FIN; with work in flight the close aborts it. A dedicated graceful asynchronous close is a
    deferred feature and gets its own path when it ships.
  - **Idempotent and single-shot.** Disposal is safe to call multiple times; a torn-down peer is
    never reported twice.
  - **Races are safe.** A close and an in-flight operation may run concurrently with no deadlock
    and no double report. The underlying rule: a close never outruns an operation that has been
    claimed but not yet issued; a close runs over operations already in flight.
  - **Socket errors are acted on by this library.** The underlying library reports socket errors
    without closing and leaves the decision to its host; this library owns the connection's
    lifecycle instead — the fatal class (3.3.8) tears the connection down here, and, on the
    client side, triggers the reconnect policy.
- Teardown **never hangs**: an in-flight operation either completes or is abandoned; every exit
  path releases the buffers it holds.
- Teardown **never throws and never stops partway**. Both engines run the same list of owned
  resources, each step contained: a stage that refuses to shut down is reported to the error sink
  and the following steps still run. The synchronous and asynchronous teardowns release the same
  things in the same order — one list, so the two cannot drift into disposing different sets.
- **Nothing survives disposal.** A disposed client or server holds no live engine: a pipeline
  handed to a disposed client is retired on the spot rather than stored, and both pipeline
  references are claimed inside the lock every other writer uses, so an in-flight swap cannot
  write one back over the claim. What is claimed is released **outside** the lock — a teardown may
  wait, and a wait must not sit on the lock the client's own event handlers need.

### 3.8 Drops and backpressure

- Every queue in the pipeline is **bounded**: the server's setup, inbound, processing, and
  outbound stages; the per-connection send queues; the client's receive queue.
- "Full" always means **drop and report**. The delivery path never blocks the underlying
  transport's callbacks.
- A drop is reported to the app with: the connection identity, the packet (when one exists), the
  direction (inbound / outbound), and the reason — **queue full**, **pipeline stopped**, **peer
  unavailable**, **serialize failed**, **deserialize failed** (a user-code fault contained by
  the pipeline), **rejected** (the presentation layer refused the payload; the report carries its
  exact error code), **send declined** or **send failed** (the socket layer refused or lost the
  operation; the report carries that layer's exact error code — a decline for a packet too large for
  the connection is the case only this reason can express).
- The one loss that is **not** reported is the drain at teardown: disposing a connection releases the
  packet it holds and empties its send queue without a report each. That is a choice, not an
  oversight: the loss is a burst of packets on a connection the application is being told is ending at
  the same moment, and a flood of per-packet drops would bury the stream this event exists to make
  readable. Everything that happens to a packet while its connection is alive is reported.

***

## 4. Invariants

1. **Single ownership.** At any moment, an in-flight packet buffer has exactly one owner. Every
   path — success, failure, drop, teardown, a throwing app handler — returns the buffer to its
   pool. Releasing a buffer twice is a no-op.
2. **No silent loss.** Any packet that does not reach the app's logic is reported as a drop
   with a reason.
3. **Bounded memory.** Every queue is finite; the library cannot grow without bound.
4. **Exactly-once teardown.** One "disconnected" per connection; disposal is idempotent;
   teardown never hangs.
5. **Per-connection ordering is guaranteed.** A connection's packets flow through each stage in
   the order they arrived: first arrived, first handled, first sent back. A dropped packet leaves
   a gap — it never reorders the packets around it. Across a disconnect/reconnect there is no
   ordering to promise at all (a new connection is a new line).
6. **The app owns its own thread safety.** Handlers and callbacks run on the library's workers;
   the app must make its own state thread-safe.
7. **Handler exceptions are contained.** A throwing app handler or delegate never kills the
   pipeline; the exception goes to the error sink and the next packet is processed.
8. **Buffer ownership stays inside the library.** Unlike the underlying library — where a
   packet buffer's ownership transfers to the application — this library owns every packet
   buffer from arrival to release. The application never sees a buffer; its access to a
   packet's data is bounded by the handler call, and the library releases the buffer on every
   exit (success, failure, drop, teardown, throwing handler).
9. **Announce after settle.** Every event an app can observe (connected, disconnected,
   connect-failed, state changes) fires only after the state it announces is already settled —
   including against completions that run synchronously on the announcing thread.
10. **Sessions are mapped or unmapped, never ghosted.** A peer's session mapping either points
    at a live session or is absent; destroying a session clears exactly its own members'
    mappings and never disturbs a peer that moved elsewhere.
11. **A pipeline loop never ends by throwing.** Every loop is started under a guard that reports
    what escapes it — once, through the error sink — and lets the task end completed. A faulted
    loop task is not a silent failure: whoever owns it has to observe it, and the teardown paths
    that do not wait for the loops would otherwise hand the exception to the host process from a
    finalizer, where no handler of theirs can catch it and no report of ours mentions it.
12. **An ended wait and a faulted wait are different news.** A queue that closes normally or is
    cancelled ends its loop quietly; a per-item fault is reported with that item's peer and the
    queue keeps being consumed; anything else that ends a loop is reported **exactly once**. A
    catch-all around the wait would report a closed queue once per turn, hot, for the life of the
    process — which is what an earlier shape of these loops did.
13. **One number, one door.** `MaxPeers` is read from the peer manager that enforces it, so a
    server cannot report a capacity it is not applying. A peer leaves the peer set through one
    method, whether the caller holds the peer or only its id.
14. **A retry decision is made from one policy, and a retry is authorised before its timer is
    armed.** The policy snapshot is read in the same critical section as the attempt count, so a
    wait's length and its place in the cycle cannot come from two different policies. The number
    handed to the timer is never negative, infinite or NaN (a negative due time throws, and the
    arithmetic can reach one by overflow, which would end a cycle with no attempt made and no reason
    given). And the state that authorises a retry is published in the **same critical section that
    arms the timer**, because a wait shorter than a millisecond is answered by an already-completed
    task whose retry runs inline, on the thread still holding that lock: the state it reads must
    already be there. That is how a reconnect cycle used to end without saying so, and no clamp on
    the wait's length could have prevented it — a client that wants to retry now is legal.

***

## 5. Configuration and Defaults

| Setting                      | Side | Default                                            | Notes |
| ---------------------------- | ---- | -------------------------------------------------- | ----- |
| Maximum connection count     | Server | Unlimited                                        | Excess connections are rejected at accept time (3.1.5). |
| Reconnect policy             | Client | **Disabled** — 5 attempts, initial delay 1 s, max delay 30 s, backoff multiplier 2.0 (clamped 1–10), jitter 0.0 (clamped 0–1) | Enable to activate; assignable at any time, applied from the next decision. The multiplier is floored at 1: below it the waits shrink and then underflow to back-to-back retries, which is the hammering the policy exists to prevent. Jitter 0 means no scatter, which is right for one client and a reconnect storm for a fleet. |
| Packet buffer pool size      | Both   | The underlying library's default (256-byte segments × 32 per direction) | The max packet on the wire is 254 bytes — 252 of payload. |
| Per-connection send queue    | Both   | 64 packets                                       | Full → drop (3.5.3). |
| Pipeline stage queues        | Server | 1,024 packets per stage; setup queue 1,024 peers   | Full → drop (3.3.3) / peer released (3.1.6). |
| Client receive queue         | Client | 1,024 packets                                    | Full → drop (3.4). |
| Transient send retries       | Both   | 8 attempts, 2 ms backoff                         | The delay is a single fixed constant for all connections. |
| Accept-failure backoff       | Server | 10 ms → 1,000 ms, exponential                    | Between failed accept attempts. |
| Encryption                   | Both   | Off                                              | Per-connection, in place, when enabled. |

***

## 6. Quality Goals

- **Low latency.** Delivery is completion-driven (no socket polling); the only queues are the
  bounded ones listed in 3.8.
- **No allocation on the hot path.** Packet buffers come from the underlying library's pools; the
  library allocates nothing per packet.
- **No retry storms.** Sends do not retry at all (every send failure means the socket is gone);
  reconnects retry a bounded number of times; a receive arm that cannot proceed waits a bounded
  backoff before trying again.
- **Graceful, non-blocking shutdown.** Stop and dispose always terminate; nothing hangs; nothing
  leaks.
- **Observable drops.** Every drop is reported; the app can measure the health of its pipeline.
