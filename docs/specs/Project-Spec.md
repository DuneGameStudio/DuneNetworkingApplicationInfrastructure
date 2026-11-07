# DuneNetworkingApplicationInfrastructure — Project Specification

**What this document is.** The functional specification of the library: what the application must
do, what the library does, and how packets flow end to end. It deliberately contains no
implementation names and no mechanisms — no class names, no queue or synchronization internals,
no threading details. Where a flow branches, every branch has a defined outcome.

**Companion documents (to be written):** the architecture document (structure, layering,
concurrency model) and the API reference (signatures). The verified structural baseline and the
code-level issue list live in [`Structure-Report.md`](../reports/Structure-Report.md).

> This specification states the **intended** behavior — the target contract the code must meet.
> Where the current code deviates, the deviation is inventoried in
> [`Structure-Report.md`](../reports/Structure-Report.md), not here.

***

## 1. Purpose and Scope

This library is a **library** (not an application). It is a multithreaded application-infrastructure
backend that the user's future apps and games build on. It sits on **DuneNetworking**, the
underlying networking library, which owns the low-level parts: establishing connections, framing
bytes into packets, delivering framed packets to this library by callback, pooled packet buffers,
and optional in-place encryption.

What this library adds:

- A **threading model for the networking backend** — the library runs its own workers: the
  pipeline stages, the per-connection send engines, and the periodic sweeps. The application
  supplies packet logic and callbacks and never schedules networking work itself. The underlying
  library is callback-driven and thread-agnostic; this library is the model that drives it.
- A **server runtime** — listens, accepts connections, and runs a send/receive pipeline over them.
- A **client runtime** — connects, tracks connection state, reconnects when the connection is
  lost, and runs a send/receive pipeline over the connection.
- A **per-connection send engine** — a small bounded send queue per connection, one packet in
  flight at a time, and bounded retries with backoff for transient send failures.
- **Request/response correlation** — send a request and get back either the matching response or
  a named failure.
- **Drop observability** — every packet that never reaches the app's logic is reported with a
  direction and a reason.
- **Sessions** (server) — named groupings of connections so the app can organize them.
- **Reconnect with policy** (client) — bounded retry attempts with an exponentially growing delay.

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

1. **The library owns the threading model of the networking backend.** The pipeline stages, the
   per-connection send engines, and the periodic sweeps run as the library's own workers. The
   application supplies packet logic (registered handlers, the per-packet delegate) and
   callbacks; it never schedules networking work itself. The underlying library is callback-driven
   and thread-agnostic — this library is the threading model that drives it.
2. **The application owns the rest.** The library's workers cover networking; the application's
   own threads (game loop, UI, anything else) are its own concern, and the application owns
   thread-safety for its own state, because the library's callbacks arrive on the library's
   workers.
3. **Handlers run on the library's workers.** A slow or blocking handler delays its stage — and
   the packets queued behind it, including other connections' packets on shared stages. Keep
   handler work short, or offload it to the application's own threads. A throwing handler is
   contained: reported, and the pipeline continues.
4. **No silent loss.** Every packet that does not reach the application's logic is reported — as
   a named drop, or as a named request failure.
5. **Everything is bounded, and "full" means drop-and-report.** Every queue is finite; the
   delivery path never blocks the underlying transport.
6. **Bounded retries.** Send retries and reconnects are bounded with backoff — no retry storms.
7. **Teardown follows the underlying library's close protocol.** Exactly-once disconnect
   reports; idempotent, single-shot close and disposal; safe to race an in-flight operation;
   never hangs. A deliberate disconnect is a graceful close that completes observably; disposal
   is a force close (see 3.7).

***

## 2. Actors

- **The application** — implements packets and logic; registers them; starts the runtimes; reacts
  to events (packet delivered, request completed, packet dropped, connection made or lost).
- **The server side** — one listening endpoint; one pipeline shared by all accepted connections;
  per-connection facilities (send engine, correlator).
- **The client side** — one connection; one pipeline per *generation* (one generation per live
  connection); per-connection facilities.
- **The underlying transport (DuneNetworking)** — establishes the connection, delivers framed
  packets to this library by callback, reports send success/failure, provides the pooled buffers,
  the optional in-place encryption, and one in-flight send per direction per connection.

***

## 3. Flows

Each flow is numbered; every decision point has a defined outcome.

### 3.1 Server lifecycle

1. The app constructs the server with: the packet registry (packet types + their logic),
   optionally an encryption factory, and optionally a maximum connection count.
2. The app starts the pipeline. Starting is **once-only**: a running pipeline cannot be restarted
   — restarting means closing this server and starting a new one (a new instance).
3. The app starts listening on an address and port. The server **cannot listen before its
   pipeline is running**: starting to listen while the pipeline is not started is rejected.
4. When a connection is accepted, it goes through a **setup step**:
   1. The per-connection facilities are wired (send engine, correlator, and the packet-delivered
      and connection-lost reports).
   2. The connection is registered in the server's connection registry and in the default session.
   3. The first receive is armed (the connection can now accept packets).
   4. The connection is announced to the app as *connected* — unless a disconnect already removed
      it while setup was in flight, in which case nothing is announced.
5. If the server has reached its maximum connection count (connections in use plus connections
   waiting in the setup step), the new connection is **rejected**: fully released, and never
   announced as connected.
6. The app stops the server: listening stops, every connection is disconnected with the reason the
   app gave (or "none"), and the pipeline winds its workers down. The server may then be disposed.

**Disposal.** The server can be disposed synchronously (the caller waits for the wind-down) or
asynchronously (the caller awaits it). Both are idempotent, and both guarantee the same final
state: nothing running, nothing leaked, nothing hanging.

### 3.2 Client lifecycle

1. The app constructs the client with: the packet registry, optionally an encryption factory, and
   optionally a reconnect policy.
2. The app connects to an address and port. The connection state moves *disconnected →
   connecting*, and then:
   - **On success:** state → *connected*. A new pipeline **generation** begins: the per-connection
     send engine and correlator are created, the first receive is armed, and the processing worker
     starts.
   - **On failure (reconnect enabled — the default):** state → *reconnecting*. The client retries
     with an exponentially growing delay (per the reconnect policy, for a bounded number of
     attempts). When the attempts are exhausted, state → *failed (retries exhausted)*.
   - **On failure (reconnect disabled by the policy):** state → *failed (initial)*.
   The two terminal states are distinct: *failed (initial)* — the first attempt failed while no
   retry was possible; *failed (retries exhausted)* — the policy's attempts were used up.
3. While connected, packets flow as in 3.4 (receive) and 3.5 (send).
4. **Connection lost** (the remote side closed, or a socket error): the current generation is
   torn down (3.7), its outstanding requests fail with the reason *connection lost*, and — while
   reconnect attempts remain (reconnect is enabled by default; see the Configuration section) —
   the client returns to step 2.
5. **Deliberate disconnect** (the app): state → *disconnected*, the current generation is torn
   down (3.7), and no reconnect is attempted.
6. **Disposal** (synchronous or asynchronous, idempotent): no further reconnects; the current
   generation is torn down; the underlying connection is released.

### 3.3 Server — receive (inbound)

1. A packet arrives on a connection. The underlying transport hands this library ownership of the
   packet buffer.
2. The receive for that connection is **re-armed immediately** (so the next packet can be read) —
   before any processing of this packet.
3. The packet is enqueued to the pipeline's **inbound stage** (a bounded queue).
   - *Queue full:* the packet is **dropped** and reported (direction: inbound; reason: queue
     full). If the packet was a response to an outstanding request, that request fails with the
     reason *receive dropped*.
4. The inbound stage **decrypts** the packet (when encryption is on).
   - *Decryption fails:* the packet is dropped and reported (reason: decrypt failed); if it was a
     response to an outstanding request, that request fails with the reason *serialization
     error*; the buffer is released.
   - *Success:* the packet is handed to the **processing stage** (a bounded queue; the same
     drop-and-report behavior applies when it is full).
5. The processing stage **routes** the packet, in priority order:
   1. **The app's global intercept** (when the app supplies one): the app sees the connection
      identity and the packet, and may answer *consumed* (routing stops) or *not consumed*
      (routing continues).
   2. **Correlated response:** if the packet carries a request id and the connection's correlator
      has an outstanding request for that id, the request completes: the app's per-request
      callback is invoked with the response and the elapsed time. If the id is unknown, or the
      response type does not match the request's expected type, the request fails with the reason
      *mismatch*.
      - *The packet carries a request id but no request is outstanding:* a stale or unsolicited
        response. If the app has a registered handler for that packet type, the handler runs
        (a response type may double as a normal push); otherwise the packet is dropped and
        reported (reason: no waiter). It is never lost silently.
   3. **The registered per-type handler:** the app's logic for that packet type runs.
      - *No handler is registered for the type:* the packet is dropped and reported (reason:
        no handler), and the buffer is released — no silent loss (invariant 2).
6. **A throwing app handler never stops the pipeline:** the exception is reported to the app's
   error sink and processing continues with the next packet.
7. **Timeout sweep.** Periodically, every outstanding request that is older than its timeout
   fails with the reason *timeout*, and the app's per-request callback is invoked with that
   failure.

### 3.4 Client — receive

The same shape as 3.3, without the routing hierarchy:

1. A packet arrives → the receive is re-armed immediately → the packet is enqueued to the
   client's bounded receive queue. *Queue full:* dropped and reported; if it was a response to an
   outstanding request, that request fails with the reason *receive dropped* (as on the server
   side).
2. The processing worker **decrypts** (failure → dropped and reported; if correlated, the
   request fails with the reason *serialization error*).
3. The app's **per-packet delegate** (the registered logic for that type) runs. A throwing
   delegate is contained and reported to the error sink.
4. The timeout sweep runs on the same cadence as 3.3.7.

### 3.5 Server — send (outbound)

1. The app (or the correlator, for a request) hands a packet to the server to send to a
   connection.
2. The **outbound stage** serializes the packet into the connection's pooled buffer (and
   encrypts, when enabled).
   - *Serialization fails:* the packet is not sent; it is reported as dropped (reason: serialize
     failed); if it was a request, the request fails with the reason *serialization error*; the
     buffer is released.
3. The buffer is handed to the connection's **send queue** (bounded, and small).
   - *Queue full:* dropped and reported (reason: queue full); a request fails with the reason
     *send dropped*.
4. The **send engine** sends one packet at a time (the underlying transport allows one send in
   flight per connection). Its states:
   - **Idle → in flight:** the packet is handed to the transport.
   - **In flight → idle:** on send success, the buffer is released and the app is told the packet
     was sent.
   - **In flight → retrying:** on a *transient* failure (the transport was busy, or the buffer
     pool was momentarily exhausted), the engine retries after a short backoff, for a bounded
     number of attempts.
   - **Retrying → dead:** when the attempts are exhausted, the engine for that connection is
     **dead**: further packets for that connection are dropped and reported (reason: peer
     unavailable) until the connection is torn down.
5. **When a request becomes outstanding:** the moment the app submits it. If its send is later
   dropped or fails to serialize, the request fails with the matching named reason (steps 2–3
   above) — a request can never vanish silently.

### 3.6 Request/response correlation

- The app sends a request (a packet type that carries a request id) with a timeout (must be
  positive) and a per-request callback.
- Each connection has its own correlator. Request ids are sequential per connection and fit in
  four bytes.
- A response carries the same id; routing (3.3.5.2) matches on id **and** response type.
- Every outcome has a named reason:
  - **Success** — the matching response arrived (the callback receives it and the elapsed time).
  - **Timeout** — no response by the deadline (3.3.7).
  - **Connection lost** — the connection died while the request was outstanding.
  - **Serialization error** — the request could not be serialized and sent, or a response could
    not be decrypted.
  - **Mismatch** — the response's id was unknown, or its type did not match.
  - **Cancelled** — the app cancelled the request.
  - **Send dropped** / **Receive dropped** — the packet was dropped at a bounded queue.
- The app can **cancel** an outstanding request at any time (reason: cancelled).
- While a request is outstanding, the app can inspect the pending set (id, sent-at, elapsed).

### 3.7 Disconnect and teardown (both sides)

- **Who can initiate:** the app (a deliberate disconnect, with a reason), the remote side (a
  graceful close or a socket error), the pipeline stopping, or the server stopping (all
  connections, with the app's reason).
- **Per-connection teardown order:**
  1. The connection is no longer *connected* (no new work is accepted for it).
  2. Its outstanding requests fail with the reason *connection lost*.
  3. Its per-connection facilities are released (send queue and its queued buffers, correlator,
     any held buffers).
  4. The connection is removed from the registry and from its session.
  5. **Exactly one** "disconnected" notification fires for that connection.
- **The close contract follows the underlying library's documented protocol**, so the two
  libraries agree:
  - **Two grades of close.** *Graceful:* the library sends the close signal (FIN), and the
    "disconnected" report fires when the close completes. *Force:* disposal force-completes the
    connection so no awaiter can hang.
  - **Idempotent and single-shot.** A deliberate close, once initiated, cannot be repeated;
    disposal is safe to call multiple times.
  - **Races are safe.** A close and an in-flight operation may run concurrently with no deadlock
    and no double report. The underlying rule: a close never outruns an operation that has been
    claimed but not yet issued; a close runs over operations already in flight.
  - **Socket errors are acted on by this library.** The underlying library reports socket errors
    without closing and leaves the decision to its host; this library owns the connection's
    lifecycle instead — a socket error (or the remote's close) tears the connection down here,
    and, on the client side, triggers the reconnect policy.
- Teardown **never hangs**: an in-flight operation either completes or is abandoned; every exit
  path releases the buffers it holds.

### 3.8 Drops and backpressure

- Every queue in the pipeline is **bounded**: the server's inbound, processing, and outbound
  stages; the per-connection send queues; the client's receive queue; and the server's setup
  queue.
- "Full" always means **drop and report**. The delivery path never blocks the underlying
  transport's callbacks.
- Every drop of a correlated packet fails the outstanding request (3.3.3, 3.4.1, 3.5.3).
- A drop is reported to the app with: the connection identity, the direction (inbound /
  outbound), and the reason (queue full, pipeline stopped, peer unavailable, serialize failed,
  decrypt failed).

***

## 4. Invariants

1. **Single ownership.** At any moment, an in-flight packet buffer has exactly one owner. Every
   path — success, failure, drop, timeout, teardown, a throwing app handler — returns the buffer
   to its pool. Releasing a buffer twice is a no-op.
2. **No silent loss.** Any packet that does not reach the app's logic is reported — as a drop
   with a reason, or as a named request failure.
3. **Bounded memory.** Every queue is finite; the library cannot grow without bound.
4. **Exactly-once teardown.** One "disconnected" per connection; disposal is idempotent; teardown
   never hangs.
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
   exit (success, failure, drop, timeout, teardown, throwing handler).

***

## 5. Configuration and Defaults

| Setting                      | Side | Default                                            | Notes |
| ---------------------------- | ---- | -------------------------------------------------- | ----- |
| Maximum connection count     | Server | Unlimited                                        | Excess connections are rejected at accept time (3.1.5). |
| Reconnect policy             | Client | **Enabled** — 5 attempts, initial delay 1 s, max delay 30 s, backoff multiplier 2.0 (clamped 0.1–10) | May be disabled. |
| Request timeout              | Both   | Per request                                      | Supplied at send time; must be positive. |
| Packet buffer pool size      | Both   | The underlying library's default (256-byte segments × 32 per direction) | The max packet on the wire is 254 bytes — 252 of payload. |
| Per-connection send queue    | Both   | 64 packets                                       | Full → drop (3.5.3). |
| Pipeline stage queues        | Server | 1,024 packets per stage                          | Full → drop (3.3.3). |
| Client receive queue         | Client | 1,024 packets                                    | Full → drop (3.4.1). |
| Transient send retries       | Both   | 8 attempts, 2 ms backoff                         | The delay is a single fixed constant for all connections. |
| Timeout sweep cadence        | Both   | ~100 ms                                          | Rides the processing worker; no separate thread. |
| Accept-failure backoff       | Server | 10 ms → 1,000 ms, exponential                    | Between failed accept attempts. |
| Encryption                   | Both   | Off                                              | Per-connection, in place, when enabled. |

***

## 6. Quality Goals

- **Low latency.** Delivery is completion-driven (no socket polling); the only queues are the
  bounded ones listed in 3.8.
- **No allocation on the hot path.** Packet buffers come from the underlying library's pools; the
  library allocates nothing per packet.
- **Bounded retries.** No retry storms — sends retry a bounded number of times; reconnects retry a
  bounded number of times.
- **Graceful, non-blocking shutdown.** Stop and dispose always terminate; nothing hangs.
- **Observable drops.** Every drop is reported; the app can measure the health of its pipeline.
