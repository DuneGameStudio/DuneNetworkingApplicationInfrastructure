# Project Specification

Application-layer building blocks for the DuneNetworking library. Provides peer identity, session grouping, request-response correlation, and concrete client/server implementations.

## Purpose

Provide structured networking patterns that sit on top of the presentation layer. Wraps raw peer connections with identity, groups peers into sessions, correlates requests to responses, and ships reference implementations for client connection management and server-side pipeline operation.

Targets netstandard2.1. Three stacked projects, each referencing only the one below:

```
DuneServer -> DuneApplication -> DunePresentation (library)
DuneClient -> DuneApplication -> DunePresentation (library)
```

## Design Principles

1. **Compose, don't replace.** Every abstraction wraps or references the presentation layer. The library adds structure on top of raw peer connections, it does not substitute for them.

2. **No application-level loops.** The library provides callbacks (no internal threads). The application decides when to accept, receive, serialize, process, and send. The Transport's internal receive re-arm (`IssueReceive` → `OnPacketReceivedEventHandler` loop) is an implementation detail of the two-phase receive state machine, not an application dispatch loop.

3. **No shared mutable state between pipeline threads.** Pipeline threads communicate exclusively through `Channel<T>` instances. `DunePeerManager` uses `ConcurrentDictionary` for lock-free peer access. `DuneSessionManager` and `DuneSession` use locks for their own state transitions — but these are not shared across pipeline threads and are not accessed from pipeline threads.

4. **Single-flight semantics per connection.** Only one send and one receive operation may be in-flight per connection at any time. Enforced by `Transport.ReceiveArmed` and `Transport.SendArmed` via `Interlocked.CompareExchange` — the Transport owns the flags; no shadow copies at any higher layer.

5. **Segment ownership is explicit.** A segment rented by one thread is owned by that thread until explicitly released or transferred via a channel.

6. **Callbacks are two-tier.** Transport-level SAEA callbacks manage the I/O state machine (two-phase receive, send completion, in-flight flags) internally and expose clean events to the pipeline layer. Pipeline-level callbacks are signal-only — they enqueue to channels, unwire temporary handlers, and return immediately. Neither tier does business work.

7. **Segment lifecycle follows the path.** On send success, the Transport releases the segment (it owns the buffer layout). On send failure, ownership transfers to the pipeline via `OnPacketSendFailed` so the application can retry or discard. On receive, the segment flows: Transport → DeserializeChannel → S&C thread (decrypt/deserialize + release) → ProcessChannel.

8. **No duplicate callback wiring.** Each lifecycle event has exactly one handler that manages its state. The lowest layer that owns the lifecycle wires the callbacks.

## Layer: Application (DuneApplication)

Abstractions and concrete types for peer identity, session grouping, and request-response correlation.

### Peer Abstractions

`IManagedPeer` wraps `IPeer` with persistent identity, metadata, and lifecycle tracking. Every managed peer gets a stable GUID assigned at creation.

`IPeerManager` maintains a server-side collection of connected peers with predicate-based lookup and disconnect operations. Fires `PeerConnected` on add and `PeerDisconnected` on disconnect (before disposal). Provides `DisconnectAll` for bulk shutdown.

`IConnectionManager` manages a client-side connection lifecycle with optional automatic reconnection. Tracks connection state and produces a managed peer on success.

`ReconnectPolicy` controls automatic reconnection: enabled flag, max attempts, initial delay, max delay, and backoff multiplier.

`ConnectionState` enum tracks client connection phases: Disconnected, Connecting, Connected, Reconnecting, FailedInitial, FailedMaxRetries.

`DisconnectReason` enum surfaces why a peer left: None, ServerShutdown, Kick, Timeout, AuthenticationFailed, ProtocolError, ServerFull, Custom.

### Session Abstractions

`ISession` groups peers with a shared context. Surfaces state change, peer join, and peer leave events.

`ISessionManager` creates, destroys, and queries sessions. Assigns and moves peers between sessions. `RemovePeerFromSession` resolves peers from the session's own membership — not the peer manager. A peer is in at most one session at a time. `PeerManager.PeerDisconnected` drives session cleanup.

`SessionState` enum: Created, Active, Ending, Destroyed.

### Request-Response Correlation

`ICorrelatedPacket` marker interface for packets that participate in request-response matching.

`CorrelatedPacketBase` abstract base class with correlation ID generation and matching.

`ICorrelationStrategy` defines how correlation IDs are generated and matched.

`RequestCorrelator` concrete implementation that pairs outgoing requests with incoming responses. Maintains pending requests with timeouts and fires callbacks on match or timeout.

`CorrelationRequest` tracks a pending request: correlation ID, original request, received response, completion status, time sent, elapsed pending time.

`CorrelationResult<T>` the outcome: success/failure, response value, correlation ID, elapsed time, failure reason.

`CorrelationFailureReason` enum: Timeout, ConnectionLost, SerializationError, Mismatch, Cancelled.

## Layer: Client (DuneClient)

Concrete client connection manager with automatic reconnection.

Manages a single connection to a remote server. On connect, wraps the peer in a managed peer, wires lifecycle events, and fires `PeerConnected`. On disconnect, fires `PeerDisconnected` and optionally retries with exponential backoff.

### State Machine

```
Disconnected -> Connecting -> Connected
                                     |
Reconnecting -> FailedMaxRetries
       ^               |
       |               +-> FailedInitial
```

Reconnection applies exponential backoff between retry attempts, capped by max delay and max attempts.

**Invariant:** at most one managed peer exists at any time.

## Layer: Server (DuneServer)

Server facade combining peer management, session management, a dedicated setup thread, and a four-thread pipeline with callback-chained I/O.

### DuneServer

Composes `PeerServer`, `DunePeerManager`, `DuneSessionManager`, and `DuneServerPipeline`. Uses a dedicated setup thread for connection wiring: `OnServerPeerConnected` (on the IOCP callback) creates a `DuneManagedPeer`, calls `PeerManager.AddPeerSilent()` (no event), and queues the managed peer to a bounded `Channel<IManagedPeer>` (capacity 1024, `FullMode.Wait`). The dedicated setup thread reads from the channel and invokes `SetupPeer` — assigns the default session, wires the pipeline, creates a correlator, wires callbacks, arms receive, and fires `PeerManager.PeerConnected` via `FirePeerConnected()`. When no setup thread is running (e.g., tests without `StartPipeline()`), `OnServerPeerConnected` calls `SetupPeer` directly for synchronous behavior. `SetupPeer` is `protected virtual` for test overrides.

The `PeerDisconnected` handler (subscribed to `PeerManager.PeerDisconnected`) removes the peer from its session and disposes the correlator. On shutdown, `Stop()` unwires `PeerServer.OnPeerConnected`, calls `DisconnectAll`, completes the setup channel, cancels the setup thread, and stops the pipeline — ensuring no queued peer is set up after shutdown begins.

### DuneServerPipeline

Four dedicated threads connected by `Channel<T>` instances, plus a wake-on-demand supervisor and self-arming send/receive loops:

```
Thread 0: Connection  - semaphore-gated accept loop; completion runs
                    on whichever thread SAEA fires (sync → connection
                    thread, async → pool thread); semaphore signals
                    next accept
Thread 1: S&C         - decrypt/deserialize inbound (releases receive
                    segment), serialize/encrypt outbound (enqueues
                    directly to per-peer send queue via
                    DuneManagedPeer.EnqueueSend)
Thread 2: Processing  - business logic, type dispatch, fires correlator
Supervisor: (wake-on-demand) arms receives and handles
                    recoverable receive failures — never polls
Send: (no thread)    - per-peer callback-chained loop on
                    DuneManagedPeer. EnqueueSend arms directly.
                    OnPacketSent re-arms next item. OnPacketSendFailed
                    retries transient errors or releases on terminal.
                    Self-terminates when queue drains.
Receive: (no thread) - SAEA callback-chained per peer. The
                    OnPacketReceived handler enqueues the segment and
                    re-arms receive immediately. Supervisor re-arms on
                    recoverable failure.
```

Channels:

1. `DeserializeChannel` (OnPacketReceived -> S&C): (PeerId, Segment)
2. `ProcessChannel` (S&C -> Processing): (PeerId, IPacket, Handler)
3. `SerializeChannel` (Processing -> S&C): (PeerId, IPacket)

### SAEA Signal Pattern

SAEA callbacks operate at two tiers. **Transport-level** callbacks manage the I/O state machine — the two-phase receive (header → payload), segment reservation, segment release, and in-flight flag clearing. **Pipeline-level** callbacks are callback-chained: they re-arm the next I/O operation directly.

- **Receive completed:** Transport callback completes the two-phase receive state machine, clears `_receiveInFlight` internally, and fires `OnPacketReceived`. The pipeline handler enqueues `(peerId, segment)` to `DeserializeChannel` and immediately re-arms `ReceiveAsync` (callback-chained — no polling thread involved).
- **Receive failed:** Transport callback clears `_receiveInFlight` internally and fires `OnPacketReceiveFailed`. The pipeline handler asks the supervisor to re-arm only for recoverable errors.
- **Send completed:** Transport callback releases the segment back to the send buffer and clears `_sendInFlight`, then fires `OnPacketSent`. The managed peer's handler resets state and re-arms the next item from its outbound queue (callback-chained).
- **Send failed:** Transport callback transfers segment ownership to the subscriber via `OnPacketSendFailed` and clears `_sendInFlight`. The managed peer's handler retries transient errors with backoff or releases on terminal failure, then re-arms the next item.
- **Accept completed:** Accept completion runs on whichever thread the SAEA callback fires — the Connection thread for sync completions, a pool thread for async. The callback creates the `Connection`, wraps it in `Peer`, and fires `OnPeerConnected`. `DuneServer.OnServerPeerConnected` creates a `DuneManagedPeer`, calls `PeerManager.AddPeerSilent()` (no event), and queues the managed peer to the setup channel (dedicated setup thread) or calls `SetupPeer` directly when no setup thread is running (synchronous path for tests). The setup thread — or the synchronous path — assigns the default session, wires the pipeline, creates the correlator, wires callbacks, arms receive, and fires `PeerManager.PeerConnected` via `FirePeerConnected()`. The Connection thread is then signaled via semaphore to arm the next accept.

### DunePeerManager

Concrete implementation of `IPeerManager`. Maintains a thread-safe collection of managed peers using `ConcurrentDictionary`. Supports predicate-based lookup, disconnect, and bulk disconnect. Fires `PeerConnected` on `AddPeer` and `PeerDisconnected` on `RemovePeer`/`DisconnectPeer`.

**Event ordering:** `PeerDisconnected` fires after removal from the collection but before disposal — the peer object is live and inspectable. `DisconnectAll` iterates a snapshot of all peers and disconnects each via `DisconnectPeer`.

**Invariant:** a peer in the collection is connected.

### DuneSessionManager

Concrete implementation of `ISessionManager`. Creates, destroys, and queries sessions. Assigns and moves peers between sessions. Fires `PeerJoined`, `PeerLeft`, and `PeerMoved` events. All mutating operations are synchronized via an internal lock. `RemovePeerFromSession` resolves the peer from the session's own membership, not the peer manager — making it order-independent.

**Invariant:** a peer is in at most one session. `AddPeerToSession` on an already-assigned peer performs an implicit move.

### DuneSession

Concrete implementation of `ISession`. Groups peers with a shared context. Surfaces state change, peer join, and peer leave events. State transitions are synchronized via an internal lock. Peers are stored in a `ConcurrentDictionary` for thread-safe access.

**State transitions:** Created -> Active -> Ending -> Destroyed

## Thread Safety

- Pipeline threads communicate through `Channel<T>` only.
- `Transport` in-flight flags use `Interlocked.CompareExchange` — single source of truth for `ReceiveArmed` / `SendArmed`.
- Transport single-flight guards use `Interlocked.CompareExchange`.
- `DunePeerManager` uses `ConcurrentDictionary` — all operations are lock-free.
- `DuneSessionManager` uses an internal lock for all mutating operations (`AddPeerToSession`, `RemovePeerFromSession`, `MovePeer`, `Destroy`).
- `DuneSession` uses an internal lock for state transitions and a `ConcurrentDictionary` for peer membership.
- Events fire on the calling thread (the thread that triggered the state change or error).
- Event-driven coordination: `PeerManager.PeerDisconnected` drives `SessionManager` and pipeline cleanup. `PeerDisconnected` fires before disposal, ensuring subscribers receive a live peer.
- Connection wiring: `OnServerPeerConnected` queues to a dedicated setup thread (via bounded channel). The setup thread performs all wiring work (session assignment, correlator creation, callback wiring), keeping the IOCP callback free. A synchronous path calls `SetupPeer` directly when no setup thread is running.

## What Is Not Included

- **Authentication:** handled by the application after connection
- **Heartbeat / liveness:** TCP keepalive is sufficient for most games; no built-in heartbeat protocol
- **Matchmaking:** game-specific, not provided by the library
- **Packet routing / event bus:** the presentation layer's flat registry is sufficient for routing
- **Connection backpressure:** the bounded setup channel (capacity 1024) provides natural backpressure — new connections are rejected when the channel is full. `MaxPeers` limits simultaneous connections.
- **Message rate:** no built-in limits
- **Multiple connections per client:** DuneClient manages one connection at a time