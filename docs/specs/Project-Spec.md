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

2. **No internal loops.** The library provides callbacks (no internal threads). The application decides when to accept, receive, serialize, process, and send.

3. **No shared mutable state between threads.** Threads communicate exclusively through `Channel<T>` instances. No locks, no volatile fields, no concurrent collections shared across pipeline threads.

4. **Single-flight semantics per connection.** Only one send and one receive operation may be in-flight per connection at any time. Enforced via `Interlocked.CompareExchange` in the transport layer and `volatile` flags on `DuneManagedPeer`.

5. **Segment ownership is explicit.** A segment rented by one thread is owned by that thread until explicitly released or transferred via a channel.

6. **Callbacks are fire-and-forget.** Library callbacks signal the appropriate pipeline thread via a lightweight channel write and return immediately. They never do business work, block, hold locks, or call back into application processing logic.

7. **No duplicate callback wiring.** Each lifecycle event has exactly one handler that manages its state. The lowest layer that owns the lifecycle wires the callbacks.

## Layer: Application (DuneApplication)

Abstractions and concrete types for peer identity, session grouping, and request-response correlation.

### Peer Abstractions

`IManagedPeer` wraps `IPeer` with persistent identity, metadata, and lifecycle tracking. Every managed peer gets a stable GUID assigned at creation.

`IPeerManager` maintains a server-side collection of connected peers with broadcast, targeted send, predicate-based lookup, and disconnect operations.

`IConnectionManager` manages a client-side connection lifecycle with optional automatic reconnection. Tracks connection state and produces a managed peer on success.

`ReconnectPolicy` controls automatic reconnection: enabled flag, max attempts, initial delay, max delay, and backoff multiplier.

`ConnectionState` enum tracks client connection phases: Disconnected, Connecting, Connected, Reconnecting, FailedInitial, FailedMaxRetries.

`DisconnectReason` enum surfaces why a peer left: None, ServerShutdown, Kick, Timeout, AuthenticationFailed, ProtocolError, ServerFull, Custom.

### Session Abstractions

`ISession` groups peers with a shared context. Provides broadcast-to-all and targeted send. Surfaces state change, peer join, and peer leave events.

`ISessionManager` creates, destroys, and queries sessions. Assigns and moves peers between sessions. A peer is in at most one session at a time.

`SessionState` enum: Created, Active, Ending, Destroyed.

### Request-Response Correlation

`ICorrelatedPacket` marker interface for packets that participate in request-response matching.

`CorrelatedPacketBase` abstract base class with correlation ID generation and matching.

`ICorrelationStrategy` defines how correlation IDs are generated and matched.

`RequestCorrelator` concrete implementation that pairs outgoing requests with incoming responses. Maintains pending requests with timeouts and fires callbacks on match or timeout.

`CorrelationRequest` tracks a pending request: correlation ID, original request, received response, completion status, time sent, elapsed pending time.

`CorrelationResult<T>` the outcome: success/failure, response value, correlation ID, elapsed time, failure reason.

`CorrelationFailureReason` enum: Timeout, NoPendingMatch, ConnectionLost, AlreadyCompleted.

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

Server facade combining peer management, session management, and a five-thread pipeline.

### DuneServer

Composes `PeerServer`, `DunePeerManager`, `DuneSessionManager`, and `DuneServerPipeline`. On connection, wraps the peer, adds it to the peer manager, assigns it to a default session, creates a request correlator, and wires callbacks.

### DuneServerPipeline

Five dedicated threads connected by `Channel<T>` instances:

```
Thread 0: Connection  - accept loop, re-arms on each callback
Thread 1: Receiving   - polls peers, arms ReceiveAsync via Task.Run
Thread 2: S&C         - decrypt/deserialize inbound, serialize/encrypt outbound
Thread 3: Processing  - business logic, type dispatch, fires correlator
Thread 4: Send        - transmits serialized segments via Task.Run
```

Channels:

1. `DeserializeChannel` (Receiving -> S&C): (PeerId, Segment)
2. `ProcessChannel` (S&C -> Processing): (PeerId, IPacket, Handler)
3. `SerializeChannel` (Processing -> S&C): (PeerId, IPacket)
4. `SendChannel` (S&C -> Send): (PeerId, Segment, PacketSize)

### SAEA Signal Pattern

SAEA callbacks never do business work. They perform lightweight signaling:

- **Receive completed:** callback writes segment directly to `DeserializeChannel` and clears receive-arm flag. The S&C thread consumes it.
- **Receive failed:** callback clears receive-arm flag.
- **Send completed:** Transport releases the segment. Callback clears send-arm flag.
- **Send failed:** callback releases the segment and clears send-arm flag.
- **Accept completed:** callback fires `OnPeerConnected`, which wraps the peer and wires callbacks. Connection thread re-arms the next accept.

### DunePeerManager

Concrete implementation of `IPeerManager`. Maintains a thread-safe collection of managed peers. Supports broadcast, targeted send, predicate-based lookup, and disconnect. Fires `PeerConnected` and `PeerDisconnected` events.

**Invariant:** a peer in the collection is connected. On disconnect, the peer is removed.

### DuneSessionManager

Concrete implementation of `ISessionManager`. Creates, destroys, and queries sessions. Assigns and moves peers between sessions. Fires `PeerJoined`, `PeerLeft`, and `PeerMoved` events.

**Invariant:** a peer is in at most one session. `AddPeerToSession` on an already-assigned peer performs an implicit move.

### DuneSession

Concrete implementation of `ISession`. Groups peers with a shared context. Provides broadcast-to-all and targeted send. Surfaces state change, peer join, and peer leave events.

**State transitions:** Created -> Active -> Ending -> Destroyed

## Thread Safety

- All public methods are synchronized where needed.
- Pipeline threads communicate through `Channel<T>` only.
- `DuneManagedPeer` arm flags use `volatile` for cross-thread visibility.
- Transport single-flight guards use `Interlocked.CompareExchange`.
- Events fire on the calling thread (the thread that triggered the state change or error).

## What Is Not Included

- **Authentication:** handled by the application after connection
- **Heartbeat / liveness:** TCP keepalive is sufficient for most games; no built-in heartbeat protocol
- **Matchmaking:** game-specific, not provided by the library
- **Packet routing / event bus:** the presentation layer's flat registry is sufficient for routing
- **Connection backpressure:** no built-in limits on concurrent connections or message rate
- **Multiple connections per client:** DuneClient manages one connection at a time