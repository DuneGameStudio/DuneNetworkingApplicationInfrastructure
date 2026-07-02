# DuneNetworkingApplicationInfrastructure Specification

Application-layer building blocks for the DuneNetworking library. Provides abstractions for peer management, session grouping, request-response correlation, and a 5-thread pipeline architecture for server-side operation.

---

## Table of Contents

1. [Overview](#1-overview)
2. [Design Principles](#2-design-principles)
3. [Project Structure](#3-project-structure)
4. [The Five-Thread Architecture](#4-the-five-thread-architecture)
5. [Thread: Connection](#5-thread-connection)
6. [Thread: Receiving](#6-thread-receiving)
7. [Thread: Serialization & Cryptography](#7-thread-serialization--cryptography)
8. [Thread: Processing](#8-thread-processing)
9. [Thread: Send](#9-thread-send)
10. [Inter-Thread Communication: Channels](#10-inter-thread-communication-channels)
11. [Segment Lifecycle Across Threads](#11-segment-lifecycle-across-threads)
12. [Error Handling Across Threads](#12-error-handling-across-threads)
13. [Shutdown & Cleanup](#13-shutdown--cleanup)
14. [Client-Side Architecture](#14-client-side-architecture)
15. [Thread Safety Contract](#15-thread-safety-contract)
16. [What Is Not Included](#16-what-is-not-included)

---

## 1. Overview

DuneNetworkingApplicationInfrastructure provides the application layer that sits on top of the DuneNetworking library. It transforms raw network connections into structured communication: peers with identity, sessions for grouping, and request-response correlation for typed RPC-like interactions.

The server-side implementation follows a **5-thread pipeline architecture** where data flows through five dedicated stages connected by unbounded channels. Each thread owns a specific responsibility, eliminating shared mutable state and lock contention.

**Why five threads?** The separation ensures that:
- I/O latency on one connection doesn't block processing of another
- Serialization/cryptography work doesn't starve send/receive
- Business logic can take arbitrary time without blocking I/O
- Each stage can be independently monitored, debugged, and scaled

---

## 2. Design Principles

1. **Application owns the threading model.** The library provides callbacks (no internal threads). The application decides when to accept, receive, serialize, process, and send.

2. **No shared mutable state between threads.** Threads communicate exclusively through unbounded `Channel<T>` instances. No locks, no volatile fields, no concurrent collections shared across threads.

3. **Single-flight semantics per connection.** Only one send and one receive operation may be in-flight per connection at any time. The library enforces this via `Interlocked.CompareExchange` — the application respects it by arming one at a time.

4. **Segment ownership is explicit.** A segment rented by one thread is owned by that thread until explicitly released or transferred via a channel. The receiving thread owns the inbound segment; the send thread owns the outbound segment.

5. **Callbacks are fire-and-forget.** Library callbacks (SAEA completions) enqueue data into channels and return immediately. They never block, never hold locks, never call back into the application's processing logic.

---

## 3. Project Structure

```
DuneNetworkingApplicationInfrastructure/
├── DuneApplication/        Shared abstractions (netstandard2.1)
│   ├── Peer/               IManagedPeer, IConnectionManager, IPeerManager
│   ├── Session/            ISession, ISessionManager
│   └── RequestResponse/    ICorrelatedPacket, IRequestCorrelator, RequestCorrelator
├── DuneClient/             Client connection manager with reconnect (netstandard2.1)
└── DuneServer/             Server facade with peer & session management (netstandard2.1)
```

**Dependencies:**
- `DuneApplication` → `DunePresentation` (library)
- `DuneClient` → `DuneApplication` + `DunePresentation`
- `DuneServer` → `DuneApplication` + `DunePresentation`

---

## 4. The Five-Thread Architecture

The server application runs five concurrent tasks, each dedicated to a single stage of the network pipeline. Data flows through the pipeline in a strict unidirectional manner:

```
┌─────────────────────────────────────────────────────────────┐
│                    Server Application                        │
│                                                               │
│  ┌──────────┐    ┌───────────┐    ┌──────────┐              │
│  │Connection│───>│ Receiving │───>│Serial &  │              │
│  │ Thread   │    │ Thread    │    │ Crypto   │              │
│  └──────────┘    └───────────┘    └────┬─────┘              │
│                                        │                     │
│  ┌──────────┐    ┌──────────┐    ┌────▼─────┐              │
│  │  Send    │<───│Serial &  │<───│Processing │              │
│  │ Thread   │    │ Crypto   │    │ Thread    │              │
│  └──────────┘    └──────────┘    └──────────┘              │
│                                                               │
│  Channels:                                                   │
│  ──────────                                                  │
│  1. DeserializeChannel:   (PeerId, Segment)                  │
│  2. ProcessChannel:      (PeerId, IPacket)                   │
│  3. SerializeChannel:    (PeerId, IPacket)                   │
│  4. SendChannel:         (PeerId, Segment, PacketSize)       │
└─────────────────────────────────────────────────────────────┘
```

**Data flow (inbound):**
Network → Connection → Receiving → DeserializeChannel → Serialization/Crypto → ProcessChannel → Processing → SerializeChannel → Serialization/Crypto → SendChannel → Send → Network

**Data flow (outbound):**
Processing → SerializeChannel → Serialization/Crypto → SendChannel → Send → Network

---

## 5. Thread: Connection

**Responsibility:** Accept incoming TCP connections and register them for I/O.

**What it does:**
1. Calls `AcceptConnection()` on the `DuneServer` facade
2. On `OnPeerConnected` callback:
   - Wraps the raw `IPeer` in a `DuneManagedPeer` with a unique GUID
   - Adds the peer to the connected peer collection (`ConcurrentDictionary`)
   - Assigns the peer to a default session
   - Wires per-peer callbacks (`OnPacketReceived`, `OnPacketSent`, `OnDisconnected`, etc.)
   - Arms the initial `ReceiveAsync()` on the new connection
3. On `OnAcceptFailed` callback:
   - Logs the error
   - Re-arms `AcceptConnection()` if the server is still listening

**Threading notes:**
- `AcceptConnection()` is one-shot — only one accept may be in-flight at a time
- The library uses `Interlocked.CompareExchange` internally to prevent double-accept
- Callbacks fire on SAEA completion threads (thread-pool)
- The connection thread **polls** for accept readiness or uses conditional waiting
- The peer collection is a `ConcurrentDictionary<Guid, PeerState>` — thread-safe for concurrent reads and structural modifications

**State tracking:**
- Each peer has a `PeerState` object tracking: `PeerId` (GUID), `ReceiveArmed` (volatile bool), `SendArmed` (volatile bool), `Peer` (the `IManagedPeer` reference)
- `ReceiveArmed` prevents double-arming: the receive thread sets it before calling `ReceiveAsync()`, the callback clears it

---

## 6. Thread: Receiving

**Responsibility:** Arm receive operations on all connected sockets and forward received packets to the serialization thread.

**What it does:**
1. Iterates the connected peer collection at a fixed interval (e.g., 50ms)
2. For each connected peer where `ReceiveArmed` is `false`:
   - Sets `ReceiveArmed = true` (volatile write)
   - Calls `peer.ReceiveAsync()`
3. On `OnPacketReceived` callback (fires on SAEA thread, NOT the receive thread):
   - Extracts the `Segment` from the callback
   - Looks up the peer by `PeerId` (captured value, not reference)
   - If the peer is still connected, writes `(PeerId, Segment)` to the deserialize channel
   - Sets `ReceiveArmed = false` (volatile write) to indicate readiness for the next arm

**Threading notes:**
- The receive thread itself is a **polling loop** — it does not block on I/O
- The `OnPacketReceived` callback fires on whatever thread-pool thread completes the SAEA operation
- The callback enqueues into a channel — no blocking, no lock acquisition
- Peer lookup by captured `PeerId` is safe: `ConcurrentDictionary.TryGetValue` is thread-safe
- The `Segment` is **owned by the serialization thread** once enqueued — the receive callback never touches it again

**Arm/disarm invariant:**
- `ReceiveArmed` is `true` from the moment `ReceiveAsync()` is called until the callback fires
- If `ReceiveAsync()` fails (peer disconnected, pool exhausted), `ReceiveArmed` is set to `false` in the failure callback
- Missing any disarm path causes the peer to stall permanently

---

## 7. Thread: Serialization & Cryptography

**Responsibility:** Decrypt and deserialize inbound packets; serialize and encrypt outbound packets.

### Inbound Path (Decrypt & Deserialize)

1. Dequeues `(PeerId, Segment)` from the deserialize channel
2. Looks up the peer by `PeerId`
3. If the peer is still connected:
   - Calls `peer.DecryptAndDeserialize(segment)`
   - This performs: decrypt → read packet ID → dispatch to factory → deserialize fields
   - The segment is **released by the deserialize method** on all paths (success, failure, early return)
   - On success: writes `(PeerId, IPacket)` to the process channel

### Outbound Path (Serialize & Encrypt)

1. Dequeues `(PeerId, IPacket)` from the serialize channel
2. Looks up the peer by `PeerId`
3. If the peer is still connected:
   - Calls `peer.SerializeAndEncrypt(packet)`
   - This performs: reserve send segment → write packet ID → serialize fields → encrypt → return segment
   - On success (`SegmentIndex != 0`): writes `(PeerId, Segment, PacketSize)` to the send channel
   - On failure: the segment is released internally by `SerializeAndEncrypt`

**Threading notes:**
- `DecryptAndDeserialize` and `SerializeAndEncrypt` are **pure methods** — they do not modify shared state, subscribe to events, or spawn threads
- They are safe to call from any thread
- The serialization thread runs on a single thread — no concurrent calls to the same peer's serialize/deserialize methods from this thread
- Segment ownership transfers cleanly: receive thread → serialization thread (inbound), serialization thread → send thread (outbound)

**Segment lifecycle:**
- Inbound: segment is owned by the serialization thread during `DecryptAndDeserialize` and released by the deserialize path
- Outbound: segment is rented by the serialization thread and transferred to the send thread via the send channel

---

## 8. Thread: Processing

**Responsibility:** Execute application business logic on deserialized packets.

**What it does:**
1. Dequeues `(PeerId, IPacket)` from the process channel
2. Dispatches the packet by type (pattern matching, registry lookup, or handler table)
3. For each packet type:
   - Executes business logic (validate, query database, compute response)
   - If a response is needed: creates the response packet and writes `(PeerId, ResponsePacket)` to the serialize channel
   - If fire-and-forget: no response is generated
4. For request-response: the correlator matches incoming responses to pending requests and invokes callbacks

**Threading notes:**
- The processing thread is **completely independent** of the library — it calls no library I/O methods
- It may take arbitrary time (database queries, game logic, etc.) without blocking I/O
- The processing thread is the only place where application-specific state is mutated
- No locks are needed: the processing thread is the sole mutator of application state
- If multiple processing threads are used, they must synchronize access to shared application state

**Design note:** The processing thread is the "business logic layer." Everything above it is infrastructure, everything below it is transport. This clean separation is the primary architectural benefit of the 5-thread model.

---

## 9. Thread: Send

**Responsibility:** Transmit serialized packets and release memory on completion.

**What it does:**
1. Dequeues `(PeerId, Segment, PacketSize)` from the send channel
2. Looks up the peer by `PeerId`
3. If the peer is still connected:
   - Calls `peer.Send(segment, packetSize)`
   - This delegates to `Transport.SendAsync()` which uses `Interlocked.CompareExchange` for single-flight
   - The `Segment` is **owned by the send thread** until the callback fires
4. On `OnPacketSent` callback (fires on SAEA thread):
   - Releases the segment back to the send buffer pool
   - Sets `SendArmed = false` (volatile write)
5. On `OnPacketSendFailed` callback:
   - Releases the segment (ownership transfers to the failure handler)
   - Sets `SendArmed = false`
   - Logs or handles the error

**Threading notes:**
- The send thread is a **polling loop** that drains the send channel
- `Send()` delegates to `Transport.SendAsync()` which guards against double-send via `Interlocked.CompareExchange`
- The segment is released in **both** success and failure callbacks — never leaked
- If the peer is no longer in the collection when the callback fires, the segment is released immediately

**Arm/disarm invariant:**
- `SendArmed` prevents double-send: only one send per peer at a time
- The send thread checks `SendArmed` before calling `Send()`
- The callback clears `SendArmed` in both success and failure paths

---

## 10. Inter-Thread Communication: Channels

All inter-thread communication uses unbounded `Channel<T>` instances from `System.Threading.Channels`. Channels provide:
- Lock-free, single-producer/single-consumer efficiency
- Bounded or unbounded queue behavior
- Async enumeration (`await foreach`) for consumers
- `Complete()` for graceful shutdown

### Channel Definitions

| Channel | Producer | Consumer | Type | Purpose |
|---------|----------|----------|------|---------|
| **DeserializeChannel** | OnPacketReceived callback | Serialization/Crypto | `(Guid PeerId, Segment Segment)` | Forward inbound segments for processing |
| **ProcessChannel** | Serialization/Crypto (after deserialize) | Processing | `(Guid PeerId, IPacket Packet)` | Forward deserialized packets for business logic |
| **SerializeChannel** | Processing | Serialization/Crypto | `(Guid PeerId, IPacket Packet)` | Request serialization of outbound packets |
| **SendChannel** | Serialization/Crypto (after serialize) | Send | `(Guid PeerId, Segment Segment, int PacketSize)` | Forward serialized packets for transmission |

### Channel Properties

- **Unbounded:** `Channel.CreateUnbounded<T>()` — no backpressure, no blocking on write
- **Single-writer → single-reader:** Each channel has one producer thread and one consumer thread
- **Ordered:** Messages are dequeued in FIFO order per channel
- **Completable:** `Complete()` signals the consumer to exit its loop

### Why Unbounded?

The application prioritizes correctness and simplicity over backpressure:
- The library's segment pool provides natural flow control — when the pool is exhausted, serialization fails gracefully
- Network buffers provide secondary flow control — the OS drops packets under extreme pressure
- For production use, bounded channels with appropriate sizing can replace unbounded ones

---

## 11. Segment Lifecycle Across Threads

Segment ownership is the most critical lifecycle concern. Every segment rented from the pool must be released exactly once.

### Inbound Segment Lifecycle

```
1. [Receive]   Transport.ReceiveAsync() rents from receive buffer pool
2. [Callback]  OnPacketReceived fires → segment enqueued to DeserializeChannel
3. [Serial]    Deserialize reads segment → calls DecryptAndDeserialize()
4. [Serial]    Deserialize releases segment inside OnDeserialize() (via ISegmentManager)
```

**Ownership chain:** Receive buffer → Receive callback → DeserializeChannel → Serialization thread → Release

### Outbound Segment Lifecycle

```
1. [Serial]    SerializeAndEncrypt() rents from send buffer pool
2. [Serial]    Serialization writes packet data → segment filled
3. [Serial]    Segment enqueued to SendChannel
4. [Send]      Send reads segment → calls Send() → Transport.SendAsync()
5. [Callback]  OnPacketSent/OnPacketSendFailed fires → segment released
```

**Ownership chain:** Send buffer → Serialization thread → SendChannel → Send thread → Release (callback)

### Invariant Rules

1. **Rent once, release once:** Every `TryReserveSegment` / `TryReserveSendPacket` must have exactly one `Release()` call
2. **Transfer by channel, not by reference:** When ownership changes threads, the segment travels through a channel — never passed via shared field
3. **Release on all paths:** Error paths, early returns, and failure callbacks all release the segment
4. **No cross-thread access:** A segment is only accessed by the thread that currently owns it

---

## 12. Error Handling Across Threads

Errors propagate through the pipeline via specific mechanisms, not exceptions.

### Per-Thread Error Handling

| Thread | Error Source | Handling |
|--------|-------------|----------|
| **Connection** | `OnAcceptFailed` | Log, re-arm if still listening |
| **Receiving** | `OnPacketReceiveFailed` | Release segment, disarm, log |
| **Serialization** | `OnSerializeFailed` | Release segment (handled internally) |
| **Serialization** | `OnDeserializeFailed` | Release segment (handled internally) |
| **Processing** | Any exception | Catch, log, discard — don't crash the thread |
| **Send** | `OnPacketSendFailed` | Release segment, disarm, log |

### Callback Exception Safety

Library callbacks (`OnPacketReceived`, `OnPacketSent`, `OnPacketSendFailed`) execute on SAEA completion threads. The application must ensure callbacks are exception-safe:

- **The library wraps `OnPacketReceived` in try/catch** — if the handler throws, the segment is released and `OnPacketReceiveFailed` fires with `HandlerFailed`
- **Application callbacks should be wrapped** — exceptions in user code should not crash the I/O thread
- **Channel writes in callbacks should not throw** — unbounded channels never block on `TryWrite`

### Peer Disconnection

When a peer disconnects:
1. The `OnDisconnected` callback fires on the SAEA thread
2. The peer is removed from the connected collection
3. The peer's `DuneManagedPeer` is disposed
4. Any in-flight segments are released
5. The `PeerDisconnected` event fires

If a packet arrives for a removed peer:
1. The callback looks up the peer by `PeerId`
2. The lookup fails (peer removed)
3. The segment is released (if inbound) or the packet is discarded
4. No exception is thrown

---

## 13. Shutdown & Cleanup

Graceful shutdown proceeds in reverse dependency order to prevent accessing disposed resources.

### Shutdown Sequence

1. **Stop accepting:** `StopListening()` on the server
2. **Cancel the root token:** Signals all threads to begin shutdown
3. **Complete channels in order:**
   - `SerializeChannel.Complete()` — processing thread stops producing
   - `SendChannel.Complete()` — serialization thread stops producing
   - `ProcessChannel.Complete()` — serialization thread stops producing
   - `DeserializeChannel.Complete()` — receive thread stops producing
4. **Wait for drain:** Each channel consumer exits its loop on completion
5. **Dispose peers:** Iterate connected peers, disconnect and dispose each
6. **Dispose the server:** Releases the listening socket and connectors

### Channel Completion Order

Channels are completed in **reverse pipeline order** to ensure producers stop before consumers check for more items:

```
Complete SerializeChannel  → Processing thread exits (no more serialization requests)
Complete SendChannel       → Send thread exits (no more items to send)
Complete ProcessChannel    → Serialization thread inbound path exits
Complete DeserializeChannel → Receive callback stops producing (inbound path stops)
```

### In-Flight Operations

During shutdown:
- In-flight receives are released by the dispose path
- In-flight sends complete on the callback thread and release
- Pending items in channels are drained before channel completion
- The shutdown timeout (e.g., 10s) allows grace period for drain

---

## 14. Client-Side Architecture

The client (`DuneClient`) does not use the 5-thread model. It is a simpler, single-connection manager:

### Client Responsibilities

1. **Connection management:** Connect to server, maintain connection state
2. **Automatic reconnection:** Exponential backoff on failure (configurable)
3. **Peer wrapping:** Wrap each connection as a `DuneManagedPeer`
4. **Event forwarding:** Surface connection/disconnect/reconnect events

### Client Threading

The client's threading model is callback-driven:
- `Connect()` is called from the application's main thread
- `OnPeerConnected`, `OnConnectFailed` fire on SAEA callback threads
- `ReceiveAsync()` is called by the application's receive loop (any thread)
- `Send()` is called by the application's send path (any thread)
- `Disconnect()` is called from any thread

### Connection State Machine

```
Disconnected → Connecting → Connected
                             ↓ (failure)
                        Reconnecting → FailedMaxRetries
                             ↓ (first failure)
                        FailedInitial
```

State transitions are monotonic toward failure. Only a new `Connect()` call resets the cycle.

---

## 15. Thread Safety Contract

The infrastructure guarantees thread safety through specific mechanisms:

### Synchronized Public Methods

- **DuneClient:** All public methods (`Connect`, `Disconnect`, `Dispose`) are synchronized via a `lock` object
- **DuneServer:** All public methods (`StartListening`, `StopListening`, `AcceptConnection`, `DisconnectPeer`, `AddPeerToSession`, etc.) delegate to the underlying managers, which are synchronized

### Shared State Protection

| State | Protection | Thread Safety |
|-------|------------|---------------|
| Peer collection (`ConcurrentDictionary`) | Concurrent structure | Thread-safe for add/remove/lookup |
| Peer `ReceiveArmed` / `SendArmed` | `volatile` bool | Thread-safe for flag read/write |
| DuneClient state/fields | `lock` object | Thread-safe for compound operations |
| DunePeerManager `_peers` list | `lock` object | Thread-safe for add/remove/iterate |
| DuneSessionManager `_sessions` dict | `lock` object | Thread-safe for add/remove/lookup |

### Single-Flight Enforcement

- **Receive:** `Transport.ReceiveAsync()` uses `Interlocked.CompareExchange` — only one receive per connection at a time
- **Send:** `Transport.SendAsync()` uses `Interlocked.CompareExchange` — only one send per connection at a time
- **Accept:** `ServerConnector.AcceptConnection()` checks `IsListening` — only one accept at a time

### No Shared Mutable State Between Pipeline Threads

The five threads do not share mutable fields. Communication is exclusively through channels. This is the primary safety invariant.

---

## 16. What Is Not Included

- **Authentication:** Handled by the application after connection establishment
- **Heartbeat / liveness:** The application provides its own ping/pong via the request-response correlator
- **Connection backpressure:** No built-in limits on concurrent connections or message rate
- **Matchmaking:** Game-specific, not provided
- **Packet routing / event bus:** The presentation layer's flat registry is sufficient
- **Multiple connections per client:** `DuneClient` manages one connection at a time
- **Thread pool management:** The application creates its own threads/tasks for the 5-stage pipeline
- **Bounded channel backpressure:** Unbounded channels are used; production applications may want bounded channels with configuration
