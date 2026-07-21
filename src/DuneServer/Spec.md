# Server Connection Manager Specification

A server-side connection manager that accepts client connections, manages peer collections, and routes peers into sessions.

## Purpose

Provide a single-object interface for accepting and managing incoming client connections. The server wraps each connection with an identity, maintains a collection of connected peers, and groups peers into sessions with lifecycle management.

This is a concrete implementation — not an abstraction layer. It is intended for games and applications that need a simple, reliable server without managing TCP sockets, peer collections, or session routing directly.

## Responsibilities

1. **Accept connections** from remote clients on a bound address and port.
2. **Assign identity** to each accepted connection.
3. **Route peers to sessions** — new connections are automatically assigned to a default session.
4. **Provide peer management** — broadcast, targeted send, peer lookup, and disconnection.
5. **Provide session management** — create, destroy, and move peers between sessions.

## Contract

### Connection Acceptance

The server listens on a bound address and port. When a client connects, the server wraps the connection in a managed peer with a unique GUID identity and fires a `PeerConnected` event. The peer is automatically assigned to a default session.

The server never auto-disconnects clients. Disconnect decisions are made by the consumer in response to events (errors, timeouts, custom logic).

### Peer Management

The server maintains a collection of all connected peers and provides:

* **Broadcast** — send a packet to all connected peers
* **Targeted send** — send a packet to a specific peer by ID
* **Lookup** — find peers by predicate
* **Disconnect** — disconnect a specific peer by ID with a reason

When a peer disconnects (by any means), it is automatically removed from the collection and a `PeerDisconnected` event fires.

Send and receive failures on individual peers fire `PeerSendFailed` and `PeerReceiveFailed` events. The server does not auto-remove peers on these failures — the consumer decides whether to disconnect.

### Session Management

Sessions are groupings of peers with a shared context. The server provides:

* **Create / destroy** sessions by name
* **Assign peers** to sessions
* **Move peers** between sessions
* **Query** which session a peer belongs to, or get all sessions

A peer can be in at most one session at a time. `AddPeerToSession` enforces this — if a peer is already in a different session, it is implicitly moved (removed from the old session, added to the new one). Destroying a session removes all its peers.

Session lifecycle states: Created → Active → Ending → Destroyed.

### Default Session

All new connections are automatically assigned to a default session named "default" upon acceptance. Consumers can move peers to other sessions as needed.

### Thread Safety

All public methods are synchronized. Events fire on the calling thread (the thread that triggered the state change or error).

### Five-Thread Pipeline

The server uses `DuneServerPipeline` to run five dedicated threads connected by channels. See the infrastructure `docs/specs/Project-Spec.md` section 5 for the full threading model.

**Key wiring responsibilities in `DuneServer`:**
- `WirePeerCallbacks` wires receive and disconnect callbacks once per connection
- `DuneServerPipeline.ProcessSend` wires send callbacks per-send (inside `Task.Run`) — no duplicate wiring
- Transport-level SAEA callbacks manage the I/O state machine (two-phase receive, send completion, in-flight flags) internally. Pipeline-level callbacks are signal-only — channel writes, handler unwiring, segment release on error.
- Accept completion runs on whichever thread SAEA fires (Connection thread for sync, pool thread for async) — peer setup, manager add, and callback wiring all happen in the completion path. The Connection thread is signaled via semaphore to arm the next accept.
- `Transport.ReceiveArmed` and `Transport.SendArmed` are the single source of truth for armed state — the Transport sets and clears the flags, the pipeline reads them.

## What Is Not Included

* **Packet dispatch loop:** the consumer calls `Receive()` on each managed peer repeatedly
* **Authentication:** handled by the application after connection
* **Connection backpressure:** no built-in limits on concurrent connections or message rate
* **Session-specific logic:** match rules, map transitions, chat moderation are consumer responsibilities

