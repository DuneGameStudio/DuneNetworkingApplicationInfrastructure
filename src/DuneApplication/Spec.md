# DuneApplication Specification

Application layer abstractions for the DuneNetworking library. Provides structured patterns for peer identity, session grouping, and request-response correlation on top of the presentation layer.

## Purpose

Capture common networking patterns found in MMOs, FPS games, and chat applications — peer identity with lifecycle metadata, peer grouping into sessions, and typed request-response correlation — without being game-specific. These abstractions compose with the presentation layer (`IPeer`, `PeerClient`, `PeerServer`) and do not replace them.

This is a library of interfaces and data types. Consumers provide concrete implementations tailored to their domain.

## Design Principles

1. **Compose, don't replace.** Every abstraction wraps or references existing presentation layer interfaces. The library adds structure on top of raw peer connections, it does not substitute for them.

2. **Sessions are grouping abstractions, not game logic.** A session is "a set of peers with a shared context." Maps, matches, and chat rooms are all sessions. The abstraction provides grouping and broadcast; it does not define what a session means for a specific game.

3. **Correlation IDs decouple request from response.** Concurrent requests of the same type are distinguished by per-request identifiers. The correlator matches responses to their originating request by ID, not by packet type alone.

4. **Identity is assigned, not assumed.** Every managed peer receives a GUID at creation. Consumers identify peers by this ID, not by network address or any external property.

## Peer Abstractions

### Managed Peer

Wraps a raw peer connection with persistent identity and lifecycle metadata. The wrapped connection is accessible but the managed peer is the primary handle used by all higher layers.

Provides a mutable metadata dictionary for consumer-defined properties (player name, team, rank, etc.). Tracks when the connection was established and computes uptime. Surfaces connection lifecycle events (disconnect, send failures, receive failures) by re-raising them from the underlying connection.

**Invariant:** once created, a managed peer's identity never changes. Disposal releases the underlying connection.

### Peer Manager (Server)

Maintains a collection of connected peers and provides routing operations. Peers are registered when connections are accepted and automatically removed on disconnect.

Supports broadcast to all peers, targeted send to a specific peer by ID, and predicate-based lookup. Can disconnect a specific peer by ID. Surfaces connection and disconnection events for each peer.

**Invariant:** a peer in the collection is connected. On disconnect, the peer is removed from the collection and the `PeerDisconnected` event fires before removal.

### Connection Manager (Client)

Manages a single client-side connection lifecycle with optional automatic reconnection. Tracks connection state (disconnected, connecting, connected, reconnecting, failed) and notifies consumers of state changes.

On a successful connection, produces a managed peer and fires a `PeerConnected` event. On connection failure, fires a `PeerDisconnected` event with the error. When reconnection is enabled, applies exponential backoff between retry attempts.

Supports sending packets through the current connection. If no connection exists, the send is a no-op.

**Invariant:** at most one managed peer exists at any time. State transitions are monotonic toward failure (retries count up; once failed, only a new `Connect` call resets).

### Reconnection Policy

Configurable exponential backoff for automatic reconnection. Controls maximum retry attempts, initial delay, maximum delay, and backoff multiplier.

**Defaults:** disabled, 5 max attempts, 1 second initial delay, 30 second maximum delay, 2x backoff multiplier.

### Connection States

Disconnected → Connecting → Connected → Reconnecting → FailedInitial / FailedMaxRetries

A client starts disconnected. Connecting is the attempt state. Connected is the active state. Reconnecting indicates a retry after failure. FailedInitial means the first connection attempt failed. FailedMaxRetries means all retry attempts are exhausted.

### Disconnect Reasons

None, ServerShutdown, Kick, Timeout, AuthenticationFailed, ProtocolError, ServerFull, Custom.

## Session Abstractions

### Session

A grouping of peers with a shared context. A session has a unique ID, a name, and a lifecycle state. Peers join and leave over the session's lifetime.

Provides group-scoped operations: broadcast to all peers in the session, targeted send to a specific peer by ID. The session does NOT manage peer lifecycle — that is the peer manager's responsibility. The session only controls which peers it considers members.

Surfaces state change, peer join, and peer leave events.

**Invariant:** a peer can appear in at most one session at a time. The session manager enforces this constraint.

### Session Manager

Creates, destroys, and queries sessions. Assigns and moves peers between sessions. A peer is in exactly zero or one sessions at any time.

When a peer is moved from one session to another, the old session receives a peer leave event, the new session receives a peer join event, and the session manager fires a `PeerMoved` event. When `AddPeerToSession` is called for a peer already in a different session, the peer is implicitly moved (same semantics as `MovePeer`).

Destroying a session removes all peers from it and cleans up session-to-peer mappings.

**Invariant:** a peer is in at most one session. `AddPeerToSession` on an already-assigned peer performs an implicit move.

### Session States

Created → Active → Ending → Destroyed

## Request-Response Correlation

### Correlated Packet

A marker interface for packets that participate in request-response correlation. Each packet carries a correlation ID used to match it to a corresponding request or response.

### Correlation Strategy

Defines how correlation IDs are generated for requests and how responses are matched to their originating requests. Users implement this to customize behavior (e.g., ID-by-type matching, sequence-based matching).

### Request Correlator

Correlates outgoing requests to incoming responses. Wraps a peer connection, maintains a set of pending requests with their correlation IDs and timeouts, and matches incoming responses against pending requests.

Supports typed request-response pairs with registration, one-shot send with a callback, cancellation by correlation ID, and clearing all pending requests. Fires timeout and response received events.

**Note:** no concrete implementation is provided. Users implement this interface to integrate with their packet dispatch loop.

### Correlation Request

Represents a pending request awaiting a response. Tracks the correlation ID, the original request, the received response (if any), completion status, time sent, and elapsed pending time.

### Correlation Result

The outcome of a request-response correlation attempt. Indicates success or failure, includes the response value (on success), correlation ID, elapsed time, and a failure reason (on failure).

## Workflow Sequences

### Server Peer Connection

1. Client initiates connection to server
2. Server accepts the connection and wraps it in a managed peer
3. Server fires `PeerConnected` event
4. Server assigns the peer to a default session (or a session chosen by the consumer)
5. Session manager fires `PeerJoined` event on the target session

### Client Connection

1. Consumer calls connect with address and port
2. Client initiates connection to remote
3. On success, a managed peer is produced and `PeerConnected` fires
4. Consumer receives packets through the managed peer

### Request-Response

1. Consumer sends a request through the correlator
2. Correlator generates a correlation ID and registers a pending request
3. The request is sent through the peer connection
4. Response arrives on the peer connection
5. Correlator matches the response by correlation ID
6. Consumer receives the result (success with response, or failure with reason)

### Session Move

1. Consumer calls move peer to a new session
2. Session manager removes the peer from the old session (fires `PeerLeft`)
3. Session manager adds the peer to the new session (fires `PeerJoined`)
4. Session manager fires `PeerMoved` event

## Extension Points

- **Managed peer:** add game-specific properties (player name, team, rank) via the metadata dictionary or by implementing a custom `IManagedPeer`
- **Peer manager:** implement peer creation and disconnect handling for server environments
- **Connection manager:** implement reconnection logic and state preservation for client environments
- **Session:** implement session-specific logic (match rules, map transitions, chat moderation)
- **Session manager:** implement session creation, destruction, and peer assignment logic
- **Correlation strategy:** implement custom ID generation and matching algorithms
- **Request correlator:** implement timeout handling and response matching for your packet dispatch loop

## What Is Not Included

- **Authentication:** handled by a separate service or protocol layer (OAuth, Steam, custom)
- **Heartbeat / liveness:** TCP keepalive is sufficient for most games; no built-in heartbeat protocol
- **Matchmaking:** game-specific, not provided by the library
- **Packet routing / event bus:** the presentation layer's flat registry is sufficient for routing
- **Request-response implementation:** the correlator interface is provided; users implement it to integrate with their dispatch loop
