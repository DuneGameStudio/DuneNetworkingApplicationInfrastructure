# Client Connection Manager Specification

A client-side connection manager that handles connection lifecycle, identity assignment, and optional automatic reconnection.

## Purpose

Provide a single-object interface for managing a client connection to a remote server. The consumer calls `Connect`, the manager handles the TCP connection, assigns an identity to the peer, and optionally retries on failure.

This is a concrete implementation — not an abstraction layer. It is intended for games and applications that need a simple, reliable client connection without managing TCP sockets directly.

## Responsibilities

1. **Initiate connections** to a remote address and port.
2. **Produce an identity** for the connected peer when the connection succeeds.
3. **Notify consumers** of connection state changes, peer connected, and connection failures.
4. **Manage reconnection** with configurable exponential backoff when enabled.
5. **Forward sends** through the current connection.

## Contract

### Connection Lifecycle

The manager transitions through the following states:

- **Disconnected** — initial state, or after explicit disconnect / failure exhaustion
- **Connecting** — a connection attempt is in progress
- **Connected** — a valid connection exists and a managed peer is available
- **Reconnecting** — a retry is in progress after a failure
- **FailedInitial** — the first connection attempt failed
- **FailedMaxRetries** — all retry attempts are exhausted

State changes fire a `StateChanged` event. Transitions follow this flow:

```
Disconnected → Connecting → Connected → Reconnecting → FailedInitial / FailedMaxRetries
```

Once in a failed state, only a new `Connect` call can reset the lifecycle.

### Reconnection

Reconnection is optional, controlled by a policy with these configurable parameters:

- **Enabled** — whether to retry automatically (default: disabled)
- **MaxAttempts** — maximum number of retry attempts
- **InitialDelay** — delay before the first retry
- **MaxDelay** — maximum delay between retries (caps exponential growth)
- **BackoffMultiplier** — multiplier applied to the delay after each failed attempt

When enabled and a connection fails, the manager applies exponential backoff between retries up to `MaxAttempts`. If all attempts fail, the state becomes `FailedMaxRetries`.

### Identity

When a connection succeeds, the manager produces a managed peer with a unique GUID identity. This identity is stable for the lifetime of the connection. On reconnect, a new identity is assigned.

The managed peer is accessible via a `CurrentPeer` property and fires connection lifecycle events (disconnect, send failure, receive failure) that the manager forwards to consumers.

### Send

Packets are sent through the current connection. If no connection exists (disconnected state), the send is a no-op.

### Thread Safety

All public methods are synchronized. Events fire on the calling thread (the thread that triggered the state change or error).

## What Is Not Included

- **Packet dispatch loop:** the consumer calls `Receive()` on the managed peer repeatedly
- **Authentication:** handled by the application after connection
- **Multiple connections:** this manager handles one connection at a time




