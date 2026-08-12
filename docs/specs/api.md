# DuneNetworkingApplicationInfrastructure — API Reference

Application-layer building blocks for the DuneNetworking library. Three projects, each referencing only what it needs:

```
DuneApplication  — shared abstractions (interfaces + concrete types)
DuneClient       — client connection manager
DuneServer       — server facade + four-thread pipeline with callback-chained I/O
```

All three reference `DunePresentation` from the sibling DuneNetworking library.

***

## Contents

### DuneApplication

* [`IManagedPeer`](#imanagedpeer)
* [`DuneManagedPeer`](#dunemanagedpeer)
* [`IPeerManager`](#ipeermanager)
* [`IConnectionManager`](#iconnectionmanager)
* [`ISession`](#isession)
* [`ISessionManager`](#isessionmanager)
* [`ICorrelatedPacket`](#icorrelatedpacket)
* [`CorrelatedPacketBase`](#correlatedpacketbase)
* [`ICorrelationStrategy`](#icorrelationstrategy)
* [`RequestCorrelator`](#requestcorrelator)
* [`CorrelationRequest`](#correlationrequest)
* [`CorrelationResult<T>`](#correlationresult)
* [`CorrelationFailureReason`](#correlationfailurereason)
* [`ReconnectPolicy`](#reconnectpolicy)
* [`ConnectionState`](#connectionstate)
* [`DisconnectReason`](#disconnectreason)
* [`SessionState`](#sessionstate)

### DuneClient

* [`DuneClient`](#duneclient)

### DuneServer

* [`DuneServer`](#duneserver)
* [`DuneCorrelatorManager`](#dunecorrelatormanager)
* [`DuneServerPipeline`](#duneserverpipeline)
* [`DunePeerManager`](#dunepeermanager)
* [`DuneSessionManager`](#dunesessionmanager)
* [`DuneSession`](#dunesession)

***

## DuneApplication

Shared abstractions for peer management, session grouping, and request-response correlation.

***

### `IManagedPeer`

Wraps a raw `IPeer` with persistent identity and lifecycle metadata.

**Namespace:** `DuneApplication.Peer.Interfaces`

```C#
interface IManagedPeer : IDisposable
```

#### Properties

| Property        | Type                              | Description                                                    |
| --------------- | --------------------------------- | -------------------------------------------------------------- |
| `PeerId`        | `Guid`                            | Stable unique identity. Assigned at creation, never changes.   |
| `Peer`          | `IPeer`                           | The underlying presentation-layer peer.                        |
| `IsConnected`   | `bool`                            | `true` while the underlying connection is active.              |
| `ConnectedAt`   | `DateTime`                        | UTC time the connection was established.                       |
| `Uptime`        | `TimeSpan`                        | Elapsed time since connection. Zero if disconnected.           |
| `Metadata`      | `IDictionary<string, object?>`    | Consumer-defined key-value store (player name, team, rank).    |

#### Methods

| Method                               | Description                                     |
| ------------------------------------ | ----------------------------------------------- |
| `DisconnectAsync(DisconnectReason)`  | Graceful disconnect. Stores reason in metadata. |
| `EnqueueSend(IPacket, Segment, int)` | Queues an outbound packet on the peer's send loop. Default implementation releases the segment. |
| `ArmReceive()`                       | Arms (or re-arms) the receive loop. Default no-op. |
| `Dispose()`                          | Disposes the underlying peer. Idempotent.       |

**See also:** [`DuneManagedPeer`](#dunemanagedpeer), [`IPeer`](https://github.com/anthropics/DuneNetworking/blob/main/docs/specs/api.md#ipeer)

***

### `DuneManagedPeer`

Concrete managed peer. Wraps a raw peer with a stable GUID identity, connection timestamp, uptime, and a mutable metadata dictionary. Does not maintain arm flags — the Transport owns `ReceiveArmed` and `SendArmed` as the single source of truth.

**Namespace:** `DuneApplication.Peer`

```C#
new DuneManagedPeer(IPeer peer, IDiagnosticWriter? diagnostics = null)
```

| Parameter     | Type                  | Description                                         |
| ------------- | --------------------- | --------------------------------------------------- |
| `peer`        | `IPeer`               | Must not be null.                                    |
| `diagnostics` | `IDiagnosticWriter?`  | Optional diagnostic writer. Defaults to no-op.       |

Implements `IManagedPeer`.

**See also:** [`IManagedPeer`](#imanagedpeer), [`DuneServerPipeline`](#duneserverpipeline)

***

### `IPeerManager`

Server-side peer collection with lookup and disconnect operations.

**Namespace:** `DuneApplication.Peer.Interfaces`

```C#
interface IPeerManager : IDisposable
```

#### Properties

| Property | Type                                 | Description                     |
| -------- | ------------------------------------ | ------------------------------- |
| `Peers`  | `IEnumerable<IManagedPeer>`          | All connected managed peers.    |
| `PeerCount` | `int`                              | Number of connected peers.      |

#### Methods

| Method                                                             | Returns                   | Description                                                                                      |
| ------------------------------------------------------------------ | ------------------------- | ------------------------------------------------------------------------------------------------ |
| `GetPeer(Guid peerId)`                                             | `IManagedPeer?`           | Lookup by identity. Returns null if not found.                                                   |
| `FindByPredicate(Predicate<IManagedPeer> predicate)`               | `IManagedPeer?`           | First peer matching the predicate. Returns null if none.                                         |
| `FindByPredicateAll(Predicate<IManagedPeer> predicate)`            | `IReadOnlyCollection<IManagedPeer>` | All peers matching the predicate.                     |
| `DisconnectPeer(Guid peerId, DisconnectReason reason)`             | `void`                    | Fires `PeerDisconnected`, then disconnects and disposes.                                         |
| `DisconnectAll(DisconnectReason reason)`                           | `void`                    | Disconnects all peers. Fires `PeerDisconnected` for each.                                        |

#### Events

| Event                | Signature                                        | Description                                         |
| -------------------- | ------------------------------------------------ | --------------------------------------------------- |
| `PeerConnected`      | `Action<IManagedPeer>`                           | Fires when a peer is added.                         |
| `PeerDisconnected`   | `Action<IManagedPeer, DisconnectReason>`         | Fires on disconnect, before the peer is disposed.   |

**> **Invariant:** a peer in the collection is connected. `PeerDisconnected` fires after removal from the collection but before disposal — the peer object is live and inspectable.**

***

### `IConnectionManager`

Client-side connection lifecycle manager with optional automatic reconnection.

**Namespace:** `DuneApplication.Peer.Interfaces`

```C#
interface IConnectionManager : IDisposable
```

#### Properties

| Property           | Type                     | Description                                                    |
| ------------------ | ------------------------ | -------------------------------------------------------------- |
| `State`            | `ConnectionState`        | Current connection state.                                      |
| `CurrentPeer`      | `IManagedPeer?`          | The active managed peer. Null if not connected.                |
| `ReconnectPolicy`  | `ReconnectPolicy`        | Configurable exponential backoff for automatic reconnection.   |

#### Methods

| Method                                  | Description                                        |
| --------------------------------------- | -------------------------------------------------- |
| `Connect(string address, int port)`     | Initiates TCP connection.                           |
| `Disconnect()`                          | Graceful disconnect.                               |

#### Events

| Event              | Signature                      | Description                                  |
| ------------------ | ------------------------------ | -------------------------------------------- |
| `StateChanged`     | `Action<ConnectionState>`      | Fires on every state transition.             |
| `PeerConnected`    | `Action<IManagedPeer>`         | Fires when a peer is produced.               |
| `PeerDisconnected` | `Action<SocketError>`          | Fires on disconnect (error or graceful).     |

**See also:** [`DuneClient`](#duneclient), [`ConnectionState`](#connectionstate)

***

### `ISession`

Peer grouping with shared context and lifecycle events.

**Namespace:** `DuneApplication.Session.Interfaces`

```C#
interface ISession : IDisposable
```

#### Properties

| Property    | Type                                | Description                                     |
| ----------- | ----------------------------------- | ----------------------------------------------- |
| `SessionId` | `Guid`                              | Unique session identity.                        |
| `Name`      | `string`                            | Human-readable session name.                    |
| `State`     | `SessionState`                      | Current lifecycle state.                        |
| `Peers`     | `IEnumerable<IManagedPeer>`         | All peers currently in the session.             |
| `PeerCount` | `int`                               | Number of peers in the session.                 |
| `Metadata`  | `IDictionary<string, object?>`      | Consumer-defined key-value store.               |

#### Methods

| Method                                  | Returns             | Description                                               |
| --------------------------------------- | ------------------- | --------------------------------------------------------- |
| `AddPeer(IManagedPeer peer)`            | `void`              | Adds a peer to the session. Fires `PeerJoined`.           |
| `RemovePeer(IManagedPeer peer)`         | `bool`              | Removes a peer. Returns true if removed. Fires `PeerLeft`.|
| `ContainsPeer(Guid peerId)`             | `bool`              | Checks if a peer is in this session.                      |

#### Events

| Event               | Signature                                  | Description                                                 |
| --------------- | ------------------------------------------ | ---------------------------------------------------- |
| `StateChanged`  | `Action<SessionState>`                     | Fires on state transition.                           |
| `PeerJoined`    | `Action<IManagedPeer>`                     | Fires when a peer joins.                             |
| `PeerLeft`      | `Action<IManagedPeer>`                     | Fires when a peer leaves.                            |
| `SessionDestroyed` | `Action<ISession>`                      | Fires when the session is destroyed.                 |

**> **Invariant:** a peer can appear in at most one session at a time. The session manager enforces this.**

***

### `ISessionManager`

Creates, destroys, and queries sessions. Assigns and moves peers.

**Namespace:** `DuneApplication.Session.Interfaces`

```C#
interface ISessionManager : IDisposable
```

#### Methods

| Method                                                               | Returns        | Description                                                                                   |
| -------------------------------------------------------------------- | -------------- | --------------------------------------------------------------------------------------------- |
| `Create(string name, IDictionary<string, object?>? metadata = null)` | `ISession`     | Creates a new session with the given name.                                                    |
| `Destroy(Guid sessionId)`                                            | `void`         | Destroys a session. Removes all peers from it.                                                |
| `GetSession(Guid sessionId)`                                         | `ISession?`    | Lookup by ID.                                                                                 |
| `GetSessionByName(string name)`                                      | `ISession?`    | Lookup by name. Returns null if not found.                                                    |
| `AddPeerToSession(Guid peerId, Guid sessionId)`                      | `void`         | Adds a peer to a session. If already in a session, implicitly moves it. Fires `PeerMoved`.     |
| `RemovePeerFromSession(Guid peerId)`                                 | `void`         | Removes a peer from its current session.                                                      |
| `MovePeer(Guid peerId, Guid newSessionId)`                           | `void`         | Moves a peer from its current session to a new one.                                           |
| `GetSessionForPeer(Guid peerId)`                                     | `ISession?`    | Gets the session a peer belongs to.                                                           |

#### Properties

| Property      | Type                              | Description                                  |
| ------------- | --------------------------------- | -------------------------------------------- |
| `Sessions`    | `IEnumerable<ISession>`           | All active sessions.                          |
| `SessionCount`| `int`                             | Number of active sessions.                    |

#### Events

| Event         | Signature                                       | Description                                       |
| ------------- | ----------------------------------------------- | ------------------------------------------------- |
| `PeerJoined`  | `Action<IManagedPeer, ISession>`                 | Fires when a peer joins a session.                |
| `PeerLeft`    | `Action<IManagedPeer, ISession>`                 | Fires when a peer leaves a session.               |
| `PeerMoved`   | `Action<IManagedPeer, ISession, ISession>`       | Fires when a peer moves from one session to another. |

**See also:** [`DuneSessionManager`](#dunesessionmanager)

***

### `ICorrelatedPacket`

Marker interface for packets that participate in request-response correlation.

**Namespace:** `DuneApplication.RequestResponse.Interfaces`

```C#
interface ICorrelatedPacket : IPacket
```

#### Properties

| Property         | Type           | Description                                         |
| ---------------- | -------------- | --------------------------------------------------- |
| `CorrelationId`  | `Guid`         | Unique identifier for matching requests to responses.|

***

### `CorrelatedPacketBase<T>`

Abstract base class implementing `ICorrelatedPacket`. Generates a unique correlation ID on construction.

**Namespace:** `DuneApplication.RequestResponse`

```C#
abstract class CorrelatedPacketBase<T> : ICorrelatedPacket where T : IPacket
```

Generates a correlation ID using an internal sequence. Subclasses provide the `PacketId` and field serialization.

**Example:**

```C#
public class LoginRequest : CorrelatedPacketBase<LoginRequest>
{
    public override ushort PacketId => 0x0004;
    public string Username { get; set; }
    public string AuthToken { get; set; }

    public override void WriteFieldsToBuffer(Span<byte> buf, out int written) { ... }
    public override bool ReadFieldsFromBuffer(ReadOnlySpan<byte> buf, int length) { ... }
}
```

***

### `ICorrelationStrategy`

Defines how correlation IDs are generated and matched.

**Namespace:** `DuneApplication.RequestResponse.Interfaces`

```C#
interface ICorrelationStrategy
```

#### Methods

| Method                                         | Returns | Description                                             |
| ---------------------------------------------- | ------- | ------------------------------------------------------- |
| `GenerateCorrelationId(ICorrelatedPacket request)` | `Guid` | Generates a unique correlation ID from the request packet.|
| `Matches(ICorrelatedPacket request, ICorrelatedPacket response)` | `bool` | Whether this response matches the request. |

**Default:** `CorrelationStrategy` uses `Guid.NewGuid()` for ID generation and always matches.

***

### `RequestCorrelator`

Concrete implementation of request-response correlation. Wraps a peer, tracks pending requests, matches responses by correlation ID.

**Namespace:** `DuneApplication.RequestResponse`

```C#
new RequestCorrelator(IPeer peer, ICorrelationStrategy? strategy = null, IDiagnosticWriter? diagnostics = null)
```

| Parameter    | Type                           | Description                                      |
| ------------ | ------------------------------ | ------------------------------------------------ |
| `peer`       | `IPeer`                        | The peer to send through and receive from.       |
| `strategy`   | `ICorrelationStrategy?`        | Custom strategy. Falls back to `CorrelationStrategy`. |
| `diagnostics`| `IDiagnosticWriter?`           | Structured diagnostic writer. Falls back to no-op.|

#### Properties

| Property              | Type                                | Description                              |
| --------------------- | ----------------------------------- | ---------------------------------------- |
| `PendingRequests`     | `IReadOnlyCollection<CorrelationRequest>`| All pending requests.               |

#### Methods

| Method                                                                 | Returns | Description                                                     |
| ---------------------------------------------------------------------- | ------- | --------------------------------------------------------------- |
| `RegisterCorrelation<TReq, TRes>()`                                    | `void`  | Registers a request-response type pair.                         |
| `SendRequest<TReq, TRes>(TReq request, TimeSpan timeout, Action<CorrelationResult<TRes>> callback)` | `CorrelationRequest` | Sends a request, registers a callback, and returns a tracking object.|
| `CancelRequest(Guid correlationId)`                                     | `bool`  | Cancels a pending request by correlation ID.                     |
| `ClearPendingRequests()`                                               | `void`  | Cancels all pending requests.                                    |
| `OnResponse(ICorrelatedPacket packet)`                                 | `void`  | Feeds an incoming response to the correlator. Called on receive. |
| `OnConnectionLost()`                                                   | `void`  | Marks all pending requests as failed (connection lost).           |
| `ProcessTimeouts(DateTimeOffset now)`                                  | `void`  | Checks for and fires timeout callbacks.                          |
| `Dispose()`                                                            | `void`  | Disposes pending requests and cancels timers.                     |

#### Events

| Event                | Signature                              | Description                                  |
| -------------------- | -------------------------------------- | -------------------------------------------- |
| `OnRequestTimeout`   | `Action<ICorrelatedPacket>`            | Fires when a request times out.              |
| `OnResponseReceived` | `Action<ICorrelatedPacket>`            | Fires when a matched response arrives.       |

#### Fields

| Field                   | Type                              | Description                                              |
| ----------------------- | --------------------------------- | -------------------------------------------------------- |
| `ExternalSendCallback`  | `Action<ICorrelatedPacket>?`      | Optional: override send path for pipeline integration.   |

**Example — pipeline integration:**

```C#
var correlator = new RequestCorrelator(peer);
correlator.ExternalSendCallback = packet => pipeline.EnqueueSerialize(peerId, packet);
correlator.RegisterCorrelation<LoginRequest, LoginResponse>();
correlator.SendRequest<LoginRequest, LoginResponse>(login, TimeSpan.FromSeconds(5), result =>
{
    if (result.Success) Log(result.Response.Message);
});
```

***

### `CorrelationRequest`

Tracks a pending request awaiting a response.

**Namespace:** `DuneApplication.RequestResponse`

| Property        | Type              | Description                                  |
| --------------- | ----------------- | -------------------------------------------- |
| `CorrelationId` | `Guid`            | Unique identifier.                           |
| `Request`       | `ICorrelatedPacket` | The original request packet.               |
| `Response`      | `ICorrelatedPacket?` | The received response (null if pending).  |
| `IsCompleted`   | `bool`            | `true` if matched or timed out.              |
| `SentAt`        | `DateTime`        | UTC time the request was sent.               |
| `PendingTime`   | `TimeSpan`        | Time since sent.                             |

***

### `CorrelationResult<T>` {#correlationresult}

The outcome of a request-response correlation attempt.

**Namespace:** `DuneApplication.RequestResponse`

| Property           | Type       | Description                                             |
| ------------------ | ---------- | ------------------------------------------------------- |
| `Success`          | `bool`     | `true` if the response was matched.                     |
| `Response`         | `T?`       | The response packet (null on failure).                  |
| `CorrelationId`    | `Guid`     | The correlation ID used.                                |
| `Elapsed`          | `TimeSpan` | Time from send to response/timeout.                     |
| `FailureReason`    | `CorrelationFailureReason` | Why it failed (if `Success` is false).       |

***

### `CorrelationFailureReason`

Reason codes for failed correlations.

**Namespace:** `DuneApplication.RequestResponse`

| Value             | Meaning                                                    |
| ----------------- | ---------------------------------------------------------- |
| `Timeout`         | The request exceeded its timeout.                          |
| `ConnectionLost`  | The connection was lost before a response arrived.         |
| `SerializationError` | Serialization failed during request send or response decode.|
| `Mismatch`        | A response arrived with no matching pending request.       |
| `Cancelled`       | The request was explicitly cancelled.                      |

***

### `ReconnectPolicy`

Configurable exponential backoff for automatic reconnection.

**Namespace:** `DuneApplication.Peer`

```C#
new ReconnectPolicy(bool enabled = false, int maxAttempts = 5,
    TimeSpan initialDelay = null, TimeSpan maxDelay = null, double backoffMultiplier = 2.0)
```

| Property              | Type           | Description                                    |
| --------------------- | -------------- | ---------------------------------------------- |
| `Enabled`             | `bool`         | Whether to retry automatically.                |
| `MaxAttempts`         | `int`          | Maximum retry attempts.                        |
| `InitialDelay`        | `TimeSpan`     | Delay before first retry (default: 1 second).  |
| `MaxDelay`            | `TimeSpan`     | Maximum delay between retries (default: 30s).  |
| `BackoffMultiplier`   | `double`       | Multiplier applied per failed attempt.         |

***

### `ConnectionState`

Client connection lifecycle states.

**Namespace:** `DuneApplication.Peer`

| Value              | Description                                                 |
| ------------------ | ----------------------------------------------------------- |
| `Disconnected`     | Initial state or after explicit disconnect.                 |
| `Connecting`       | A connection attempt is in progress.                        |
| `Connected`        | A valid connection exists.                                  |
| `Reconnecting`     | A retry is in progress after failure.                       |
| `FailedInitial`    | The first connection attempt failed.                        |
| `FailedMaxRetries` | All retry attempts are exhausted.                           |

***

### `DisconnectReason`

Reason codes for peer disconnection.

**Namespace:** `DuneApplication.Peer`

| Value                  | Description                                           |
| ---------------------- | ----------------------------------------------------- |
| `None`                 | Graceful disconnect.                                  |
| `ServerShutdown`       | Server initiated shutdown.                            |
| `Kick`                 | Server-initiated removal.                             |
| `Timeout`              | No activity for the configured period.                |
| `AuthenticationFailed` | Login/token validation failed.                        |
| `ProtocolError`        | Malformed or unexpected data.                         |
| `ServerFull`           | Connection limit reached.                             |
| `Custom`               | Application-defined reason.                           |

***

### `SessionState`

Session lifecycle states.

**Namespace:** `DuneApplication.Session`

| Value         | Description                                              |
| ------------- | -------------------------------------------------------- |
| `Created`     | Session was created but not yet active.                  |
| `Active`      | Session is accepting peers.                              |
| `Ending`      | Session is winding down (peers cannot join).             |
| `Destroyed`   | Session is gone, peers removed.                          |

***

## DuneClient

***

### `DuneClient`

Concrete client connection manager. Wraps `PeerClient` with identity assignment, state tracking, and automatic reconnection.

**Namespace:** `DuneClient`

```C#
new DuneClient()
new DuneClient(PacketRegistry registry)
new DuneClient(PacketRegistry registry, Func<IPacketEncryptor>? encryptor, IDiagnosticWriter? diagnostics)
```

| Parameter     | Type                         | Description                                     |
| ------------- | ---------------------------- | ----------------------------------------------- |
| `registry`    | `PacketRegistry?`            | Shared packet registry. Creates one if null.    |
| `encryptor`   | `Func<IPacketEncryptor>?`    | Per-connection encryptor factory.               |
| `diagnostics` | `IDiagnosticWriter?`         | Optional diagnostic writer. Defaults to no-op.  |

Implements `IConnectionManager`.

#### State Machine

```
Disconnected -> Connecting -> Connected
                                     |
Reconnecting -> FailedMaxRetries
       ^               |
       |               +-> FailedInitial
```

#### Usage

```C#
var registry = new PacketRegistry();
registry.RegisterHandler<PongResponse>(0x0002, HandlePong);

var client = new DuneClient(registry);
client.ReconnectPolicy = new ReconnectPolicy(true, 5);
client.StateChanged += state => Log(state);
client.PeerConnected += peer =>
{
    // wire transport events, send login, etc.
};
client.Connect("127.0.0.1", 5000);
```

**> **Invariant:** at most one `IManagedPeer` exists at any time. On reconnect, a new peer replaces the old one.**

***

## DuneServer

***

### `DuneServer`

Server facade. Composes `PeerServer`, `DunePeerManager`, `DuneSessionManager`, and `DuneServerPipeline`. Uses a dedicated setup thread for connection wiring — `OnServerPeerConnected` queues to a bounded channel, the setup thread performs all wiring work. `PeerManager.PeerDisconnected` drives session and correlator cleanup.

**Namespace:** `DuneServer`

```C#
new DuneServer()
```

Creates a default session named "default". On `StartPipeline()`, starts the four-thread pipeline (Connection, S&C, Processing, Supervisor) and the dedicated setup thread for connection wiring.

#### Properties

| Property           | Type                      | Description                                       |
| ------------------ | ------------------------- | ------------------------------------------------- |
| `PeerServer`       | `PeerServer`              | The underlying peer factory.                       |
| `PeerManager`      | `IPeerManager`            | The peer collection.                              |
| `SessionManager`   | `ISessionManager`         | The session manager.                              |
| `DefaultSession`   | `ISession`                | The default session for new connections.          |
| `Pipeline`         | `DuneServerPipeline`      | The four-thread pipeline with callback-chained I/O.|

#### Methods

| Method                                                    | Description                                              |
| --------------------------------------------------------- | -------------------------------------------------------- |
| `StartListening(string address, int port)`                 | Binds the server socket.                                 |
| `StopListening()`                                          | Closes the listening socket.                             |
| `AcceptConnection()`                                       | Begins an async accept.                                  |
| `StartPipeline()`                                          | Starts the pipeline threads (Connection, S&C, Processing, Supervisor) and the dedicated setup thread for connection wiring. |
| `DisconnectPeer(Guid peerId, DisconnectReason reason)`     | Disconnects a peer by ID.                                |
| `Stop()`                                                   | Unwires `PeerServer`, disconnects all peers, completes the setup channel, cancels the setup thread, and stops the pipeline. Idempotent. |
| `Dispose()`                                                | Calls `Stop()`, waits for the setup thread to finish, then disposes all components. Idempotent. |
| `DisposeAsync()`                                           | Graceful async disposal: unwires, disconnects, completes the setup channel, waits for setup thread and pipeline drain, best-effort cleanup. Idempotent. |

#### Events

None. Connection events are fired exclusively through `PeerManager.PeerConnected` and `PeerManager.PeerDisconnected`. Derived classes subscribe to `PeerManager.PeerConnected` in their constructor.

**> **Connection wiring:** `DuneServer.OnServerPeerConnected` creates a `DuneManagedPeer`, calls `PeerManager.AddPeerSilent()` (no event), and queues to the setup channel. The dedicated setup thread reads from the channel and invokes `SetupPeer` — assigns the default session, wires the pipeline, creates a correlator, wires callbacks, arms receive, and fires `PeerManager.PeerConnected` via `FirePeerConnected()`. When no setup thread is running (e.g., tests), `SetupPeer` is called directly. `PeerManager.PeerDisconnected` drives session and correlator cleanup. The socket's `OnDisconnected` callback unwires transport handlers and calls `RemovePeer`. `Transport.ReceiveArmed` / `SendArmed` are the single source of truth — the Transport sets/clears them, the pipeline reads them.**

***

### `DuneCorrelatorManager`

Manages per-peer request correlators with explicit constructor dependencies — no pipeline internals access.

**Namespace:** `DuneServer`

```C#
new DuneCorrelatorManager(CancellationTokenSource shutdownCts, IPeerManager peerManager,
    IDiagnosticWriter diagnostics, Action<Guid, IPacket> enqueueSerialize)
```

| Parameter            | Type                         | Description                                      |
|----------------------|------------------------------|--------------------------------------------------|
| `shutdownCts`        | `CancellationTokenSource`    | Pipeline shutdown token source.                  |
| `peerManager`        | `IPeerManager`               | Peer lookup for correlator creation.             |
| `diagnostics`        | `IDiagnosticWriter`          | Error logging.                                   |
| `enqueueSerialize`   | `Action<Guid, IPacket>`      | Callback to enqueue packets for serialization.   |

#### Methods

| Method                                        | Returns               | Description                                                |
|-----------------------------------------------|-----------------------|------------------------------------------------------------|
| `WirePeer(IManagedPeer managed)`              | `void`                | Injects pipeline cancellation token into the managed peer. |
| `GetOrCreateCorrelator(Guid peerId)`          | `IRequestCorrelator?` | Creates or retrieves a correlator. Returns null after shutdown. |
| `RemoveCorrelator(Guid peerId)`               | `void`                | Removes and disposes a peer's correlator.                  |
| `CleanupAll()`                                | `void`                | Fails all pending requests with `ConnectionLost` and disposes all correlators. Idempotent. |

***

### `DuneServerPipeline`

Four-thread pipeline with callback-chained send and receive.

**Namespace:** `DuneServer`

```C#
new DuneServerPipeline(IPeerManager peerManager, ISessionManager sessionManager, ISession defaultSession,
    Func<Guid, IPacket, bool>? packetHandler = null, ...)
```

#### Methods

| Method                                          | Description                                               |
| ----------------------------------------------- | --------------------------------------------------------- |
| `Start(PeerServer peerServer)`                   | Starts all pipeline threads (Connection, S&C, Processing, Supervisor).                                  |
| `Stop()`                                         | Cancels shutdown token, unwires events, cleans up correlators, completes channels. Does not disconnect peers — that is `DuneServer`'s responsibility via `DisconnectAll`. |
| `StopAsync()`                                    | Calls `Stop()`, then waits for all pipeline tasks to drain.    |
| `EnqueueDeserialize(Guid peerId, Segment seg)`  | Enqueues a received segment for the S&C thread.           |
| `EnqueueSerialize(Guid peerId, IPacket packet)`  | Enqueues a packet for serialization.                      |
| `RequestReceiveArm(Guid peerId)`                 | Asks the supervisor to arm receive for a peer.            |
| `WirePeer(IManagedPeer peer)`                    | Wires the peer into the pipeline (cancellation token, send-loop notification). |
| `GetOrCreateCorrelator(Guid peerId)`             | Gets or creates a `RequestCorrelator` for a peer.         |
| `RemoveCorrelator(Guid peerId)`                  | Removes and disposes a peer's correlator.                 |

#### Thread Layout

| Thread | Name              | What It Does                                                     |
| ------ | ----------------- | ---------------------------------------------------------------- |
| 0      | Connection        | Semaphore-gated accept loop; completion runs on whichever thread SAEA fires, signals via semaphore |
| 1      | Serialization & Cryptography | Decrypt/deserialize inbound (releases segment), serialize/encrypt outbound (enqueues to per-peer send queue). |
| 2      | Processing        | Type dispatch, correlator matching, handler invocation.           |
| 3      | Supervisor        | Wake-on-demand: arms receives and handles recoverable receive failures. Never polls. |

**Callback-chained I/O (no dedicated threads):**

- **Receive:** `OnPacketReceived` callback enqueues the segment and immediately re-arms `ReceiveAsync`. Supervisor only re-arms on recoverable failure.
- **Send:** Per-peer loop on `DuneManagedPeer`. `EnqueueSend` arms directly. `OnPacketSent` re-arms the next item. `OnPacketSendFailed` retries transient errors or releases on terminal. Self-terminates when queue drains.

***

### `DunePeerManager`

Concrete `IPeerManager` with `ConcurrentDictionary` backing.

**Namespace:** `DuneServer`

```C#
new DunePeerManager()
```

#### Extra Methods

| Method                                                  | Description                                                  |
| ------------------------------------------------------- | ------------------------------------------------------------ |
| `AddPeer(IManagedPeer peer)`                            | Adds a peer and fires `PeerConnected`.                       |
| `AddPeerSilent(IManagedPeer peer)`                      | Adds a peer without firing `PeerConnected`. Used by the setup thread path — the event is deferred until all wiring completes. |
| `RemovePeer(IManagedPeer peer, DisconnectReason)`       | Removes from the collection and fires `PeerDisconnected`. Does not dispose — used for socket disconnects where the peer is still alive. |
| `TryRemove(Guid peerId, out IManagedPeer? peer)`        | Removes without firing `PeerDisconnected`. Used for connection rejection when the peer was registered silently but cannot be set up. |
| `DisconnectAll(DisconnectReason reason)`                | Disconnects all peers via `DisconnectPeer`. Fires `PeerDisconnected` for each. |
| `MaxPeers`                                             | Maximum simultaneous connections. Defaults to `int.MaxValue`. |

***

### `DuneSessionManager`

Concrete `ISessionManager` with `ConcurrentDictionary` backing.

**Namespace:** `DuneServer`

```C#
new DuneSessionManager(IPeerManager peerManager)
```

Uses `IPeerManager` to look up peers for `AddPeerToSession` and `MovePeer`. `RemovePeerFromSession` resolves the peer from the session's own membership — it does not depend on the peer manager. Fires `PeerJoined`, `PeerLeft`, and `PeerMoved` events.

***

### `DuneSession`

Concrete `ISession` with lifecycle management.

**Namespace:** `DuneServer`

```C#
new DuneSession(string name, IDictionary<string, object?>? metadata = null)
```

#### Extra Methods

| Method               | Description                                             |
| -------------------- | ------------------------------------------------------- |
| `Activate()`         | Transitions to `Active` state. Fires `StateChanged`.    |
| `End()`              | Transitions to `Ending` state. Fires `StateChanged`.     |
| `Destroy()`           | Transitions to `Destroyed` state. Fires `StateChanged` and `SessionDestroyed`. Idempotent. |
| `Dispose()`          | Calls `Destroy()`.                                       |

***

## Data Flow

### Server Peer Connection

```
PeerServer accepts connection
  -> DuneServer.OnServerPeerConnected creates DuneManagedPeer
  -> PeerManager.AddPeerSilent() -> no event (IOCP thread, must return fast)
  -> Queue to setup channel (or call SetupPeer directly if no setup thread)
      -> Setup thread (or synchronous path):
         -> SessionManager.AddPeerToSession(peer, default) -> fires PeerJoined
         -> Pipeline.WirePeer() -> injects cancellation token
         -> Pipeline.GetOrCreateCorrelator() -> creates RequestCorrelator
         -> WirePeerCallbacks() -> wires OnPacketReceived, OnPacketReceiveFailed, OnDisconnected
         -> Pipeline.RequestReceiveArm() -> arms initial receive
         -> PeerManager.FirePeerConnected() -> fires PeerManager.PeerConnected
```

### Server Peer Disconnection (socket)

```
Socket closes -> OnDisconnected callback
  -> unwire transport OnPacketReceived / OnPacketReceiveFailed
  -> PeerManager.RemovePeer(peer, reason) -> fires PeerDisconnected
      -> DuneServer.PeerDisconnected handler:
         -> SessionManager.RemovePeerFromSession(peerId)
         -> Pipeline.RemoveCorrelator(peerId)
      -> DemoServer.PeerDisconnected handler:
         -> metrics, logging
```

### Server Shutdown

```
DuneServer.Stop() / Dispose() / DisposeAsync()
  -> Unwire PeerServer.OnPeerConnected -> no new connections processed
  -> PeerManager.DisconnectAll(reason) -> DisconnectPeer per peer
      -> fires PeerDisconnected -> session + correlator cleanup
      -> DisconnectAsync + Dispose per peer
  -> Complete setup channel -> setup thread drains remaining peers or exits
  -> Cancel setup CTS -> setup thread exits WaitToReadAsync
  -> Pipeline.Stop() -> cancel, unwire, complete channels
  -> (Dispose) wait for setup thread task to complete
```

### Inbound Packet (Server)

```
Transport SAEA callback fires
  -> Transport.ProcessReceive() completes two-phase receive, clears _receiveInFlight
  -> OnPacketReceived event fires with segment
  -> Pipeline handler: EnqueueDeserialize(peerId, segment) -> DeserializeChannel
    -> immediately re-arms ReceiveAsync (callback-chained)
  -> S&C thread: DecryptAndDeserialize(segment) — segment released inside
    -> returns (packet, handler)
    -> enqueues to ProcessChannel
  -> Processing thread: calls handler(packet)
    -> if ICorrelatedPacket: feeds correlator, fires callback
    -> if business logic: enqueues response to SerializeChannel
  -> S&C thread: SerializeAndEncrypt(response) — rents new segment
    -> calls DuneManagedPeer.EnqueueSend(peer, packet, segment, size)
  -> Send (callback-chained, no thread):
    -> EnqueueSend arms directly via ArmSend()
    -> Transport.SendAsync() -> socket
      -> success: Transport releases segment, OnPacketSent re-arms next
      -> failure: OnPacketSendFailed retries transient or releases + re-arms
```

### Client Connection

```
DuneClient.Connect(address, port)
  -> State = Connecting
  -> PeerClient.ConnectAsync()
    -> on success:
      -> new DuneManagedPeer(peer)
      -> wire OnDisconnected
      -> State = Connected
      -> fire PeerConnected
    -> on failure:
      -> State = Reconnecting (or FailedInitial)
      -> fire PeerDisconnected
      -> schedule reconnect (if policy enabled)
```

### Request-Response (Client)

```
App calls correlator.SendRequest<TReq, TRes>(request, timeout, callback)
  -> correlator generates CorrelationId
  -> correlator registers pending request
  -> request sent through peer (or ExternalSendCallback on server)

On receive callback:
  -> peer.DecryptAndDeserialize(segment)
  -> if ICorrelatedPacket: correlator.OnResponse(packet)
    -> matches by CorrelationId
    -> fires callback with CorrelationResult<TRes>

On timeout timer:
  -> correlator.ProcessTimeouts(now)
    -> fires OnRequestTimeout for expired requests
```