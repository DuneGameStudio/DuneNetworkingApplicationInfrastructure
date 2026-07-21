# DuneNetworkingApplicationInfrastructure — API Reference

Application-layer building blocks for the DuneNetworking library. Three projects, each referencing only what it needs:

```
DuneApplication  — shared abstractions (interfaces + concrete types)
DuneClient       — client connection manager
DuneServer       — server facade + five-thread pipeline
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
| `Dispose()`                          | Disposes the underlying peer. Idempotent.       |

**See also:** [`DuneManagedPeer`](#dunemanagedpeer), [`IPeer`](https://github.com/anthropics/DuneNetworking/blob/main/docs/specs/api.md#ipeer)

***

### `DuneManagedPeer`

Concrete managed peer. Wraps a raw peer with a stable GUID identity, connection timestamp, uptime, and a mutable metadata dictionary. Does not maintain arm flags — the Transport owns `ReceiveArmed` and `SendArmed` as the single source of truth.

**Namespace:** `DuneApplication.Peer`

```C#
new DuneManagedPeer(IPeer peer)
```

| Parameter | Type     | Description                    |
| --------- | -------- | ------------------------------ |
| `peer`    | `IPeer`  | Must not be null.              |

Implements `IManagedPeer`.

**See also:** [`IManagedPeer`](#imanagedpeer), [`DuneServerPipeline`](#duneserverpipeline)

***

### `IPeerManager`

Server-side peer collection with routing operations.

**Namespace:** `DuneApplication.Peer.Interfaces`

```C#
interface IPeerManager : IDisposable
```

#### Properties

| Property | Type                                 | Description                     |
| -------- | ------------------------------------ | ------------------------------- |
| `Peers`  | `IEnumerable<IManagedPeer>`          | All connected managed peers.    |

#### Methods

| Method                                                             | Returns                   | Description                                                                                      |
| ------------------------------------------------------------------ | ------------------------- | ------------------------------------------------------------------------------------------------ |
| `AddPeer(IManagedPeer peer)`                                      | `void`                    | Adds a peer. Fires `PeerConnected`.                                                              |
| `RemovePeer(IManagedPeer peer)`                                    | `bool`                    | Removes and disposes. Fires `PeerDisconnected`.                                                  |
| `FindPeerById(Guid peerId)`                                        | `IManagedPeer?`           | Lookup by identity. Returns null if not found.                                                   |
| `FindByPredicate(Func<IManagedPeer, bool> predicate)`              | `IManagedPeer?`           | First peer matching the predicate. Returns null if none.                                         |
| `DisconnectPeer(Guid peerId, DisconnectReason reason)`             | `void`                    | Initiates graceful disconnect for the given peer.                                                |
| `SendToAll(Segment segment, int packetSize)`                       | `void`                    | Broadcasts a segment to all connected peers.                                                     |
| `SendToPeer(Guid peerId, Segment segment, int packetSize)`         | `void`                    | Sends a segment to a specific peer.                                                              |

#### Events

| Event                | Signature                                        | Description                                         |
| -------------------- | ------------------------------------------------ | --------------------------------------------------- |
| `PeerConnected`      | `Action<IManagedPeer>`                           | Fires when a peer is added.                         |
| `PeerDisconnected`   | `Action<IManagedPeer, DisconnectReason>`         | Fires before a peer is removed.                     |

**> **Invariant:** a peer in the collection is connected. On disconnect, the peer is removed from the collection and `PeerDisconnected` fires before removal.**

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

Peer grouping with shared context. Supports broadcast, targeted send, and lifecycle events.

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
| `Metadata`  | `IDictionary<string, object?>`      | Consumer-defined key-value store.               |

#### Methods

| Method                                  | Description                                               |
| --------------------------------------- | --------------------------------------------------------- |
| `AddPeer(IManagedPeer peer)`            | Adds a peer to the session. Fires `PeerJoined`.           |
| `RemovePeer(IManagedPeer peer)`         | Removes a peer. Fires `PeerLeft`.                         |
| `SendToAll(Segment, int)`               | Broadcasts a segment to all session peers.                |
| `SendToPeer(Guid, Segment, int)`        | Sends a segment to a specific session peer.               |

#### Events

| Event           | Signature                                  | Description                                          |
| --------------- | ------------------------------------------ | ---------------------------------------------------- |
| `StateChanged`  | `Action<SessionState>`                     | Fires on state transition.                           |
| `PeerJoined`    | `Action<IManagedPeer>`                     | Fires when a peer joins.                             |
| `PeerLeft`      | `Action<IManagedPeer>`                     | Fires when a peer leaves.                            |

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
| `AddPeerToSession(Guid peerId, Guid sessionId)`                      | `void`         | Adds a peer to a session. If already in a session, implicitly moves it. Fires `PeerMoved`.     |
| `RemovePeerFromSession(Guid peerId)`                                 | `void`         | Removes a peer from its current session.                                                      |
| `MovePeer(Guid peerId, Guid newSessionId)`                           | `void`         | Moves a peer from its current session to a new one.                                           |
| `GetSessionForPeer(Guid peerId)`                                     | `ISession?`    | Gets the session a peer belongs to.                                                           |

#### Properties

| Property  | Type                              | Description                    |
| --------- | --------------------------------- | ------------------------------ |
| `Sessions`| `IEnumerable<ISession>`           | All active sessions.           |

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
| `CorrelationId`  | `int`          | Unique identifier for matching requests to responses.|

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
| `GenerateCorrelationId()`                      | `int`   | Generates a unique correlation ID.                      |
| `MatchResponse(ICorrelatedPacket, IRequestCorrelator)` | `bool` | Whether this response should be matched by the correlator. |

**Default:** `CorrelationStrategy` uses an atomic counter for ID generation and always matches.

***

### `RequestCorrelator`

Concrete implementation of request-response correlation. Wraps a peer, tracks pending requests, matches responses by correlation ID.

**Namespace:** `DuneApplication.RequestResponse`

```C#
new RequestCorrelator(IPeer peer, ICorrelationStrategy? strategy = null)
```

| Parameter    | Type                           | Description                                      |
| ------------ | ------------------------------ | ------------------------------------------------ |
| `peer`       | `IPeer`                        | The peer to send through and receive from.       |
| `strategy`   | `ICorrelationStrategy?`        | Custom strategy. Falls back to `CorrelationStrategy`. |

#### Properties

| Property              | Type                                | Description                              |
| --------------------- | ----------------------------------- | ---------------------------------------- |
| `PendingRequests`     | `Dictionary<int, CorrelationRequest>`| All pending requests keyed by ID.       |

#### Methods

| Method                                                                 | Returns | Description                                                     |
| ---------------------------------------------------------------------- | ------- | --------------------------------------------------------------- |
| `RegisterCorrelation<TReq, TRes>()`                                    | `void`  | Registers a request-response type pair.                         |
| `SendRequest<TReq, TRes>(TReq request, TimeSpan timeout, Action<CorrelationResult<TRes>> callback)` | `void` | Sends a request and registers a callback for the response.       |
| `CancelRequest(int correlationId)`                                      | `bool`  | Cancels a pending request by correlation ID.                     |
| `ClearPendingRequests()`                                                | `void`  | Cancels all pending requests.                                    |
| `OnResponse(ICorrelatedPacket packet)`                                  | `void`  | Feeds an incoming response to the correlator. Called on receive. |
| `OnConnectionLost()`                                                    | `void`  | Marks all pending requests as failed (connection lost).           |
| `ProcessTimeouts(DateTimeOffset now)`                                   | `void`  | Checks for and fires timeout callbacks.                          |
| `Dispose()`                                                             | `void`  | Disposes pending requests and cancels timers.                    |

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
| `CorrelationId` | `int`             | Unique identifier.                           |
| `Request`       | `ICorrelatedPacket` | The original request packet.               |
| `Response`      | `ICorrelatedPacket?` | The received response (null if pending).  |
| `IsCompleted`   | `bool`            | `true` if matched or timed out.              |
| `TimeSent`      | `DateTimeOffset`  | UTC time the request was sent.               |
| `Elapsed`       | `TimeSpan`        | Time since sent.                             |

***

### `CorrelationResult<T>` {#correlationresult}

The outcome of a request-response correlation attempt.

**Namespace:** `DuneApplication.RequestResponse`

| Property           | Type       | Description                                             |
| ------------------ | ---------- | ------------------------------------------------------- |
| `Success`          | `bool`     | `true` if the response was matched.                     |
| `Response`         | `T?`       | The response packet (null on failure).                  |
| `CorrelationId`    | `int`      | The correlation ID used.                                |
| `Elapsed`          | `TimeSpan` | Time from send to response/timeout.                     |
| `FailureReason`    | `CorrelationFailureReason` | Why it failed (if `Success` is false).       |

***

### `CorrelationFailureReason`

Reason codes for failed correlations.

**Namespace:** `DuneApplication.RequestResponse`

| Value             | Meaning                                                    |
| ----------------- | ---------------------------------------------------------- |
| `Timeout`         | The request exceeded its timeout.                          |
| `NoPendingMatch`  | A response arrived with no matching pending request.       |
| `ConnectionLost`  | The connection was lost before a response arrived.         |
| `AlreadyCompleted`| The request was already resolved when the response arrived.|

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
new DuneClient(PacketRegistry? registry = null, Func<IPacketEncryptor>? encryptor = null)
```

| Parameter    | Type                         | Description                                  |
| ------------ | ---------------------------- | -------------------------------------------- |
| `registry`   | `PacketRegistry?`            | Shared packet registry. Creates one if null. |
| `encryptor`  | `Func<IPacketEncryptor>?`    | Per-connection encryptor factory.            |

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

Server facade. Composes `PeerServer`, `DunePeerManager`, `DuneSessionManager`, and `DuneServerPipeline`.

**Namespace:** `DuneServer`

```C#
new DuneServer()
```

Creates a default session named "default" and starts a five-thread pipeline on `StartPipeline()`.

#### Properties

| Property           | Type                      | Description                                       |
| ------------------ | ------------------------- | ------------------------------------------------- |
| `PeerServer`       | `PeerServer`              | The underlying peer factory.                       |
| `PeerManager`      | `IPeerManager`            | The peer collection.                              |
| `SessionManager`   | `ISessionManager`         | The session manager.                              |
| `DefaultSession`   | `ISession`                | The default session for new connections.          |
| `Pipeline`         | `DuneServerPipeline`      | The five-thread pipeline.                         |

#### Methods

| Method                                                    | Description                                              |
| --------------------------------------------------------- | -------------------------------------------------------- |
| `StartListening(string address, int port)`                 | Binds the server socket.                                 |
| `StopListening()`                                          | Closes the listening socket.                             |
| `AcceptConnection()`                                       | Begins an async accept.                                  |
| `StartPipeline()`                                          | Starts all five pipeline threads.                        |
| `DisconnectPeer(Guid peerId, DisconnectReason reason)`     | Disconnects a peer by ID.                                |
| `Dispose()`                                                | Stops pipeline, disposes all components. Idempotent.     |

**> **Connection wiring:** `DuneServer` wires receive and disconnect callbacks once per connection. The pipeline wires send callbacks per-send (inside `Task.Run`) to avoid duplicate handlers. `Transport.ReceiveArmed` / `SendArmed` are the single source of truth — the Transport sets/clears them, the pipeline reads them.**

***

### `DuneServerPipeline`

Five-thread pipeline implementation.

**Namespace:** `DuneServer`

```C#
new DuneServerPipeline(DunePeerManager peerManager, DuneSessionManager sessionManager, ISession defaultSession)
```

#### Methods

| Method                                          | Description                                               |
| ----------------------------------------------- | --------------------------------------------------------- |
| `Start(PeerServer peerServer)`                   | Starts all five threads.                                  |
| `StopAsync()`                                    | Cancels threads, completes channels, drains remaining.    |
| `EnqueueDeserialize(Guid peerId, Segment seg)`  | Enqueues a received segment for the S&C thread.           |
| `EnqueueSerialize(Guid peerId, IPacket packet)`  | Enqueues a packet for serialization.                      |
| `GetOrCreateCorrelator(Guid peerId)`             | Gets or creates a `RequestCorrelator` for a peer.         |
| `RemoveCorrelator(Guid peerId)`                  | Removes and disposes a peer's correlator.                 |

#### Thread Layout

| Thread | Name              | What It Does                                                     |
| ------ | ----------------- | ---------------------------------------------------------------- |
| 0      | Connection        | Semaphore-gated accept loop; completion runs on whichever thread SAEA fires, signals via semaphore |
| 1      | Receiving         | Polls peers at 50ms; reads `Transport.ReceiveArmed` (read-only), arms `ReceiveAsync()` via `Task.Run` |
| 2      | Serialization & Cryptography | Decrypt/deserialize inbound (releases segment), serialize/encrypt outbound. |
| 3      | Processing        | Type dispatch, correlator matching, handler invocation.           |
| 4      | Send              | Transmits segments via `Task.Run`; Transport releases on success, pipeline handler releases on failure |

***

### `DunePeerManager`

Concrete `IPeerManager` with `ConcurrentDictionary` backing.

**Namespace:** `DuneServer`

```C#
new DunePeerManager()
```

#### Extra Methods

| Method                           | Description                                         |
| -------------------------------- | --------------------------------------------------- |
| `NotifyPeerDisconnected(...)`    | Internal: fires `PeerDisconnected` and removes peer. |

***

### `DuneSessionManager`

Concrete `ISessionManager` with `ConcurrentDictionary` backing.

**Namespace:** `DuneServer`

```C#
new DuneSessionManager(DunePeerManager peerManager)
```

Uses `DunePeerManager` to look up peers by ID for broadcast operations. Fires `PeerJoined`, `PeerLeft`, and `PeerMoved` events.

***

### `DuneSession`

Concrete `ISession` with lifecycle management.

**Namespace:** `DuneServer`

```C#
new DuneSession(string name, ISessionManager manager, IDictionary<string, object?>? metadata = null)
```

#### Extra Methods

| Method               | Description                                             |
| -------------------- | ------------------------------------------------------- |
| `Activate()`         | Transitions to `Active` state. Fires `StateChanged`.    |
| `Dispose()`          | Transitions to `Ending` then `Destroyed`. Fires events.  |

***

## Data Flow

### Server Peer Connection

```
ServerConnector accepts connection (sync → connection thread, async → pool thread)
  -> PeerServer wraps as IPeer
  -> DuneServer wraps as DuneManagedPeer
  -> PeerManager.AddPeer() -> fires PeerConnected
  -> SessionManager.AddPeerToSession() -> fires PeerJoined
  -> Pipeline.GetOrCreateCorrelator() -> creates RequestCorrelator
  -> WirePeerCallbacks() -> wires OnPacketReceived, OnPacketReceiveFailed, OnDisconnected
  -> semaphore signals Connection thread to arm next accept
```

### Inbound Packet (Server)

```
Transport SAEA callback fires
  -> Transport.ProcessReceive() completes two-phase receive, clears _receiveInFlight
  -> OnPacketReceived event fires with segment
  -> Pipeline handler: EnqueueDeserialize(peerId, segment) -> DeserializeChannel
  -> S&C thread: DecryptAndDeserialize(segment) — segment released inside
    -> returns (packet, handler)
    -> enqueues to ProcessChannel
  -> Processing thread: calls handler(packet)
    -> if ICorrelatedPacket: feeds correlator, fires callback
    -> if business logic: enqueues response to SerializeChannel
  -> S&C thread: SerializeAndEncrypt(response) — rents new segment
    -> enqueues (peerId, segment, size) to SendChannel
  -> Send thread: peer.Send(segment, size) via Task.Run
    -> Transport.SendAsync() -> socket
      -> success: Transport releases segment, clears _sendInFlight
      -> failure: ownership to OnPacketSendFailed, pipeline releases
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