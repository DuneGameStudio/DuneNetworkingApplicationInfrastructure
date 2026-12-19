# Correlation System — Final Specification

**What this document is.** The single source of truth for the correlation add-on: the goal and
rationale first, then the normative specification. It merges the earlier design recap and spec v1
and replaces them, along with the older `Correlation-Redesign.md` draft. The old correlation
subsystem (`DuneApplication.RequestResponse`) was fully removed from the library before this
redesign. Flow illustration: [Correlation-Flow.html](Correlation-Flow.html).

---

# Part I — Why this exists

## 1. The library without correlation

A **two-way packet carrier**: the library moves packets; the application supplies the meaning.

- **Packets and registry:** the application defines types using `IPacket` — a `PacketId` plus byte
  packing (`WriteFieldsToBuffer`) and unpacking (`ReadFieldsFromBuffer`) — and registers a handler
  for each type.
- **Send:** an `IPacket` is packed (2-byte type header + field bytes, optionally encrypted
  together), queued, and sent.
- **Receive:** incoming bytes are decrypted, the 2-byte type header is read and looked up in the
  registry, the packet is unpacked, and its registered handler runs. **Unregistered types are
  dropped** (`RegistryError`).
- **Connection liveness:** the TCP socket is the liveness signal; a dead socket is reported by the
  transport and closes the connection.
- **Dropped packets are reported:** every packet that fails to reach the application is reported
  with a direction and reason (queue full, pipeline stopped, other side unavailable, packing
  failed, or decryption failed).

**Key rule for add-ons:** because the registry checks the first 2 bytes and drops unknown types,
any add-on hidden from the library must be a **registered packet type**.

The contract today, in one sentence: fire one packet at the other side, and a handler runs there.
A request and its reply are **two unrelated packets** — the reply lands in its own handler, and
nothing connects it back to whoever asked.

## 2. What correlation adds

Correlation turns *"send a request, receive a separate response"* into *"send a request and get
one result for that exact request — the response or a named failure — before a deadline."*

It is a pure add-on on top of the library's existing byte path. It adds three things: a
**correlation number** inside the packet data, a **waiting-request table** on the requester, and
**matching plus timeouts** on the requester.

### 2.1 The number on the wire (`CorrelatablePacket`)

Users turn correlation on by **inheriting from `CorrelatablePacket`** instead of implementing
`IPacket` directly. The base class packs and unpacks the number; user code handles only its own
fields. On the wire, a correlated `Auth` packet is `[ Auth type: 2 ][ CorrelationId: 4 ][ Auth
field bytes ]`. The registry reads it as a normal `Auth` packet and unpacks it; the base class
strips the 4-byte number off the front. The user's `Auth` code only ever handles its own fields.

Uncorrelated packets implement `IPacket` directly. Neither the library nor the correlation layer
cares which you pick — opting in simply means choosing `: CorrelatablePacket` instead of
`: IPacket`. Correlation is chosen **per packet, not per app**: plain packets and correlated
packets cross the same connection through the same library at the same time.

### 2.2 Requester versus responder — a role per flow, not per endpoint

The role follows the **flow**, not the endpoint. Whichever side sends the request is the
**requester** for that flow; the other side is the **responder**. A client and a server can each
play both: the client logs in (client = requester), and later the server issues a state check
(server = requester, client = responder).

- **Requester** (whoever sends the request): owns the waiting table for that flow, sends via
  `SendRequest`, matches the response on receive, and times out. All correlation state lives here.
- **Responder** (whoever answers it): receives the request, runs its handler, builds the response,
  **copies the number** onto it, and sends it — one line, held only for the handler's scope. No
  table, no timeout.

**One receive hook serves both roles:** on receive, the correlation layer checks the waiting
table. If the packet's **type and number** match an entry it is awaiting, it is an **answer to
this endpoint** → claim and deliver. If it matches nothing, it is a **request or a push** → hand it
to the normal handler. Because a request type and its response type are distinct, an incoming
packet is unambiguously one or the other.

**Why the split exists at all:** the requester sends and receives at two unrelated moments, so a
table must bridge them; the responder's handler is the bridge, so an in-scope value suffices.

## 3. Full example (`Auth` → `AuthResult`)

**Client sends**
1. Application calls `correlation.SendRequest<Auth, AuthResult>(auth, 5 seconds)`.
2. Correlation sets `auth.CorrelationId = 42`, saves row `42 → (AuthResult, callback, deadline)`,
   and sends `auth` normally.
3. Wire bytes: `[ Auth: 2 ][ 42: 4 ][ auth fields ]`.

**Server receives and replies**
4. Library unpacks `Auth` (type `0x0004`); base class reads `CorrelationId = 42`.
5. Server's `Auth` handler runs authentication logic and produces a result.
6. Server builds `authResult`, copies `authResult.CorrelationId = 42`, and sends it.

**Client receives and finishes**
7. Library unpacks `AuthResult`; base class reads `CorrelationId = 42`.
8. Correlation receive hook sees `42` matches a waiting row, claims it once, and calls the callback
   with `AuthResult` and the time taken.
9. If no response arrives by the deadline, the sweep finishes `42` with *timeout*, and any late
   response is dropped as an ordinary packet (already claimed).

**With correlation off:** step 2, the copy in step 6, and steps 8–9 disappear. The application
sends `auth`, and the normal `AuthResult` handler finishes the work (the application handles any
matching or timeouts itself). The base library works identically either way.

---

# Part II — Specification

Normative. Where anything here conflicts with Part I or older drafts, **this part wins**.

## 4. Purpose and non-goals

**Purpose.** Per-request completion: send a request, receive one result — the response, or a named
reason it never came — before a deadline, delivered exactly once.

**Non-goals.** Reliability (no retransmit, no ACK), ordering guarantees, connection liveness,
heartbeats, batching, or any form of packet tracking in the library. If the library doesn't do it,
correlation doesn't fake it.

## 5. Shape and placement

- New project **`DuneCorrelation`** (netstandard2.1), referencing **only `DunePresentation`** (for
  `IPacket`). It does not reference `DuneApplication`, `DuneClient`, or `DuneServer`, and nothing
  in the library references it. The dependency test for "pure add-on": the library solution builds
  with `DuneCorrelation` deleted.
- One **`Correlator`** instance per connection on each participating endpoint. It owns: an id
  counter, the waiting table, and the send function handed to it at construction. It owns **no
  thread, no timer, and no socket**.

## 6. Packet side — `CorrelatablePacket`

```csharp
public abstract class CorrelatablePacket : IPacket
{
    public int CorrelationId { get; set; }
    public abstract ushort PacketId { get; }        // the user's own type id, as always

    // The base class implements the IPacket field methods; ID first, user fields after.
    public void WriteFieldsToBuffer(Span<byte> buffer, out int bytesWritten)
    {
        BinaryPrimitives.WriteInt32LittleEndian(buffer, CorrelationId);   // 4 bytes
        WriteUserFields(buffer.Slice(4), out int n);
        bytesWritten = 4 + n;
    }
    public bool ReadFieldsFromBuffer(ReadOnlySpan<byte> buffer, int length)
    {
        if (length < 4) return false;
        CorrelationId = BinaryPrimitives.ReadInt32LittleEndian(buffer);
        return ReadUserFields(buffer.Slice(4), length - 4);
    }

    // The user implements these — their logic only, the id never appears.
    protected abstract void WriteUserFields(Span<byte> buffer, out int bytesWritten);
    protected abstract bool ReadUserFields(ReadOnlySpan<byte> buffer, int length);
}
```

- **Opt-in is inheritance.** Correlated request **and** its response type both inherit the base;
  packets that implement `IPacket` directly are plain and never touch the correlator.
- Endianness: little-endian, matching the library's existing byte order.

## 7. Wire format

```
plain        [ PacketId: 2 ][ user field bytes ]
correlated   [ PacketId: 2 ][ CorrelationId: 4 LE ][ user field bytes ]
```

- Cost: 4 bytes per correlated packet. With the current 256-byte pool, effective payload headroom
  drops from 254 to 250 bytes; document it.
- The registry still sees the real packet type — no new registry entry, no envelope, no header
  change, no library modification.

## 8. The `Correlator` API

```csharp
public sealed class Correlator
{
    // send = the library's enqueue-send for this peer (true = accepted).
    public Correlator(Func<IPacket, bool> send);

    public void SendRequest<TReq, TRes>(TReq packet, TimeSpan timeout,
        Action<CorrelationResult<TRes>> callback)
        where TReq : CorrelatablePacket where TRes : IPacket;

    public bool OnReceive(IPacket packet);       // true = consumed (it was an answer to us)
    public void Sweep(TimeSpan now);             // expire past-deadline rows
    public bool Cancel(int correlationId);
    public void ConnectionLost();                // fail every open row

    public int PendingCount { get; }
}

public readonly struct CorrelationResult<TRes>
{
    public bool Success;  public TRes? Response;  public int CorrelationId;
    public TimeSpan Elapsed;  public CorrelationFailure Reason;   // default when Success
}

public enum CorrelationFailure { None, Timeout, ConnectionLost, Cancelled, SendFailed, WrongReply }
```

`SendRequest` is the only place the request→response pairing is stated — it exists from this call
until the row is gone, and is never registered in advance.

## 9. The waiting table

Per `Correlator`, keyed by `CorrelationId`. One row per in-flight request:

| field | set | used |
| --- | --- | --- |
| id | `SendRequest` | the key |
| expected response `Type` | `SendRequest` (`typeof(TRes)`) | wrong-reply check |
| callback (boxed delegate) | `SendRequest` | delivery |
| sent-at, deadline | `SendRequest` (from caller's clock) | elapsed, timeout |
| claimed flag | flipped once by the winner | exactly-once |

**Row lifecycle:** born in `SendRequest` → lives open → **claimed** by exactly one ending path →
callback delivered once → **removed after delivery** → gone.

**Concurrency rules:**
- Claiming is a `CompareExchange` on the row's flag — no lock around delivery.
- The dictionary itself is read/mutated only inside short locks (lookup, add, remove). A callback
  is never invoked while holding that lock.
- `OnReceive` arrives on a library worker thread; `Sweep`/`Cancel` on whatever thread the app
  chooses; the claim is the only synchronization that matters.

## 10. How a row ends (all paths, all named)

| path | trigger | outcome |
| --- | --- | --- |
| **reply** | `OnReceive` finds row, packet type matches expected | Success + response + elapsed |
| **wrong reply** | `OnReceive` finds row, type differs | `WrongReply` failure |
| **timeout** | `Sweep` sees deadline passed | `Timeout` failure |
| **cancel** | `Cancel(id)` | `Cancelled` failure |
| **connection lost** | `ConnectionLost()` — every open row at once | `ConnectionLost` failure |
| **send refused** *(step 0)* | `send()` returned false | `SendFailed` failure, synchronously, row never added |

Four paths race; the claim decides. Winner: claim → callback → remove. Losers: claim already set,
nothing happens. **Late reply after a claim:** `OnReceive` finds no open row and returns false, so
the packet continues to the normal handler — it can never reach a second callback.

**Throwing callback safety net (no try/catch):** the callback runs after the claim, so a throw
cannot cause a double delivery. Any row that a sweep finds still *claimed* (its callback escaped
before removal) is silently removed — it can no longer deliver, so keeping it is the only harm.

## 11. Id generation

- 32-bit, starts at 1, `Interlocked.Increment`; at `int.MaxValue` wraps to 1.
- If a generated id is present in the table as an **open** row, the counter advances past it
  (skip-live-ids). Wrap is therefore never able to collide with a live request.
- Ids are per `Correlator` (per connection, per direction-of-use) — the two ends of a connection
  may use the same numbers at the same time without interference, because each side matches only
  its own table.

## 12. Threading and ownership

- **No threads owned.** The app drives `Sweep(now)` from its own tick. Deadline resolution is
  ± one sweep interval; recommend the same cadence as the app's logic tick.
- **Callbacks run on the winning thread** (receive worker, or the thread calling Sweep/Cancel).
  Apps wanting main-thread delivery marshal inside their callback — one `Post(...)` line, their
  choice of dispatcher.
- Convenience (optional): `CorrelationPump.Start(correlator, intervalMs, token)` — a single
  accounted-for task (cancellation token, awaited at stop) that only exists if the app starts it.
- `ConnectionLost()` is wired by the app to the disconnect event it already receives
  (`PeerDisconnected`). `SendRequest` after `ConnectionLost`/`Dispose` fails synchronously with
  `ConnectionLost`.

## 13. Wiring — the entire integration surface

| # | where | what |
| --- | --- | --- |
| 1 | client: `pipeline.PacketHandler` | `if (!corr.OnReceive(p)) yourLogic(p);` |
| 1′ | server: `HandlePacket` override | `if (corr.OnReceive(packet)) return true;` then normal logic |
| 2 | requester calls | `corr.SendRequest<Auth, AuthResult>(auth, 5s, result => …)` |
| 3 | app tick | `corr.Sweep(now)` |
| 4 | disconnect handler | `corr.ConnectionLost()` |
| 5 | responder's handler | `Reply.CopyId(request, response)` then ordinary send |

`Reply.CopyId` is a one-line static (`response.CorrelationId = request.CorrelationId`). The server
attaches a `Correlator` only if it also sends its own requests; a pure responder needs nothing but
`CopyId` and the base class — its table stays empty, so every inbound packet falls through to the
normal handler. **Roles follow the flow, not the endpoint**: whichever side calls `SendRequest`
becomes the requester for that flow.

## 14. Edge cases (settled)

1. Reply with unknown id → falls through to the normal handler (unsolicited push still possible).
2. Packet's field bytes shorter than 4 → `ReadFieldsFromBuffer` returns false → the library's
   existing deserialize-failure drop path handles it; correlation never sees it.
3. Reply for a row this side already timed out → late reply; no callback.
4. `Cancel` racing the reply → claim decides; `Cancel` returns false when the reply won.
5. Callback throws → §10 safety net.
6. Sweep called concurrently from two threads → safe; the claim is the guard.
7. Send refused → §10 "step 0"; the app learns immediately, no phantom deadline.
8. Connection lost with empty table → no-op.

## 15. Acceptance tests

- base class: id round-trips; user fields untouched when `CorrelationId = 0`; short buffer rejected.
- table: `SendRequest` adds a row and stamps the packet id; matching reply delivers Success once,
  removes the row; second reply for same id → falls through (`OnReceive` false).
- wrong reply type → `WrongReply`, row removed.
- timeout: `Sweep` past deadline → `Timeout`; reply after that → falls through, no second callback.
- cancel before/after reply → exactly one delivery, `Cancel` result correct.
- `ConnectionLost` → every open row fails `ConnectionLost`, table empty, later `SendRequest` fails
  synchronously.
- send refused → `SendFailed`, no row created, no later timeout firing.
- id wrap with a live id → skipped, no collision.
- race: reply + timeout simultaneously → exactly one delivery (loop N times).
- library independence: full solution builds with `DuneCorrelation` removed.

## 16. Decision log (locked)

1. ID rides **inside the packet payload** as a base-class field — not a wire envelope, not a
   header byte (those collide with the registry's type lookup — see Part I).
2. State is **requester-side only**; roles are per-flow.
3. **32-bit little-endian id**, wrap skipping live ids.
4. Row **removed after the callback returns**; claim-at-win; sweep collects claimed strays.
5. Callbacks on **the winning thread**; main-thread marshalling is the app's dispatcher.
6. **Zero library modification**: five app wiring points, all existing extension surfaces.
7. The pairing `<TReq, TRes>` lives **only** in the `SendRequest` call and the row it creates.
