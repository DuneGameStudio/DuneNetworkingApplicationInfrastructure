# `DuneNetworkingInfrastructure` — Architectural & Functional Specification

**Document ID:** `DUNE-INFRA-SPEC`  
**Version:** `1.0.0-udp` (Off-I/O-Thread Zero-Copy `IPacketDispatcher` Engine — UDP Branch)  
**Target Framework:** `net11.0` (C# 15, 64-bit only, NativeAOT-compatible)  
**Scope:** Multi-Threaded `IPacket` Runtime Built on `DuneNetworkingUDP`

> **Branch note:** On the `DuneNetworkingInfrastructureUDP` branch, Layer 1 is `DuneNetworkingUDP` (`UdpNetworkHost`, `IUdpTransportCallbacks`, `UdpFrameLease`, `UdpDeliveryMode`, `DatagramAesGcmPacketCipher` with 24 B overhead and per-`UdpDeliveryMode` lanes, pre-commit `TryAuthenticateFrame`, and `DisconnectOnDecryptFailed = false` by default). See [README.md](../../README.md) and [TUNING-GUIDE.md](../TUNING-GUIDE.md) for current UDP usage.

---

## 1. Purpose, Developer Workflow & Design Principles

`DuneNetworkingInfrastructure` is the multi-threaded application networking stack built directly on top of `DuneNetworking` (Layer 1). Together, the two libraries let an application or game developer spin up an ultra-low-latency, high-concurrency server and client quickly while maintaining complete control over where and how application logic executes.

### 1.1 The Three-Step Developer Workflow

1. **Implement Packets (`IPacket` / `ICorrelatedPacket`):** Each packet defines its `PacketId`, zero-copy field serialization (`TryWrite` / `TryRead` via stack `PacketWriter` / `PacketReader`), and its `Execute(DunePeer<TApp> peer)` application logic in one self-contained `struct` (or `class`).
2. **Register Packets in Code (`PacketRegistry<TApp>`):** Register packet types explicitly in code — zero runtime reflection, 100% NativeAOT-safe, compiled at startup into a flat O(1) L1-cache-resident jump table.
3. **Construct Runtime & Call `Start()` (`DuneServer<TApp>` / `DuneClient<TApp>`):** Supply your application context `TApp`, packet registry, and an `IPacketDispatcher<TApp>` (either your own queue/game-loop bridge or a built-in dispatcher), call `Start()`, and manage your own application state cleanly.

### 1.2 Core Design Principles

1. **Strict Separation of I/O Threads and Execution Threads (`Execute` NEVER Runs on an I/O Thread):**
   - **I/O threads ONLY do pre-commit crypto & framing:** Authenticate/decrypt in place via `IUdpTransportCallbacks.TryAuthenticateFrame` (before Layer 1 commits replay-window, migration, or idle-timeout state), validate header length + `PacketId`, and hand a zero-allocation `NetworkWorkItem<TApp>` to `IPacketDispatcher<TApp>.TryEnqueue(...)`.
   - **User execution threads do ALL deserialization and application logic:** `TryRead`, `OnPeerConnected`, `IPacket.Execute`, correlation completion, and `OnPeerDisconnected` run exclusively where the user's `IPacketDispatcher<TApp>` drains `NetworkWorkItem<TApp>` (e.g., sharded multi-core worker threads, a single-threaded game loop, or custom actor/ECS queues).
   - **Strict per-peer ordering preserved:** `Connected`, `Packet`, and `Disconnected` flow through the same unified `NetworkWorkItem<TApp>` stream, so a peer's `OnPeerDisconnected` never overtakes already-queued packets.
   - **Outbound from any thread:** `peer.Send(...)`, `peer.Reply(...)`, `session.Broadcast(...)`, and `peer.SendRequestAsync(...)` are completely thread-safe from any thread.
2. **Zero Steady-State Heap Allocations & Zero Payload Copies (`0 B / packet`):**
   - Inbound payloads remain inside Layer 1's pinned POH slab across the I/O → execution thread boundary via `FrameLease` (**0 bytes copied, 0 heap allocations**).
   - `struct` packets deserialize directly onto the execution thread's stack via pre-resolved O(1) static generic trampolines with **0 boxing**.
   - Outbound packets serialize and encrypt in-place directly inside Layer 1's pinned `OutboundBipBuffer` via a `ref struct : IFrameWriter`.
   - Peer lookup uses Layer 1's `ConnectionContext.Tag` and a flat slot-indexed array (`DunePeer<TApp>?[MaxConnections]`) — **0 dictionary lookups per packet**.
   - Correlated `SendRequestAsync` uses per-type pooled `IValueTaskSource` nodes — **0 `Task` or closure allocations in steady state**.
3. **The Dune Exception Standard (Clean Error Discipline):**
   - **Zero `try/catch` for internal state or concurrency.** Every race (`RequestCorrelator` settlement, `PendingRequestNode` cancellation vs pooling, encryption upgrade vs disconnect, session broadcast) is solved structurally.
   - **One narrow BCL boundary adapter:** `.NET 11`'s `AesGcm.Decrypt` / `ChaCha20Poly1305.Decrypt` offers no `TryDecrypt` API and throws `CryptographicException` (`AuthenticationTagMismatchException`) on tampered tags. `DatagramAesGcmPacketCipher.TryDecryptInPlace` (and `AesGcmPacketCipher.TryDecryptInPlace`) isolates that single call catching strictly `CryptographicException` → returns `false` (reporting `PacketDropReason.DecryptFailed`; on UDP `DisconnectOnDecryptFailed` defaults to `false` so forged/replayed packets drop pre-commit without disconnecting).
   - **User `Execute` exceptions belong to the execution thread:** `NetworkWorkItem.Execute()` guarantees `FrameLease.Dispose()` via `try/finally` without swallowing exceptions. Custom `IPacketDispatcher`s and `ManualPumpDispatcher.Pump()` surface exceptions directly to the caller's loop; built-in `ShardedWorkerDispatcher` wraps `item.Execute()` in a single worker-thread boundary reporting to `OnHandlerException` (+ `HandlerExceptionPolicy`) so one buggy packet cannot silently kill a managed worker thread.
4. **No Silent Drops:** Every rejected packet (decryption failure, malformed header, unknown `PacketId`, deserialization failure, unmatched correlation, dispatcher rejection, serialization failure, or send `BufferFull`) is reported via a zero-allocation `PacketDropInfo` callback.

---

## 2. Architecture & Internal Modules

`DuneNetworkingInfrastructure` is structured into **six modular subsystems**:

```mermaid
flowchart TD
    Runtime["Runtime Module\nDuneServer<TApp>, DuneClient<TApp>, ReconnectPolicy"]
    Dispatch["Dispatch Module\nIPacketDispatcher<TApp>, NetworkWorkItem<TApp>\nShardedWorkerDispatcher, ManualPumpDispatcher"]
    Peers["Peers & Sessions Module\nDunePeer<TApp>, PeerTable<TApp>, SessionManager<TApp>"]
    Corr["Correlation Module\nICorrelatedPacket, RequestCorrelator, Sweep Timer"]
    Packets["Packets Module\nIPacket, PacketRegistry<TApp>, PacketReader / PacketWriter"]
    Security["Security Module\nIPacketCipher, AesGcmPacketCipher, XorPacketCipher"]
    L1["Layer 1: DuneNetworking\nNetworkHost (IFrameWriter / ITransportCallbacks / FrameLease)"]

    Runtime --> Dispatch
    Runtime --> Peers
    Runtime --> Corr
    Runtime --> Packets
    Runtime --> Security
    Dispatch --> Packets
    Dispatch --> Corr
    Peers --> Corr
    Peers --> Packets
    Peers --> Security
    Runtime --> L1
    Peers --> L1
```

| Module / Namespace | Responsibility |
| :--- | :--- |
| `DuneNetworkingInfrastructure.Packets` | `[2B LE PacketId][Fields]` wire layout, `ref struct PacketWriter` & `PacketReader`, compile-time-separated `IPacketData<TSelf>` vs `ICorrelatedPacketData<TSelf>`, `IPacket<TSelf, TApp>`, and O(1) `PacketRegistry<TApp>` jump table. |
| `DuneNetworkingInfrastructure.Dispatch` | Zero-allocation `NetworkWorkItem<TApp>`, single-method `IPacketDispatcher<TApp>` interface, and optional built-in `ShardedWorkerDispatcher<TApp>` & `ManualPumpDispatcher<TApp>`. |
| `DuneNetworkingInfrastructure.Security` | `IPacketCipher` contract for zero-copy in-place encryption/decryption, production `AesGcmPacketCipher`, `XorPacketCipher`, and race-free mid-connection encryption upgrade (`ReplyAndEnableEncryption` / `EnableEncryption`). |
| `DuneNetworkingInfrastructure.Peers` | `DunePeer<TApp>` handle wrapper, O(1) slot-indexed `PeerTable<TApp>`, slow-peer `MaxConsecutiveSendDrops` guard, and thread-safe room/group `SessionManager<TApp>` + `PeerSession<TApp>` with zero-alloc `Broadcast`. |
| `DuneNetworkingInfrastructure.Correlation` | Bidirectional request/response add-on with reply-bit wire discrimination, per-peer `RequestCorrelator` with cancellation-safe pooled `IValueTaskSource`, and shared timeout sweeper. |
| `DuneNetworkingInfrastructure` (Runtime) | `DuneServer<TApp>`, `DuneClient<TApp>` (with hardened exponential-backoff + jitter `ReconnectPolicy`), options, lifecycle hooks, and `PacketDropInfo`. |

---

## 3. End-to-End Developer Walkthrough

### 3.1 Defining Fire-and-Forget & Correlated Packets

```csharp
using DuneNetworkingInfrastructure;
using DuneNetworkingInfrastructure.Correlation;
using DuneNetworkingInfrastructure.Dispatch;
using DuneNetworkingInfrastructure.Packets;
using DuneNetworkingInfrastructure.Peers;

// 1. Simple zero-alloc struct packet (wire: [2B PacketId][8B ClientTicks])
public struct PingPacket : IPacket<PingPacket, GameServerApp>
{
    public static ushort PacketId => 0x0001;
    public long ClientTicks;

    public int GetMaxByteCount() => 8;

    public bool TryWrite(ref PacketWriter writer) =>
        writer.TryWriteInt64(ClientTicks);

    public static bool TryRead(ref PacketReader reader, out PingPacket packet)
    {
        packet = default;
        return reader.TryReadInt64(out packet.ClientTicks);
    }

    // Runs on your IPacketDispatcher's thread(s) — NEVER on an I/O thread!
    public void Execute(DunePeer<GameServerApp> peer)
    {
        peer.Send(new PongPacket { EchoTicks = ClientTicks });
    }
}

// 2. Correlated request packet (wire: [2B PacketId][4B CorrelationId+ReplyBit (auto)][User Fields])
public struct LoginRequest : ICorrelatedPacket<LoginRequest, GameServerApp>
{
    public static ushort PacketId => 0x0004;
    public int CorrelationId { get; set; } // Automatically packed/unpacked by Layer 2

    public string Username;
    public string AuthToken;

    public int GetMaxByteCount() =>
        PacketWriter.GetMaxStringByteCount(Username) +
        PacketWriter.GetMaxStringByteCount(AuthToken);

    public bool TryWrite(ref PacketWriter writer) =>
        writer.TryWriteString(Username) &&
        writer.TryWriteString(AuthToken);

    public static bool TryRead(ref PacketReader reader, out LoginRequest packet)
    {
        packet = default;
        return reader.TryReadString(out packet.Username) &&
               reader.TryReadString(out packet.AuthToken);
    }

    public void Execute(DunePeer<GameServerApp> peer)
    {
        bool accepted = peer.App.ValidateToken(Username, AuthToken);
        if (accepted)
            peer.UserState = new PlayerProfile(Username);

        peer.Reply(in this, new LoginResponse
        {
            Accepted = accepted,
            Message = accepted ? $"Welcome, {Username}!" : "Invalid credentials"
        });

        if (!accepted)
            peer.DisconnectAfterFlush(); // Flushes LoginResponse completely, then closes TCP socket
    }
}

public struct LoginResponse : ICorrelatedPacketData<LoginResponse>
{
    public static ushort PacketId => 0x0005;
    public int CorrelationId { get; set; }
    public bool Accepted;
    public string Message;

    public int GetMaxByteCount() => 1 + PacketWriter.GetMaxStringByteCount(Message);

    public bool TryWrite(ref PacketWriter writer) =>
        writer.TryWriteBool(Accepted) && writer.TryWriteString(Message);

    public static bool TryRead(ref PacketReader reader, out LoginResponse packet)
    {
        packet = default;
        return reader.TryReadBool(out packet.Accepted) &&
               reader.TryReadString(out packet.Message);
    }
}
```

### 3.2 Starting the Server (Built-In Sharded Workers or Your Own Queue)

```csharp
var app = new GameServerApp();

var registry = new PacketRegistry<GameServerApp>()
    .Register<PingPacket>()
    .RegisterCorrelated<LoginRequest>();

// Option A: Built-in multi-core sharded worker threads (strict per-peer ordering, off I/O threads)
await using var dispatcher = new ShardedWorkerDispatcher<GameServerApp>(workerCount: Environment.ProcessorCount);

// Option B: Game-loop pump (drain on your own tick thread via pump.Pump())
// var dispatcher = new ManualPumpDispatcher<GameServerApp>();

// Option C: Your own custom IPacketDispatcher<GameServerApp> (1 method: TryEnqueue)

await using var server = new DuneServer<GameServerApp>(app, registry, dispatcher, new DuneServerOptions<GameServerApp>
{
    BindEndPoint = new IPEndPoint(IPAddress.IPv6Any, 7777),
    Transport = new NetworkHostOptions { MaxConnections = 10_000 }
});

server.Start();
```

---

## 4. Module-by-Module Contracts & Internal Circuits

### 4.1 `Packets` Module

#### 4.1.1 Wire Envelope Inside Layer 1 Frames
- **Standard Packet (`IPacketData<TSelf>`):** `[LengthPrefix: 1/2/4B LE (Layer 1)]` + `[PacketId: 2B LE][Packet Fields: 0..N B]`
- **Correlated Packet (`ICorrelatedPacketData<TSelf>`):** `[LengthPrefix: 1/2/4B LE (Layer 1)]` + `[PacketId: 2B LE][WireCorrelationId: 4B LE][Packet Fields: 0..N B]`
  - `WireCorrelationId` bit 31 (`0x8000_0000`) is the **Reply Bit**: `0` = request (`id` in `1 .. 0x7FFF_FFFF`), `1` = reply (`(id & 0x7FFF_FFFF) | 0x8000_0000`).
- **Batch Envelope (`PacketBatchWriter`, reserved `PacketId = 0xFFFF`):** `[LengthPrefix: 1/2/4B LE (Layer 1)]` + `[0xFFFF: 2B LE][SubCount: 2B LE]([SubLen: 2B LE][SubPacketId: 2B LE][Optional 4B WireCid][SubFields])*`
  - Unpacked strictly in FIFO order on the peer's `IPacketDispatcher` thread; nested `0xFFFF`, `SubCount == 0`, truncation, and trailing bytes are rejected as `MalformedEnvelope`.
  - When `IPacketCipher` is active, the entire batch is encrypted/authenticated in a **single** cipher call.
- When `IPacketCipher` is active on a connection, everything after Layer 1's plaintext `LengthPrefix` (`[PacketId][...][AEAD Tag]`) is encrypted/authenticated in-place as a single payload block.

#### 4.1.2 `PacketWriter` & `PacketReader` (`ref struct` Span Cursors)
- **`PacketWriter`:** Wraps `Span<byte> _buffer` and `int _position`.
  - Methods: `TryWriteByte`, `TryWriteBool`, `TryWriteInt16`/`UInt16`, `TryWriteInt32`/`UInt32`, `TryWriteInt64`/`UInt64`, `TryWriteSingle`, `TryWriteDouble`, `TryWriteGuid`, `TryWriteBytes(ReadOnlySpan<byte>)` (`[2B LE length][bytes]`), `TryWriteRawBytes(ReadOnlySpan<byte>)`, `TryWriteUtf8(ReadOnlySpan<byte>)`, `TryWriteString(string?)` (`ushort` byte-length prefix with `0xFFFF` sentinel for `null`, direct UTF-8 encode via `Encoding.UTF8.TryGetBytes` — **0 intermediate `byte[]` allocation**, returning `false` cleanly if UTF-8 byte count `>= 0xFFFF` or exceeds remaining span).
  - Static sizing helpers: `PacketWriter.GetMaxStringByteCount(string? value)` (`2 + Encoding.UTF8.GetMaxByteCount(value?.Length ?? 0)`), `PacketWriter.GetExactStringByteCount(string? value)`.
  - Escape hatch: `Span<byte> RemainingSpan` and `bool TryAdvance(int count)`.
- **`PacketReader`:** Wraps `ReadOnlySpan<byte> _buffer` and `int _position`.
  - Matching `TryRead*` primitives returning `bool` (never throwing on truncated buffers).
  - **Zero-Allocation Slice Reads:** `TryReadBytesSpan(out ReadOnlySpan<byte> slice)` and `TryReadUtf8Span(out ReadOnlySpan<byte> utf8)` slice directly into Layer 1's pinned slab with **0 heap allocations**.
  - `TryReadString(out string? value)` decodes UTF-8 directly from the slice (`0xFFFF` → `null`).

#### 4.1.3 Compile-Time-Safe Packet Interfaces & `PacketRegistry<TApp>`

`IPacketData<TSelf>` and `ICorrelatedPacketData<TSelf>` are **sibling interfaces** (both inheriting `IPacketSerializable<TSelf>`) so calling `peer.Send(...)` with a correlated packet is a **compile-time error** instead of silently omitting the 4-byte `CorrelationId`:

```csharp
namespace DuneNetworkingInfrastructure.Packets;

public interface IPacketSerializable<TSelf>
    where TSelf : IPacketSerializable<TSelf>
{
    static abstract ushort PacketId { get; }
    int GetMaxByteCount(); // User fields ONLY (excludes PacketId & CorrelationId)
    bool TryWrite(ref PacketWriter writer);
    static abstract bool TryRead(ref PacketReader reader, out TSelf packet);
}

public interface IPacketData<TSelf> : IPacketSerializable<TSelf>
    where TSelf : IPacketData<TSelf>;

public interface IPacket<TSelf, TApp> : IPacketData<TSelf>
    where TSelf : IPacket<TSelf, TApp>
{
    void Execute(DunePeer<TApp> peer);
}

public delegate void PacketHandler<TPacket, TApp>(ref TPacket packet, DunePeer<TApp> peer);
```

- **Reservation Clamping (No False `TooLarge` on Long ASCII Strings):**
  - Standard packet reserve size: `long raw = 2L + Math.Max(0, packet.GetMaxByteCount()) + cipherOverhead;`
  - Correlated packet reserve size: `long raw = 6L + Math.Max(0, packet.GetMaxByteCount()) + cipherOverhead;`
  - Clamped to `int reserveBytes = (int)Math.Min(raw, transportMaxPayloadLength);` before calling Layer 1 `TrySend`. `PacketWriter.TryWrite` fails cleanly only if the actual encoded bytes exceed `reserveBytes` (rolling back `OutboundBipBuffer` before touching cipher nonces).
  - `PacketRegistry<TApp>` reserves `PacketId = 0xFFFF` for `PacketBatchWriter` envelopes (rejected during registration with `InvalidOperationException`).
- **O(1) Compact Jump-Table Compilation (`Freeze()`):**
  - Before `Start()`, `PacketRegistry<TApp>` collects registrations and rejects duplicate `PacketId`s with `InvalidOperationException`.
  - Registration methods:
    - `Register<TPacket>() where TPacket : IPacket<TPacket, TApp>`
    - `Register<TPacket>(PacketHandler<TPacket, TApp> handler) where TPacket : IPacketData<TPacket>` (for shared client/server packet assemblies)
    - `RegisterCorrelated<TPacket>() where TPacket : ICorrelatedPacket<TPacket, TApp>` & `RegisterCorrelated<TPacket>(PacketHandler<TPacket, TApp> handler) where TPacket : ICorrelatedPacketData<TPacket>` — routes strictly by **Reply Bit** (`bit 31 == 1` → `peer.Correlator.TryCompleteResponse`; `bit 31 == 0` → `packet.Execute(peer)` / `handler`).
    - `RegisterResponse<TPacket>() where TPacket : ICorrelatedPacketData<TPacket>` — pure response type (strips Reply Bit and completes `peer.Correlator.TryCompleteResponse`).
  - `Freeze()` builds a flat array `PacketDispatchEntry<TApp>[] _jumpTable` indexed directly by `PacketId` (each entry stores `bool IsCorrelated` + static generic `PacketTrampoline<TApp>`).
  - **I/O Thread Check Cost:** Single bounds check + single array load; pre-resolved `PacketTrampoline<TApp>` is embedded right into `NetworkWorkItem<TApp>` so the execution thread skips re-lookup.

---

### 4.2 `Dispatch` Module (`NetworkWorkItem<TApp>` & `IPacketDispatcher<TApp>`)

```csharp
namespace DuneNetworkingInfrastructure.Dispatch;

public enum NetworkWorkKind : byte
{
    Connected    = 1,
    Packet       = 2,
    Disconnected = 3,
    PacketBatch  = 4,
}

/// <summary>
/// Zero-allocation value-type work item handed from Layer 2's I/O thread to IPacketDispatcher<TApp>.
/// Carries a zero-copy FrameLease for Packet items. Ownership transfers to the dispatcher when
/// TryEnqueue returns true; the execution thread MUST call Execute() or Discard() exactly once.
/// </summary>
public struct NetworkWorkItem<TApp>
{
    public readonly NetworkWorkKind Kind { get; }
    public readonly DunePeer<TApp> Peer { get; }
    public readonly ushort PacketId { get; }          // Valid when Kind == Packet
    public readonly DisconnectReason Reason { get; }  // Valid when Kind == Disconnected

    /// <summary>
    /// Runs on the caller's execution thread:
    /// - Connected: invokes OnPeerConnected(Peer)
    /// - Packet: deserializes struct packet on stack directly from FrameLease.Payload and runs
    ///   Execute(Peer) or RequestCorrelator completion
    /// - Disconnected: invokes OnPeerDisconnected(Peer, Reason)
    /// Guarantees FrameLease.Dispose() via finally even if user code throws.
    /// </summary>
    public void Execute();

    /// <summary>Releases FrameLease without running user callbacks (e.g., on queue shutdown).</summary>
    public void Discard();
}

/// <summary>
/// User-implemented (or built-in) queue bridge controlling where all packet & lifecycle logic executes.
/// Layer 2 NEVER runs IPacket.Execute, OnPeerConnected, or OnPeerDisconnected on an I/O thread.
/// </summary>
public interface IPacketDispatcher<TApp>
{
    /// <summary>
    /// Called on the I/O thread. Enqueue item into your queue/shard/game-loop and return quickly.
    /// MUST NOT call item.Execute() inline and MUST NOT block.
    /// Return false if rejected (Layer 2 automatically calls item.Discard() and reports PacketDropReason.DispatcherRejected).
    /// </summary>
    bool TryEnqueue(NetworkWorkItem<TApp> item);
}
```

- **Built-In Implementations (Optional Conveniences):**
  1. **`ShardedWorkerDispatcher<TApp> : IPacketDispatcher<TApp>, IAsyncDisposable, IDisposable`:**
     - Spawns `workerCount` dedicated background threads (default `Environment.ProcessorCount`), each owning a zero-allocation circular queue and `AutoResetEvent`, with optional `spinIterations` (default `0` = immediate park) to spin briefly before parking.
     - `TryEnqueue` routes by `item.Peer.Handle.SlotIndex % _workers.Length`: **full multi-core concurrency across connections, strict sequential `Connected → Packet* → Disconnected` ordering per connection, 0 execution on I/O threads**.
     - Single clean worker-loop exception boundary around `item.Execute()` invoking `OnHandlerException` (+ `HandlerExceptionPolicy`: `Continue` or `DisconnectPeer`).
     - `DisposeAsync()` completes queues, drains or calls `Discard()` on unexecuted items so 100% of `FrameLease`s return to `PinnedSlabPool`.
  2. **`ManualPumpDispatcher<TApp> : IPacketDispatcher<TApp>, IDisposable`:**
     - Lock-free `ConcurrentQueue<NetworkWorkItem<TApp>>` (with optional `maxQueuedItems` cap).
     - Exposes `int Pump(int maxItems = int.MaxValue)` for single-threaded game loops / tick servers. Exceptions from `Execute()` surface directly to the user's loop (`FrameLease` still released via `finally`). `Dispose()` drains and calls `Discard()` on remaining items.

---

### 4.3 `Security` Module (`IPacketCipher`, `AesGcmPacketCipher` & Mid-Connection Upgrade)

```csharp
namespace DuneNetworkingInfrastructure.Security;

public enum CipherEndpointRole : byte
{
    Client = 1,
    Server = 2,
}

public interface IPacketCipher : IDisposable
{
    /// <summary>Extra trailing bytes added by encryption (0 for stream/XOR, 16 for AES-GCM tag).</summary>
    int OverheadBytes { get; }

    /// <summary>
    /// Encrypts buffer[0..plaintextLength) in-place into buffer[0..plaintextLength + OverheadBytes).
    /// Invoked inside the per-peer send lock for the effective UdpDeliveryMode lane.
    /// </summary>
    bool TryEncryptInPlace(Span<byte> buffer, int plaintextLength, out int ciphertextLength);

    /// <summary>
    /// Decrypts buffer[0..buffer.Length) in-place, setting plaintextLength.
    /// Invoked sequentially per connection on the I/O thread before enqueueing to IPacketDispatcher.
    /// Only increments internal inbound sequence counter on success.
    /// </summary>
    bool TryDecryptInPlace(Span<byte> buffer, out int plaintextLength);
}
```

- **Built-In `AesGcmPacketCipher`:**
  - Uses dedicated `_encryptGcm` and `_decryptGcm` instances (`new AesGcm(key, TagSizeBytes)`, `16`-byte tag, avoiding obsolete `SYSLIB0053`, `OverheadBytes = 16`, `0` wire nonce bytes) for lock-free full-duplex safety across OpenSSL/CNG/CryptoKit.
  - Requires a **per-connection unique `(key, 12-byte salt)`** (never reuse the same `(key, salt)` across connections or reconnects!).
  - Stack-allocates a 12-byte directional nonce (`[4B DirectionPrefix XOR Salt][8B LE Sequence XOR Salt]`) and 12-byte AAD (`[4B LE PlaintextLength][8B LE Sequence]`), authenticating frame length and stream order.
  - `TryDecryptInPlace` isolates `AesGcm.Decrypt` in a single `catch (CryptographicException)` → returns `false` (mandatory BCL boundary; on UDP `DatagramAesGcmPacketCipher` uses per-`UdpDeliveryMode` lanes and `DisconnectOnDecryptFailed` defaults to `false`).
  - Verified exact-offset in-place aliasing on Linux `.NET` (`AesGcm.Encrypt` / `Decrypt`); cross-OS unit test pins this behavior on every build target.
- **Race-Free Mid-Connection Encryption Upgrade (Handshake Flow):**
  - Supports **both** static `CipherFactory` (at connect) **and** one-time plaintext → encrypted upgrade per connection:
    - **Server side (`peer.ReplyAndEnableEncryption(in req, handshakeResponse, serverCipher)`):**
      1. Atomically transitions `_cipherState: None → Activating` and publishes `_inboundCipher = serverCipher` **before** sending `handshakeResponse` (so the server's I/O thread is already ready to decrypt the client's first encrypted packet).
      2. Sends `handshakeResponse` **in plaintext** via `IFrameWriter.Write`; still inside Layer 1's `_sendLock` (immediately after committing `handshakeResponse`), sets `_outboundCipher = serverCipher` — guaranteeing zero encrypted frames can sneak ahead of `handshakeResponse` and zero plaintext frames can sneak behind it!
      3. Transitions `_cipherState: Activating → Active` (or safely rolls back / disposes `serverCipher` if the peer disconnected concurrently).
    - **Client side (`peer.EnableEncryption(clientCipher)`):**
      - After receiving plaintext `HandshakeResponse`, client enables both `_inboundCipher` and `_outboundCipher` and immediately sends its first encrypted packet (e.g., `LoginRequest`).
    - **Half-Duplex Handshake Barrier Rule:** Because `HandshakeResponse` executes asynchronously on `IPacketDispatcher`, the server waits for the client's first encrypted packet before sending server-initiated encrypted traffic (identical to TLS `ChangeCipherSpec` / SSH `NEWKEYS`).

---

### 4.4 `Peers` & `Sessions` Module

#### 4.4.1 `DunePeer<TApp>` & `PeerTable<TApp>`
- **Zero-Lookup Inbound Binding:** On Layer 1 `OnConnected`, Layer 2 creates `DunePeer<TApp>`, assigns `ctx.Tag = peer`, stores `peer` in `_peersBySlot[ctx.Handle.SlotIndex]`, and enqueues `NetworkWorkItem(Connected, peer)` to `IPacketDispatcher`.
- On Layer 1 `OnFrame`, Layer 2 loads `Unsafe.As<DunePeer<TApp>>(ctx.Tag)!` in **1 pointer read**.
- On Layer 1 `OnDisconnected` (I/O thread): clears `_peersBySlot[slotIndex] = null`, removes peer from `CurrentSession`, fails pending `RequestCorrelator` entries with `ConnectionLost`, disposes active `IPacketCipher` (safe because Layer 1's `_activeIoOps == 0` guarantees neither `ReceiveLoop` nor `IFrameWriter.Write` can ever touch it again), and enqueues `NetworkWorkItem(Disconnected, peer, reason)` to `IPacketDispatcher` (running strictly after all previously enqueued packets for that peer!).
- **Slow-Peer Outbound Drop Guard:** Tracks `int _consecutiveSendDrops` (zero atomic writes on the happy path). When `SendStatus.BufferFull` occurs, reports `PacketDropInfo(Handle, Outbound, SendBufferFull, packetId)`; if `Options.MaxConsecutiveSendDrops > 0` and `Interlocked.Increment(ref _consecutiveSendDrops) >= MaxConsecutiveSendDrops`, disconnects peer with `DisconnectReason.SendBackpressure`.
- **`DunePeer<TApp>` Public Surface:**
  - `ConnectionHandle Handle { get; }`, `TApp App { get; }`, `object? UserState { get; set; }`, `EndPoint? RemoteEndPoint { get; }`, `TimeSpan Uptime { get; }`, `bool IsConnected { get; }`, `bool IsEncrypted { get; }`, `PeerSession<TApp>? CurrentSession { get; }`
  - `SendStatus Send<TPacket>(in TPacket packet) where TPacket : IPacketData<TPacket>`
  - `SendStatus SendBatch<TState>(int maxBatchBytes, ref TState state, PacketBatchAction<TState> write)` & `SendStatus SendBatch(int maxBatchBytes, PacketBatchAction write)` (also forwarded on `DuneClient<TApp>`; zero-alloc with `static` lambda, single cipher call, strict FIFO order)
  - `SendStatus Reply<TRequest, TResponse>(in TRequest request, in TResponse response)` (`TRequest : ICorrelatedPacketData<TRequest>`, `TResponse : ICorrelatedPacketData<TResponse>`)
  - `SendStatus Reply<TResponse>(int correlationId, in TResponse response)` (for async responders that don't keep the request struct)
  - `SendStatus ReplyAndEnableEncryption<TRequest, TResponse>(in TRequest request, in TResponse response, IPacketCipher cipher)` & `bool EnableEncryption(IPacketCipher cipher)`
  - `ValueTask<CorrelationResult<TResponse>> SendRequestAsync<TRequest, TResponse>(TRequest request, TimeSpan timeout, CancellationToken ct = default)`
  - `bool SendRequest<TRequest, TResponse>(TRequest request, TimeSpan timeout, Action<CorrelationResult<TResponse>> callback)`
  - `bool Disconnect(DisconnectReason reason = DisconnectReason.LocalDisconnect)`
  - `bool DisconnectAfterFlush(DisconnectReason reason = DisconnectReason.LocalDisconnect)`

#### 4.4.2 `SessionManager<TApp>` & `PeerSession<TApp>` (Rooms / Channels)
- Optional grouping subsystem exposed on `DuneServer<TApp>.Sessions`.
- Copy-on-write snapshot array `DunePeer<TApp>[] _snapshot` updated under a per-session `System.Threading.Lock` on `Join` / `Leave`.
- `session.Broadcast<TPacket>(in TPacket packet, ConnectionHandle exclude = default)` reads `Volatile.Read(ref _snapshot)` (**0 locks, 0 enumerator allocations**) and returns `(int SentCount, int FailedCount)`.

---

### 4.5 `Correlation` Module (`ICorrelatedPacket` & `RequestCorrelator`)

```csharp
namespace DuneNetworkingInfrastructure.Correlation;

public interface ICorrelatedPacketData<TSelf> : IPacketSerializable<TSelf>
    where TSelf : ICorrelatedPacketData<TSelf>
{
    int CorrelationId { get; set; }
}

public interface ICorrelatedPacket<TSelf, TApp> : ICorrelatedPacketData<TSelf>
    where TSelf : ICorrelatedPacket<TSelf, TApp>
{
    void Execute(DunePeer<TApp> peer);
}

public enum CorrelationFailure : byte
{
    None           = 0,
    TimedOut       = 1,
    ConnectionLost = 2,
    Cancelled      = 3,
    SendFailed     = 4,
    TypeMismatch   = 5,
    QueueFull      = 6, // Exceeded MaxPendingRequestsPerPeer
}
```

- **Wire Reply-Bit Discrimination (Zero Bidirectional Collisions):**
  - `SendRequest*` generates a 31-bit request ID (`int id = Interlocked.Increment(ref _nextId) & 0x7FFF_FFFF; if (id == 0) id = ...`), stores `id` in `_pending`, and writes `id` (bit 31 = `0`) on the wire via `CorrelatedFrameWriter` (reserving `6 + GetMaxByteCount() + overhead`).
  - `peer.Reply` writes `(correlationId & 0x7FFF_FFFF) | int.MinValue` (bit 31 = `1`) on the wire.
  - On receipt (on the user's execution thread inside `NetworkWorkItem.Execute()`!):
    - `RegisterCorrelated`: checks `(wireCid & int.MinValue) != 0`. Bit 31 = `1` routes strictly to `TryCompleteResponse(wireCid & 0x7FFF_FFFF, in packet)`; Bit 31 = `0` sets `packet.CorrelationId = wireCid` and invokes `packet.Execute(peer)`.
    - `RegisterResponse`: strips bit 31 and calls `TryCompleteResponse(wireCid & 0x7FFF_FFFF, in packet)`.
- **Single-Winner Atomic Settlement (`int _state: 0 → 1`):**
  - Pre-check before insert: if `_pending.Count >= MaxPendingRequestsPerPeer` → returns immediately with `CorrelationFailure.QueueFull`.
  - Competing settlement paths: (1) Matching response (`TypeMismatch` if wrong response type), (2) Synchronous send failure (`SendFailed`), (3) Shared timeout sweep (`TimedOut`), (4) Peer disconnect (`ConnectionLost`), (5) Caller cancellation (`Cancelled`).
- **Cancellation-Safe Zero-Allocation `ValueTask` Pooling:**
  - `PendingRequestNode<TResponse>` wraps `ManualResetValueTaskSourceCore<CorrelationResult<TResponse>>` (`RunContinuationsAsynchronously = true`), backed by an open-addressed power-of-2 table (backward-shift deletion) and fixed per-type node pool, returning to the pool inside `GetResult(short token)` **only when `!hasCt || _ctr.Unregister()`** (eliminating any race with a concurrently firing `CancellationToken` callback on a recycled node!).

---

### 4.6 `Runtime` Module (`DuneServer<TApp>`, `DuneClient<TApp>` & Observability)

#### 4.6.1 Drop & Error Observability (Zero Silent Loss)
```csharp
public enum PacketDirection : byte { Inbound = 1, Outbound = 2 }

public enum PacketDropReason : byte
{
    DecryptFailed        = 1,
    MalformedEnvelope    = 2, // Frame < 2 bytes (or < 6 bytes for correlated packet)
    UnknownPacketId      = 3,
    DispatcherRejected   = 4, // IPacketDispatcher.TryEnqueue returned false
    DeserializeFailed    = 5,
    UnmatchedCorrelation = 6,
    SerializeFailed      = 7,
    EncryptFailed        = 8,
    SendBufferFull       = 9,
    PeerClosed           = 10,
}

public readonly record struct PacketDropInfo(
    ConnectionHandle Handle,
    PacketDirection Direction,
    PacketDropReason Reason,
    ushort PacketId);

public enum HandlerExceptionPolicy : byte
{
    Continue       = 0, // Report to OnHandlerException and continue worker loop
    DisconnectPeer = 1, // Report to OnHandlerException and disconnect offending peer
}
```

#### 4.6.2 `DuneServer<TApp>`
- Owns `UdpNetworkHost`, `UdpServerListener`, `PeerTable<TApp>`, `SessionManager<TApp>`, `IPacketDispatcher<TApp>`, and shared correlation sweep timer.
- `Start()` freezes `PacketRegistry<TApp>` and binds the listener (`BoundEndPoint` exposed immediately).
- Lifecycle hooks on `DuneServerOptions<TApp>` (invoked on the dispatcher's execution thread for Connected/Disconnected, never on I/O threads!):
  - `Action<DunePeer<TApp>>? OnPeerConnected`
  - `Action<DunePeer<TApp>, DisconnectReason>? OnPeerDisconnected`
  - `Action<PacketDropInfo>? OnPacketDropped`
- `Broadcast<TPacket>(in TPacket packet, ConnectionHandle exclude = default)` iterates `0 .. HighWaterSlotIndex` in `PeerTable<TApp>` with **0 allocations**.
- `StopAsync()` / `DisposeAsync()` stops accepting, disconnects all peers (failing pending correlated requests when disconnected items execute or are discarded), stops sweep timer, and awaits `NetworkHost.ShutdownAsync()`.

#### 4.6.3 `DuneClient<TApp>` & Hardened `ReconnectPolicy`
- **States (`ClientConnectionState`):** `Disconnected`, `Connecting`, `Connected`, `Reconnecting`, `FailedInitial`, `FailedRetriesExhausted`, `Disposed`.
- **Hardened `ReconnectPolicy`:**
  - `Enabled` (default `true`), `MaxAttempts` (default `5`), `InitialDelay` (default `1 s`), `MaxDelay` (default `30 s`), `BackoffMultiplier` (default `2.0`, floored at `>= 1.0`, `NaN`/`Infinity` normalized), `Jitter` (default `0.0`, range `0.0 .. 1.0`, applied symmetrically and capped to `MaxDelay` after draw with overflow-safe tick math).
- **Generation Safety:** Each successful connection creates a fresh `DunePeer<TApp>` bound to the new `ConnectionHandle`. Unexpected disconnects fail pending requests on the dead peer with `ConnectionLost`, publish `Reconnecting` before arming the retry timer, and retry in the background until reconnected, exhausted (`FailedRetriesExhausted`), or stopped by `DisconnectAsync()` / `DisposeAsync()`.

---

## 5. Configuration Defaults & Invariants

| Option | Side | Default | Notes |
| :--- | :--- | :--- | :--- |
| `Transport` (`NetworkHostOptions`) | Both | Layer 1 defaults (`128 KiB` slabs, `2B` LE header, `16` in-flight slabs) | `DuneClient` defaults `MaxConnections = 1`, `PreAllocatedConnections = 1`. |
| `Listener` (`ListenerOptions`) | Server | `Backlog = 2,048`, `DualMode = true` | Passed directly to `NetworkHost.StartListener`. |
| `CipherFactory` | Both | `null` (plaintext or handshake upgrade) | Optional static per-connection factory; alternatively upgrade mid-connection via `ReplyAndEnableEncryption` / `EnableEncryption`. |
| `DisconnectOnInvalidInbound` | Server / Client | `true` | Applies to `MalformedEnvelope` and `DeserializeFailed`. |
| `DisconnectOnDecryptFailed` | Server / Client | `false` | Pre-commit `TryAuthenticateFrame` drops & reports `DecryptFailed` without disconnecting unless set to `true`. |
| `MaxConsecutiveSendDrops` | Server / Client | `0` (drop + report only) | Set `> 0` to auto-disconnect slow peers with `DisconnectReason.SendBackpressure`. |
| `CorrelationSweepInterval` | Both | `100 ms` | Shared lightweight timer scanning active correlators only. |
| `MaxPendingRequestsPerPeer` | Both | `256` | Bounded waiting table per peer; overflow fails immediately with `CorrelationFailure.QueueFull`. |
| `ReconnectPolicy` | Client | Enabled (`5` attempts, `1s → 30s`, `2.0x`, `Jitter = 0.0`) | Deliberate `DisconnectAsync()` suppresses reconnect cleanly. |
