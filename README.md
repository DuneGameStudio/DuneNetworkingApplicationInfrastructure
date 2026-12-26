# DuneNetworkingInfrastructure (`DuneNetworkingInfrastructureUDP` Branch)

[![Version](https://img.shields.io/badge/version-1.0.0--udp-blue.svg)](#)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
[![.NET](https://img.shields.io/badge/.NET-11.0-512BD4.svg)](https://dotnet.microsoft.com/)
[![C#](https://img.shields.io/badge/C%23-15-239120.svg)](#)
[![NativeAOT](https://img.shields.io/badge/NativeAOT-compatible-brightgreen.svg)](#)
[![Platform](https://img.shields.io/badge/platform-Linux%20%7C%20Windows%20%7C%20macOS-lightgrey.svg)](#)
[![Unsafe](https://img.shields.io/badge/unsafe-none-success.svg)](#)

A multi-threaded, zero-allocation **packet-based UDP server & client networking library** built on top of [`DuneNetworkingUDP`](https://github.com/DuneGameStudio/DuneNetworkingUDP) for 64-bit `.NET 11`.

> **Branch note:** This `DuneNetworkingInfrastructureUDP` branch swaps the underlying transport from TCP (`DuneNetworking`, on `main`/`dev`) to unreliable & unreliable-sequenced UDP (`DuneNetworkingUDP`).

## What It Does

`DuneNetworkingInfrastructure` sits on top of `DuneNetworkingUDP` and turns raw MTU-safe datagrams into a ready-to-use real-time application networking stack:

1. **Define packets** (`IPacket` / `ICorrelatedPacket`) with zero-copy `PacketWriter` / `PacketReader` serialization and packet logic right on the struct/class
2. **Register packets in code** (`PacketRegistry<TApp>`) — zero reflection, NativeAOT-safe, compiled into an O(1) jump table
3. **Construct `DuneServer<TApp>` or `DuneClient<TApp>` and call `Start()` / `ConnectAsync()`** — pick your threading model via `IPacketDispatcher<TApp>` (sharded multi-core workers, single-threaded game-loop pump, or your own queue)

All packet deserialization, handlers, and connect/disconnect callbacks run **off the I/O threads**, preserving strict per-peer sequential execution (`Connected → Packet* → Disconnected`) with **`0 B` steady-state allocations**.

## Key Features

- **Per-message delivery modes (`UdpDeliveryMode`):** Default `UnreliableSequenced` (drops stale datagrams in O(1), zero Head-of-Line blocking) or `Unreliable` (out-of-order with 64-bit replay filter), freely mixable per call on the same peer
- **Datagram-safe in-place encryption (`DatagramAesGcmPacketCipher`):** Appends an explicit 8-byte wire sequence + 16-byte AES-GCM tag with a 64-packet sliding replay window — survives packet loss and reordering cleanly while supporting full-duplex concurrency and race-free mid-session upgrade (`ReplyAndEnableEncryption` / `EnableEncryption`)
- **Zero-allocation packets, batching & correlation:** `struct` packets serialize straight into pinned/stack send buffers; `SendBatch` packs multiple packets into a single MTU-safe datagram and one cipher call; `SendRequestAsync` uses pooled `ValueTask` nodes with reply-bit collision immunity
- **Flexible threading (`IPacketDispatcher<TApp>`):** `ShardedWorkerDispatcher` (multi-core, zero-alloc per-shard rings, optional `spinIterations`), `ManualPumpDispatcher` (tick/game loops), or custom `TryEnqueue`
- **Peers, rooms & safety:** O(1) slot-indexed `PeerTable`, lock-free snapshot `SessionManager` rooms, `MaxConsecutiveSendDrops` protection, `OnPacketDropped` reporting, and exponential-backoff + jitter `ReconnectPolicy`
- **100% pure managed C#** (`AllowUnsafeBlocks = false`, NativeAOT-compatible)

## Prerequisites

- `.NET 11` SDK (`net11.0`, 64-bit process)
- Sibling checkout of [`DuneNetworkingUDP`](https://github.com/DuneGameStudio/DuneNetworkingUDP) at `../DuneNetworkingUDP`

## Build & Test

```bash
dotnet build DuneNetworkingApplicationInfrastructure.sln -c Release
dotnet test -c Release
```

## How to Use

### 1. Define Packets

```csharp
using DuneNetworkingUDP;
using DuneNetworkingInfrastructure.Correlation;
using DuneNetworkingInfrastructure.Packets;
using DuneNetworkingInfrastructure.Peers;

public struct PlayerMovePacket : IPacket<PlayerMovePacket, MyApp>
{
    public static ushort PacketId => 0x0001;
    public float X, Y;

    public int GetMaxByteCount() => 8;
    public bool TryWrite(ref PacketWriter writer) => writer.TryWriteSingle(X) && writer.TryWriteSingle(Y);

    public static bool TryRead(ref PacketReader reader, out PlayerMovePacket packet)
    {
        packet = default;
        return reader.TryReadSingle(out packet.X) && reader.TryReadSingle(out packet.Y);
    }

    // Runs on your dispatcher thread — never on an I/O thread.
    public void Execute(DunePeer<MyApp> peer) => peer.Send(in this, UdpDeliveryMode.UnreliableSequenced);
}

public struct LoginRequest : ICorrelatedPacket<LoginRequest, MyApp>
{
    public static ushort PacketId => 0x0010;
    public int CorrelationId { get; set; }
    public string? Name;

    public int GetMaxByteCount() => PacketWriter.GetMaxStringByteCount(Name);
    public bool TryWrite(ref PacketWriter writer) => writer.TryWriteString(Name);

    public static bool TryRead(ref PacketReader reader, out LoginRequest packet)
    {
        packet = default;
        return reader.TryReadString(out packet.Name);
    }

    public void Execute(DunePeer<MyApp> peer)
        => peer.Reply(in this, new LoginResponse { Accepted = true });
}

public struct LoginResponse : ICorrelatedPacketData<LoginResponse>
{
    public static ushort PacketId => 0x0011;
    public int CorrelationId { get; set; }
    public bool Accepted;

    public int GetMaxByteCount() => 1;
    public bool TryWrite(ref PacketWriter writer) => writer.TryWriteBool(Accepted);

    public static bool TryRead(ref PacketReader reader, out LoginResponse packet)
    {
        packet = default;
        return reader.TryReadBool(out packet.Accepted);
    }
}
```

### 2. Register & Start a UDP Server

```csharp
using System.Net;
using DuneNetworkingUDP;
using DuneNetworkingInfrastructure;
using DuneNetworkingInfrastructure.Dispatch;

var app = new MyApp();
var registry = new PacketRegistry<MyApp>()
    .Register<PlayerMovePacket>()
    .RegisterCorrelated<LoginRequest>();

await using var dispatcher = new ShardedWorkerDispatcher<MyApp>(Environment.ProcessorCount);

await using var server = new DuneServer<MyApp>(app, registry, dispatcher, new DuneServerOptions<MyApp>
{
    BindEndPoint = new IPEndPoint(IPAddress.IPv6Any, 7778),
    Transport = new UdpNetworkHostOptions
    {
        MaxConnections = 10_000,
        MaxDatagramBytes = UdpNetworkHostOptions.DefaultDatagramBytes, // 1,200 B MTU-safe
        RequireHandshakeCookie = true,
        AllowAddressMigration = true,
    },
    Listener = new UdpListenerOptions { ReusePortSockets = Math.Clamp(Environment.ProcessorCount, 1, 4) },
    DefaultDeliveryMode = UdpDeliveryMode.UnreliableSequenced,
    MaxConsecutiveSendDrops = 20,
    OnPacketDropped = info => { /* log/track drops */ },
});

server.Start();
```

### 3. Connect & Send Requests from a Client

```csharp
await using var client = new DuneClient<MyApp>(app, registry, dispatcher, new DuneClientOptions<MyApp>
{
    RemoteEndPoint = new IPEndPoint(IPAddress.Loopback, 7778),
    Reconnect = new ReconnectPolicy { Enabled = true, MaxAttempts = 5, Jitter = 0.2 },
});

if ((await client.ConnectAsync()).IsSuccess)
{
    client.Send(new PlayerMovePacket { X = 1f, Y = 2f }, UdpDeliveryMode.UnreliableSequenced);

    // For rare control actions over lossy UDP, keep handlers idempotent and retry on timeout.
    CorrelationResult<LoginResponse> res = await client.SendRequestAsync<LoginRequest, LoginResponse>(
        new LoginRequest { Name = "Alice" },
        timeout: TimeSpan.FromSeconds(2));
}
```

### 4. Mid-Session Encryption Upgrade (`DatagramAesGcmPacketCipher`) & Rooms

```csharp
// Server: send handshake reply in plaintext, then encrypt all subsequent datagrams atomically.
// Ownership transfers to the peer iff UdpSendStatus.Sent is returned.
peer.ReplyAndEnableEncryption(in req, response, new DatagramAesGcmPacketCipher(key, salt, CipherEndpointRole.Server));

// Client: activate matching cipher immediately upon receiving the plaintext response.
// Ownership transfers to the peer iff true is returned.
client.Peer!.EnableEncryption(new DatagramAesGcmPacketCipher(key, salt, CipherEndpointRole.Client));

// Rooms / groups (zero-allocation lock-free snapshot broadcast)
var room = server.Sessions.JoinSession(peer, "arena-1");
room.Broadcast(new PlayerMovePacket { X = 1f, Y = 2f });
```

> **Important:** Always use a unique `(key, 12-byte salt)` pair per connection and reconnect. On UDP, prefer `DatagramAesGcmPacketCipher` over stream-sequential `AesGcmPacketCipher` so dropped/reordered datagrams never break nonce synchronization.

### 5. Zero-Alloc Datagram Batching (`SendBatch`)

Pack multiple small packets into **one MTU-safe datagram (`≤ 1,183 B` usable `maxBatchBytes` plaintext, `≤ 1,159 B` encrypted)** and one cipher call:

```csharp
var state = (Move: movePkt, Shot: shotPkt);
peer.SendBatch(maxBatchBytes: 1_100, ref state, static (ref PacketBatchWriter batch, ref (MovePkt Move, ShotPkt Shot) s) =>
    batch.TryAdd(in s.Move) &&
    batch.TryAdd(in s.Shot));
```

## Key Options (`DuneServerOptions` / `DuneClientOptions`)

| Option | Default | Purpose |
| :--- | :--- | :--- |
| `Transport` | `UdpNetworkHostOptions` defaults | MTU (`1,200 B`), cookie handshake, migration, heartbeats, idle timeout |
| `Listener` *(server)* | `UdpListenerOptions` defaults | Linux `SO_REUSEPORT` sockets, dual-mode IPv6 |
| `DefaultDeliveryMode` | `UnreliableSequenced` | Default delivery mode for `Send`, `SendBatch`, `Reply`, `Broadcast` |
| `CipherFactory` | `null` | Optional per-peer cipher created on connect |
| `DisconnectOnInvalidInbound` | `true` | Closes peers on malformed envelopes / failed deserialization |
| `DisconnectOnDecryptFailed` | `false` | Closes peers on decryption/auth failure (default drops & reports `DecryptFailed` pre-commit) |
| `MaxConsecutiveSendDrops` | `0` (report only) | Auto-disconnect threshold on repeated `BufferFull` drops |
| `CorrelationSweepInterval` | `100 ms` | Shared timer expiring pending `SendRequestAsync` calls |
| `MaxPendingRequestsPerPeer` | `256` *(max `1,048,576`)* | Upper cap on concurrent pending correlated requests |
| `Reconnect` *(client)* | Enabled (`5` attempts, `1s → 30s`) | Exponential backoff + jitter auto-reconnect |

## Performance Notes (`.NET 11`, Linux Loopback, Ryzen 5 3600)

- **`0 B`** steady-state heap allocations across plaintext echo, `DatagramAesGcmPacketCipher` echo, and correlated `SendRequestAsync`
- **`~31–34 µs`** end-to-end UDP loopback round-trip (including off-I/O-thread `ShardedWorkerDispatcher` handoff)
- NativeAOT (`linux-x64`) verified with **`0`** trim/AOT warnings

## Documentation

- [UDP Tuning Guide](docs/TUNING-GUIDE.md)
- [Architectural & Functional Specification](docs/specs/DUNE-INFRA-SPEC.md)
- [Implementation & Verification Plan](docs/plans/DUNE-INFRA-PLAN.md)

## License

Licensed under the [MIT License](LICENSE) — free to use, modify, and distribute (including commercially) as long as the copyright notice (`Abdulrahman Hashem, Dune Game Studio`) and license text are included.
