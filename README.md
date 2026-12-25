# DuneNetworkingInfrastructure

[![Version](https://img.shields.io/badge/version-1.0.0-blue.svg)](#)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
[![.NET](https://img.shields.io/badge/.NET-11.0-512BD4.svg)](https://dotnet.microsoft.com/)
[![C#](https://img.shields.io/badge/C%23-15-239120.svg)](#)
[![NativeAOT](https://img.shields.io/badge/NativeAOT-compatible-brightgreen.svg)](#)
[![Platform](https://img.shields.io/badge/platform-Linux%20%7C%20Windows%20%7C%20macOS-lightgrey.svg)](#)
[![Unsafe](https://img.shields.io/badge/unsafe-none-success.svg)](#)

A multi-threaded, zero-allocation **packet-based server & client networking library** built on top of [`DuneNetworking`](https://github.com/DuneGameStudio/DuneNetworking) for 64-bit `.NET 11`.

## What It Does

`DuneNetworkingInfrastructure` sits on top of `DuneNetworking` and turns raw framed bytes into a ready-to-use application networking stack:

1. **Define packets** (`IPacket` / `ICorrelatedPacket`) with zero-copy `PacketWriter` / `PacketReader` serialization and packet logic right on the struct/class
2. **Register packets in code** (`PacketRegistry<TApp>`) — zero reflection, NativeAOT-safe, compiled into an O(1) jump table
3. **Construct `DuneServer<TApp>` or `DuneClient<TApp>` and call `Start()` / `ConnectAsync()`** — pick your threading model via `IPacketDispatcher<TApp>` (sharded multi-core workers, single-threaded game-loop pump, or your own queue)

All packet deserialization, handlers, and connect/disconnect callbacks run **off the I/O threads**, preserving strict per-peer ordering (`Connected → Packet* → Disconnected`) with **`0 B` steady-state allocations**.

## Key Features

- **Flexible threading (`IPacketDispatcher<TApp>`):** Use built-in `ShardedWorkerDispatcher` (multi-core, zero-alloc per-shard rings, optional `spinIterations` spin-then-park), `ManualPumpDispatcher` (tick/game loops), or implement the single-method `TryEnqueue` interface
- **Zero-allocation packets, batching & correlation:** `struct` packets serialize directly into pinned send buffers; opt-in `SendBatch` packs multiple packets into one frame and one cipher call (preserving strict FIFO order); `SendRequestAsync` uses pooled `ValueTask` nodes with reply-bit collision immunity
- **In-place encryption:** Built-in `AesGcmPacketCipher` (hardware-accelerated AEAD with directional sequence nonces and AAD) and `XorPacketCipher`, supporting both static setup and race-free mid-connection plaintext → encrypted handshake upgrade
- **Peers, rooms & broadcasts:** O(1) slot-indexed `PeerTable`, lock-free snapshot `SessionManager` rooms, slow-peer `MaxConsecutiveSendDrops` protection, and `OnPacketDropped` reporting (zero silent drops)
- **Resilient client:** `DuneClient<TApp>` with generation-isolated peers and exponential-backoff + jitter `ReconnectPolicy`
- **100% pure managed C#** (`AllowUnsafeBlocks = false`, NativeAOT-compatible)

## Prerequisites

- `.NET 11` SDK (`net11.0`, 64-bit process)
- Sibling checkout of `DuneNetworking` at `../DuneNetworking` (referenced by `DuneNetworkingInfrastructure.csproj`)

## Build & Test

```bash
dotnet build DuneNetworkingApplicationInfrastructure.sln -c Release
dotnet test DuneNetworkingApplicationInfrastructure.sln -c Release
```

To reference it in your project:

```xml
<ProjectReference Include="path/to/DuneNetworkingApplicationInfrastructure/src/DuneNetworkingInfrastructure/DuneNetworkingInfrastructure.csproj" />
```

## How to Use

### 1. Define Packets

```csharp
using DuneNetworkingInfrastructure.Correlation;
using DuneNetworkingInfrastructure.Packets;
using DuneNetworkingInfrastructure.Peers;

// Fire-and-forget packet (wire: [2B PacketId][8B Ticks])
public struct PingPacket : IPacket<PingPacket, MyApp>
{
    public static ushort PacketId => 0x0001;
    public long Ticks;

    public int GetMaxByteCount() => 8;
    public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt64(Ticks);

    public static bool TryRead(ref PacketReader reader, out PingPacket packet)
    {
        packet = default;
        return reader.TryReadInt64(out packet.Ticks);
    }

    // Runs on your dispatcher thread — never on an I/O thread.
    public void Execute(DunePeer<MyApp> peer) => peer.Send(in this);
}

// Correlated request/response (wire: [2B PacketId][4B CorrelationId (auto)][Fields])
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

### 2. Register & Start a Server

```csharp
using System.Net;
using DuneNetworking;
using DuneNetworkingInfrastructure;
using DuneNetworkingInfrastructure.Dispatch;

var app = new MyApp();
var registry = new PacketRegistry<MyApp>()
    .Register<PingPacket>()
    .RegisterCorrelated<LoginRequest>();

// Pick your threading model:
await using var dispatcher = new ShardedWorkerDispatcher<MyApp>(Environment.ProcessorCount);
// or: using var dispatcher = new ManualPumpDispatcher<MyApp>(); // call dispatcher.Pump() in your tick loop

await using var server = new DuneServer<MyApp>(app, registry, dispatcher, new DuneServerOptions<MyApp>
{
    BindEndPoint = new IPEndPoint(IPAddress.IPv6Any, 7777),
    Transport = new NetworkHostOptions { MaxConnections = 10_000 },
    MaxConsecutiveSendDrops = 20, // Optional: auto-disconnect slow peers
    OnPacketDropped = info => { /* log/track drops */ },
});

server.Start();
```

### 3. Connect & Send Requests from a Client

```csharp
await using var client = new DuneClient<MyApp>(app, registry, dispatcher, new DuneClientOptions<MyApp>
{
    RemoteEndPoint = new IPEndPoint(IPAddress.Loopback, 7777),
    Reconnect = new ReconnectPolicy { Enabled = true, MaxAttempts = 5, Jitter = 0.2 },
});

if ((await client.ConnectAsync()).IsSuccess)
{
    client.Send(new PingPacket { Ticks = Environment.TickCount64 });

    CorrelationResult<LoginResponse> res = await client.SendRequestAsync<LoginRequest, LoginResponse>(
        new LoginRequest { Name = "Alice" },
        timeout: TimeSpan.FromSeconds(5));
}
```

### 4. Optional: Mid-Connection Encryption Upgrade & Rooms

```csharp
// Server: send handshake response in plaintext, then encrypt all subsequent traffic atomically
peer.ReplyAndEnableEncryption(in req, response, new AesGcmPacketCipher(key, salt, CipherEndpointRole.Server));

// Client: activate matching cipher immediately upon receiving the plaintext response
client.Peer!.EnableEncryption(new AesGcmPacketCipher(key, salt, CipherEndpointRole.Client));

// Rooms / groups (zero-allocation lock-free snapshot broadcast)
var room = server.Sessions.GetOrCreateSession("lobby");
server.Sessions.JoinSession(peer, room);
room.Broadcast(new PingPacket { Ticks = Environment.TickCount64 });
```

> **Note:** Always use a unique `(key, 12-byte salt)` pair per connection and reconnect.

### 5. Optional: Zero-Alloc Packet Batching (`SendBatch`) & Spin-Then-Park

Pack multiple small packets (and correlated replies via `TryAddReply`) into one frame and one cipher call while keeping strict per-peer FIFO order:

```csharp
var state = (Move: movePkt, Shot: shotPkt);
peer.SendBatch(maxBatchBytes: 1_200, ref state, static (ref PacketBatchWriter batch, ref (MovePkt Move, ShotPkt Shot) s) =>
    batch.TryAdd(in s.Move) &&
    batch.TryAdd(in s.Shot));

// Optional low-latency wake tuning (default 0 = immediate park; keep 0 on oversubscribed hosts):
await using var fastDispatcher = new ShardedWorkerDispatcher<MyApp>(
    workerCount: Environment.ProcessorCount,
    spinIterations: 2_048);
```

> **Note:** `PacketId 0xFFFF` is reserved internally for batch envelopes. Returning `false` from the batch callback (or adding zero packets) rolls back cleanly without advancing the cipher nonce.

## Key Options (`DuneServerOptions` / `DuneClientOptions`)

| Option | Default | Purpose |
| :--- | :--- | :--- |
| `Transport` | `DuneNetworking` defaults | Buffers, header width, payload limits, timeouts |
| `CipherFactory` | `null` | Optional per-connection cipher created at connect time |
| `DisconnectOnInvalidInbound` | `true` | Closes peers on malformed envelopes / failed deserialization |
| `MaxConsecutiveSendDrops` | `0` (report only) | Auto-disconnect threshold for slow readers (`SendBackpressure`) |
| `CorrelationSweepInterval` | `100 ms` | Shared timer expiring pending `SendRequestAsync` calls |
| `MaxPendingRequestsPerPeer` | `256` | Upper cap on concurrent pending correlated requests |
| `Reconnect` *(client)* | Enabled (`5` attempts, `1s → 30s`) | Exponential backoff + jitter auto-reconnect |

## Performance Notes (`.NET 11`, Linux Loopback, Ryzen 5 3600)

- **`0 B`** steady-state allocations across plaintext echo, AES-GCM echo, and correlated `SendRequestAsync`
- **`~2.46M msg/s`** (`1.23M rt/s`, `32 B` payload) and **`40.4 Gbps`** full-duplex (`4 KiB` payload) across 64 connections (only ~7–10% overhead over raw `DuneNetworking`)
- Tested up to **`262,135`** live concurrent TCP connections (capped by Linux's default `nf_conntrack_max = 262,144`)

## Documentation

- [Tuning Guide](docs/TUNING-GUIDE.md)
- [Architectural & Functional Specification](docs/specs/DUNE-INFRA-SPEC.md)
- [Implementation & Verification Plan](docs/plans/DUNE-INFRA-PLAN.md)

## License

Licensed under the [MIT License](LICENSE) — free to use, modify, and distribute (including commercially) as long as the copyright notice (`Abdulrahman Hashem, Dune Game Studio`) and license text are included.
