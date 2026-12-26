# `DuneNetworkingInfrastructure` Tuning Guide

A quick reference for choosing dispatcher, batching, backpressure, and transport settings for different applications. Every choice below is opt-in and **preserves strict per-peer FIFO order** (`Connected → Packet* → Disconnected`).

## Scenario Matrix

| Setting | Fast Action / Arena *(TCP)* | MMO / Open World | Chat / Lobby / Turn-Based | High-Throughput RPC / Backend |
| :--- | :--- | :--- | :--- | :--- |
| **Send API** | `peer.Send()` *(immediate)* | `peer.SendBatch(≤ 1,200 B)` per tick *(mix `Send()` for urgent events)* | `peer.Send()` *(low rate)* | `SendBatch()` for bursts, `SendRequestAsync()` |
| **Dispatcher** | `ManualPumpDispatcher` *(fixed tick)* or `ShardedWorkerDispatcher(spinIterations: 2048)` | `ManualPumpDispatcher` *(single-thread world)* or `ShardedWorkerDispatcher(spinIterations: 0)` | `ShardedWorkerDispatcher(spinIterations: 0)` | `ShardedWorkerDispatcher(spinIterations: 1024–4096)` |
| **Underlying `HeaderWidth`** | `OneByte` (`≤ 255 B`) or `TwoBytes` | `TwoBytes` | `TwoBytes` | `TwoBytes` or `FourBytes` |
| **`ReceiveBufferBytes` / `SendBufferBytes`** | `8K–16K` | `16K–32K` | `4K–8K` | `64K–128K` |
| **`MaxInFlightReceiveSlabs`** | `2–4` | `4–8` | `2` | `8–16` |
| **`MaxConsecutiveSendDrops`** | `5–20` *(drop lagging peers fast)* | `20–50` | `50+` or `0` | `0` or tuned to SLA |
| **`IdleTimeout`** | `10–20 s` + heartbeats | `30–60 s` + heartbeats | `2–5 min` or `TimeSpan.Zero` | App-specific |
| **`CorrelationSweepInterval`** | `100 ms` *(or `Zero` if unused)* | `100–250 ms` | `250–500 ms` | `50–100 ms` |
| **`MaxPendingRequestsPerPeer`** | `32–64` | `64–256` | `32–64` | `256–1,024` |

## Practical Tips

### 1. When to Use `SendBatch` vs `Send`
- **With encryption (`AesGcmPacketCipher`):** On Linux OpenSSL, `AesGcm` pays a fixed per-call setup cost (~`1.75 µs`) regardless of whether the payload is `32 B` or `256 B`. Packing `8 × 32 B` packets into one `SendBatch` measured **`5.4×–5.75×` higher encrypted packet rate** (`0 B` steady-state allocations when using a `static` lambda) with **1 cipher call** and **1 dispatcher work item** instead of 8.
- **Keep `maxBatchBytes ≤ 1,200`** when sending over the public internet so the entire encrypted batch stays inside a single Ethernet/IPv6/mobile TCP segment.
- **Mixing is safe:** You can call `Send()` for urgent events and `SendBatch()` for tick updates on the same peer — TCP stream order and dispatcher execution order remain strictly FIFO.
- **Don't bother batching** if you already send a single composite snapshot packet per tick (or plaintext low-rate messages).

### 2. When to Raise `spinIterations`
- Leave **`spinIterations = 0` (default)** on oversubscribed machines, shared containers, or chat/idle-heavy servers where burning idle CPU hurts other threads.
- Try **`spinIterations: 2048–8192`** on dedicated LAN/RPC hosts with spare CPU cores. In our encrypted loopback benchmark, `spin=8192` lowered mean RTT from **`58.8 µs → 33.9 µs`** (`p99`: **`144.6 µs → 64.9 µs`**).
- Test under your real load — under heavy host CPU contention (`load avg > cores`), aggressive spinning gives diminishing returns and can raise tail latency.

### 3. Picking a Dispatcher
- **`ShardedWorkerDispatcher`:** Best default for independent peers, chat, lobbies, RPC, and room-based servers (multi-core scaling with strict per-peer ordering).
- **`ManualPumpDispatcher`:** Best for single-threaded fixed-tick game worlds where all game state lives lock-free on one thread.
- **Custom `IPacketDispatcher<TApp>`:** Implement `TryEnqueue(NetworkWorkItem<TApp>)` to route straight into your own actor system, ECS scheduler, or job queue.

### 4. Security & Handshake Reminder
- Always generate a **unique `(key, 12-byte salt)`** per connection and per reconnect for `AesGcmPacketCipher`.
- For mid-connection encryption upgrade (`ReplyAndEnableEncryption` / `EnableEncryption`), wait for the client's first encrypted packet before sending server-initiated encrypted messages.
- **`OneByte` header + `AesGcmPacketCipher`:** The `16 B` authentication tag reduces the `255 B` framed payload limit to **`237 B`** for single fire-and-forget packets (`2 B` packet ID) and **`233 B`** for correlated packets (`6 B` header) or batch payload budget (`4 B` envelope + `2 B` sub-frame length prefix).
- **`PacketBatchWriter` & `FourBytes` limits:** Each sub-packet inside `PacketBatchWriter` is capped at **`65,535 B`** (`ushort` length prefix). When using `HeaderWidth = FourBytes`, `DuneServer`/`DuneClient` default `MaxPayloadLength` to **`65,535 B`** unless explicitly overridden via `NetworkHostOptions.MaxPayloadLength`.
- **Cancelled connects:** `DuneClient.ConnectAsync(cancellationToken)` returns a failed `ConnectResult` with `SocketError.OperationAborted` on cancellation without throwing `OperationCanceledException`.

### 5. Transport-Level Tuning
For raw socket options (`HeaderWidth`, slab sizes, `TcpNoDelay`, `TimeoutReaper`, and Linux limits like `nf_conntrack_max` and `DOTNET_GCHeapHardLimit`), see the standalone [`DuneNetworking` Tuning Guide](../../DuneNetworking/docs/TUNING-GUIDE.md).

### 6. Honest Reality Check for Twitch FPS
TCP is ideal for reliable ordered games (MMOs, strategy, turn-based, survival, chat, lobbies, backend RPC). If you are building a fast-paced competitive FPS over lossy public internet or mobile networks, TCP Head-of-Line blocking on dropped packets cannot be tuned away — use a UDP transport for unreliable state snapshots.
