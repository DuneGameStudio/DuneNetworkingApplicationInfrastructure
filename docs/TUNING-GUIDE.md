# `DuneNetworkingInfrastructure` Tuning Guide *(UDP Branch)*

A practical handbook for configuring `DuneNetworkingInfrastructure` on top of `DuneNetworkingUDP`.

## Scenario Matrix

| Setting | Competitive FPS / Action Arena | MMO Movement / Combat | Voice / Telemetry | Trusted 1-RTT LAN |
| :--- | :--- | :--- | :--- | :--- |
| **`DefaultDeliveryMode`** | `UnreliableSequenced` | `UnreliableSequenced` | `Unreliable` | `UnreliableSequenced` |
| **`Cipher`** | `DatagramAesGcmPacketCipher` *(+24 B)* | `DatagramAesGcmPacketCipher` | `DatagramAesGcmPacketCipher` or plaintext | Optional (`DatagramAesGcmPacketCipher` / `XorPacketCipher`) |
| **`SendBatch` budget** | `≤ 1,159 B` *(encrypted; `1,100 B` safe headroom)* | `≤ 1,159 B` | Per-frame payload | Up to `NegotiatedMaxPayload - 4 - overhead` |
| **`Dispatcher`** | `ManualPumpDispatcher` *(tick)* or `ShardedWorkerDispatcher(spinIterations: 2048)` | `ManualPumpDispatcher` or `ShardedWorkerDispatcher(spinIterations: 0)` | `ShardedWorkerDispatcher(spinIterations: 0)` | `ShardedWorkerDispatcher(spinIterations: 1024–4096)` |
| **`MaxDatagramBytes`** | `1,200` (`1,187 B` payload) | `1,200` | `512`–`1,200` | `1,200`–`1,472` |
| **`ReusePortSockets`** *(Linux)* | `Math.Clamp(cores, 2, 8)` | `Math.Clamp(cores, 2, 8)` | `2`–`4` | `2`–`4` |
| **`RequireHandshakeCookie`** | `true` | `true` | `true` | `false` |
| **`AllowAddressMigration`** | `true` | `true` | `true` | `false` |
| **`DisconnectOnDecryptFailed`** | `false` *(drop + report)* | `false` | `false` | `false` *(opt-in `true` for strict fail-close)* |
| **`MaxConsecutiveSendDrops`** | `10–25` | `20–50` | `0` or tuned | `0` |
| **`CorrelationSweepInterval`** | `100 ms` | `100–250 ms` | `Zero` if unused | `50–100 ms` |

## Practical Tips

### 1. Always Use `DatagramAesGcmPacketCipher` Over UDP
- Stream-sequential `AesGcmPacketCipher` expects every frame to arrive in exact order with zero drops.
- **`DatagramAesGcmPacketCipher`** appends an explicit 8-byte wire sequence number + 16-byte GCM tag (`24 B` total overhead) with **independent per-`UdpDeliveryMode` lanes** (`UnreliableSequenced` and `Unreliable` each have their own outbound sequence counter, 64-packet sliding replay window, nonce direction bit, and 13-byte AAD) — surviving packet loss, duplication, reordering, and mixed delivery modes on the same session with **`0 B`** steady-state allocations and zero cross-lane replay.
- Reserve **`1,200 - 13 - 24 = 1,163 B`** max plaintext per datagram (**`1,159 B`** usable `SendBatch` body after the 4-byte batch header) when encryption is enabled on the default MTU.

### 1b. Pre-Commit Authentication (`TryAuthenticateFrame` & `DisconnectOnDecryptFailed`)
- Layer 2 overrides `IUdpTransportCallbacks.TryAuthenticateFrame` so cipher authentication/decryption runs **before** Layer 1 commits `ReplayWindow64`, address migration, or `IdleTimeout` refreshes.
- `DisconnectOnDecryptFailed` defaults to **`false`** on UDP: forged, replayed, or `>64`-late datagrams drop and report `PacketDropReason.DecryptFailed` without disconnecting, migrating, or advancing the replay window. Opt in to `DisconnectOnDecryptFailed = true` only when fail-close behavior is explicitly desired.

### 2. Idempotent Control Actions & Retries
- UDP has **no retransmission queue** (that is why it never suffers Head-of-Line stalls).
- For continuous state (movement, aim, positions, health snapshots), simply send the latest state every tick in `UnreliableSequenced` mode — dropped packets self-heal on the next tick.
- For rare one-off control actions (`JoinRequest`, match start, loadout change), make the server handler **idempotent** and retry `SendRequestAsync` with a short timeout (e.g., `500 ms–1 s` × `5` attempts) while passing a `CancellationToken` if `CorrelationSweepInterval == TimeSpan.Zero`.

### 3. Batching & Encryption Efficiency (`SendBatch`)
- Packing multiple small entity updates into one `SendBatch(maxBatchBytes: 1_100, ...)` pays the AES-GCM tag/setup overhead **once per datagram** instead of once per packet, reduces kernel `sendto`/`recvfrom` syscalls, and keeps everything inside a single unfragmented IP packet.
- If a sub-packet fails deserialization with `DisconnectOnInvalidInbound = true` (or calls `peer.Disconnect`), `NetworkWorkItem.ExecuteBatch` immediately stops processing subsequent sub-packets in that batch.

### 4. Mid-Session Encryption Upgrade Ownership
- `ReplyAndEnableEncryption`: ownership of `cipher` transfers to the peer **if and only if `UdpSendStatus.Sent` is returned**; on any other status or exception, the peer rolls back cleanly and the caller owns disposal.
- `EnableEncryption`: ownership transfers **if and only if `true` is returned**.
- Both serialize against concurrent `Send`/`SendBatch`/`Reply`/`SendRequest` via the peer's `_sendLock`, preventing plaintext leaks after the upgrade reply.

### 5. `ManualPumpDispatcher` vs `ShardedWorkerDispatcher`
- **`ManualPumpDispatcher`:** Ideal for fixed-tick authoritative game servers (all joins, intents, and disconnects execute lock-free on the simulation tick thread). Synchronized against `Dispose()` so post-dispose `TryEnqueue` always returns `false`.
- **`ShardedWorkerDispatcher`:** Best for independent peers, rooms, lobbies, voice relays, and multi-core RPC. Keep `spinIterations = 0` on oversubscribed hosts; test `1024–4096` on dedicated bare-metal LAN servers.

### 6. Transport-Level Tuning
For raw UDP socket options (`MaxDatagramBytes`, `DontFragment`, `RequireHandshakeCookie`, `AllowAddressMigration`, `ReusePortSockets`, `net.core.rmem_max` / `wmem_max`, and `HeartbeatInterval`), see the standalone [`DuneNetworkingUDP` Tuning Guide](../../DuneNetworkingUDP/docs/TUNING-GUIDE.md).
