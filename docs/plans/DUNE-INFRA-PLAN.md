# `DuneNetworkingInfrastructure` — Modular Implementation & Verification Plan

**Document ID:** `DUNE-INFRA-PLAN`  
**Version:** `1.0.0-udp`  
**Companion Spec:** [DUNE-INFRA-SPEC.md](../specs/DUNE-INFRA-SPEC.md)  
**Underlying Layer 1 Plan:** [DUNE-UDP-SPEC.md](../../../DuneNetworkingUDP/docs/specs/DUNE-UDP-SPEC.md)  
**Target Solution:** [DuneNetworkingApplicationInfrastructure.sln](../../DuneNetworkingApplicationInfrastructure.sln)  
**Prerequisite SDK:** `.NET 11` SDK (`net11.0`, C# 15) installed on build machine

> **Branch note:** This plan originally documented the TCP baseline (`DuneNetworking`, `AesGcmPacketCipher`). On the `DuneNetworkingInfrastructureUDP` branch, Layer 1 is `DuneNetworkingUDP` (`UdpNetworkHost`, `DatagramAesGcmPacketCipher` with per-`UdpDeliveryMode` lanes, pre-commit `TryAuthenticateFrame`, and `DisconnectOnDecryptFailed = false`). See [README.md](../../README.md) and [TUNING-GUIDE.md](../TUNING-GUIDE.md) for current UDP details.

---

## 1. Target Repository & Project Structure

```text
DuneNetworkingApplicationInfrastructure/
├── DuneNetworkingApplicationInfrastructure.sln
├── Directory.Build.props                # net11.0, Nullable, ImplicitUsings, TreatWarningsAsErrors, AllowUnsafeBlocks=false
├── docs/
│   ├── specs/
│   │   └── DUNE-INFRA-SPEC.md
│   └── plans/
│       └── DUNE-INFRA-PLAN.md
├── src/
│   └── DuneNetworkingInfrastructure/
│       ├── DuneNetworkingInfrastructure.csproj  # ProjectReference -> ../../../DuneNetworking/src/DuneNetworking/DuneNetworking.csproj, IsAotCompatible=true
│       ├── Diagnostics/
│       │   ├── PacketDirection.cs
│       │   ├── PacketDropReason.cs
│       │   ├── PacketDropInfo.cs
│       │   └── HandlerExceptionPolicy.cs
│       ├── Packets/
│       │   ├── PacketWriter.cs
│       │   ├── PacketReader.cs
│       │   ├── IPacketSerializable.cs
│       │   ├── IPacketData.cs
│       │   ├── IPacket.cs
│       │   ├── PacketFrameWriter.cs
│       │   ├── PacketBatchWriter.cs
│       │   └── PacketRegistry.cs
│       ├── Dispatch/
│       │   ├── NetworkWorkKind.cs
│       │   ├── NetworkWorkItem.cs
│       │   ├── IPacketDispatcher.cs
│       │   ├── ShardedWorkerDispatcher.cs
│       │   └── ManualPumpDispatcher.cs
│       ├── Security/
│       │   ├── CipherEndpointRole.cs
│       │   ├── IPacketCipher.cs
│       │   ├── AesGcmPacketCipher.cs
│       │   └── XorPacketCipher.cs
│       ├── Peers/
│       │   ├── DunePeer.cs
│       │   ├── PeerTable.cs
│       │   ├── PeerSession.cs
│       │   └── SessionManager.cs
│       ├── Correlation/
│       │   ├── ICorrelatedPacketData.cs
│       │   ├── ICorrelatedPacket.cs
│       │   ├── CorrelationFailure.cs
│       │   ├── CorrelationResult.cs
│       │   ├── CorrelatedFrameWriter.cs
│       │   ├── PendingRequestNode.cs
│       │   └── RequestCorrelator.cs
│       └── Runtime/
│           ├── EmptyApp.cs
│           ├── DuneServerOptions.cs
│           ├── DuneServer.cs
│           ├── ClientConnectionState.cs
│           ├── ReconnectPolicy.cs
│           ├── DuneClientOptions.cs
│           └── DuneClient.cs
├── tests/
│   └── DuneNetworkingInfrastructure.Tests/
│       ├── DuneNetworkingInfrastructure.Tests.csproj
│       ├── Packets/
│       │   ├── PacketBatchTests.cs
│       │   ├── PacketReaderWriterTests.cs
│       │   └── PacketRegistryTests.cs
│       ├── Dispatch/
│       │   └── PacketDispatcherTests.cs
│       ├── Security/
│       │   ├── AesGcmPacketCipherTests.cs
│       │   └── EncryptionUpgradeTests.cs
│       ├── Peers/
│       │   └── SessionManagerTests.cs
│       ├── Correlation/
│       │   └── RequestCorrelatorTests.cs
│       ├── Runtime/
│       │   ├── DuneServerClientIntegrationTests.cs
│       │   ├── ReconnectPolicyTests.cs
│       │   └── DropAndBackpressureTests.cs
│       └── Performance/
│           └── EndToEndZeroAllocationTests.cs
└── benchmarks/
    └── DuneNetworkingInfrastructure.Benchmarks/
        ├── DuneNetworkingInfrastructure.Benchmarks.csproj
        └── PacketRoundTripBenchmarks.cs
```

---

## 2. Execution Dependency & Phased Plan

**Prerequisite:** `DuneNetworking` (Layer 1, Phases 0–5 in [DUNE-NET-PLAN.md](../../../DuneNetworking/docs/plans/DUNE-NET-PLAN.md)) is implemented and passing its test & zero-allocation gates first.

```mermaid
flowchart LR
    L1["DuneNetworking\n(Layer 1 Complete)"] --> P0["Phase 0\nSkeleton & Diagnostics"]
    P0 --> P1["Phase 1\nPackets, Registry & Dispatch"]
    P1 --> P2["Phase 2\nSecurity & Upgrade"]
    P2 --> P3["Phase 3\nPeers, Sessions & Correlation"]
    P3 --> P4["Phase 4\nDuneServer & DuneClient"]
    P4 --> P5["Phase 5\nE2E 0-Alloc, Stress & AOT"]
```

---

### Phase 0 — Solution Skeleton & Cross-Repo Wiring

**Goal:** Initialize `Directory.Build.props`, create projects in `DuneNetworkingApplicationInfrastructure.sln` referencing `DuneNetworking`, and implement core diagnostics/options enums.

1. **Create `Directory.Build.props`:**
   - `TargetFramework`: `net11.0`, `Nullable`: `enable`, `ImplicitUsings`: `enable`, `TreatWarningsAsErrors`: `true`, `AllowUnsafeBlocks`: `false`.
2. **Create Projects & Register in `DuneNetworkingApplicationInfrastructure.sln`:**
   - From repo root `.sln`, add `../DuneNetworking/src/DuneNetworking/DuneNetworking.csproj`, `src/DuneNetworkingInfrastructure/DuneNetworkingInfrastructure.csproj` (`<IsAotCompatible>true</IsAotCompatible>`, `<ProjectReference Include="../../../DuneNetworking/src/DuneNetworking/DuneNetworking.csproj" />`), `tests/DuneNetworkingInfrastructure.Tests`, and `benchmarks/DuneNetworkingInfrastructure.Benchmarks`.
3. **Implement `Diagnostics/` & `EmptyApp`:**
   - `PacketDirection`, `PacketDropReason`, `PacketDropInfo`, `HandlerExceptionPolicy`, and `EmptyApp`.
4. **Phase 0 Exit Gate:**
   - `dotnet build DuneNetworkingApplicationInfrastructure.sln -c Release` succeeds with 0 warnings.

---

### Phase 1 — `Packets` & `Dispatch` Modules

**Goal:** Deliver zero-allocation span serialization cursors, compile-time-separated packet interfaces, clamped `PacketFrameWriter`, O(1) `PacketRegistry<TApp>`, `NetworkWorkItem<TApp>`, and `IPacketDispatcher<TApp>` (+ built-in dispatchers).

1. **`PacketWriter` & `PacketReader` (`ref struct`):**
   - Little-endian primitives (`Byte`, `Bool`, `Int16`/`UInt16`, `Int32`/`UInt32`, `Int64`/`UInt64`, `Single`, `Double`, `Guid`), length-prefixed `Bytes` / `Utf8Span` (zero-alloc slice), length-prefixed UTF-8 `String` (`0xFFFF` null sentinel, direct `Encoding.UTF8.TryGetBytes`, rejects UTF-8 byte counts `>= 0xFFFF` cleanly), bounds-checked `bool` returns (`0` exceptions).
2. **`IPacketSerializable<TSelf>`, `IPacketData<TSelf>`, `IPacket<TSelf, TApp>` & `PacketFrameWriter<TPacket>`:**
   - `PacketFrameWriter<TPacket> : IFrameWriter` (`ref struct`) computing clamped `long` reservation (`min(2L + maxBytes + overhead, transportMaxPayloadLength)`), writing `[2B LE PacketId][Fields]`, and invoking optional `IPacketCipher.TryEncryptInPlace`.
3. **`PacketRegistry<TApp>`:**
   - `Register<TPacket>()`, `Register<TPacket>(PacketHandler<TPacket, TApp>)`, `RegisterCorrelated<TPacket>()`, `RegisterResponse<TPacket>()`.
   - `Freeze()` compiling compact `PacketDispatchEntry<TApp>[] _jumpTable` sized to `maxPacketId + 1`.
4. **`Dispatch/` (`NetworkWorkItem<TApp>`, `IPacketDispatcher<TApp>`, `ShardedWorkerDispatcher<TApp>`, `ManualPumpDispatcher<TApp>`):**
   - `NetworkWorkItem<TApp>` carrying `Kind`, `Peer`, `FrameLease`, pre-resolved `PacketTrampoline`, `PacketId`, `CorrelationId`, `Reason`; `Execute()` guarantees `FrameLease.Dispose()` via `finally`; `Discard()` releases `FrameLease` cleanly.
   - `ShardedWorkerDispatcher<TApp>` (sharded by `Peer.Handle.SlotIndex % workerCount`, zero-alloc per-shard circular queues + `AutoResetEvent`, optional `spinIterations` spin-then-park default `0`, single worker exception boundary) and `ManualPumpDispatcher<TApp>` (`Pump(int maxItems)`).
   - Opt-in `PacketBatchWriter` (`0xFFFF` reserved envelope, `SendBatch` on `DunePeer`/`DuneClient`, `NetworkWorkKind.PacketBatch`) packing multiple packets & correlated replies into one frame and one cipher call in strict FIFO order.
5. **Phase 1 Exit Gate (`PacketReaderWriterTests.cs`, `PacketRegistryTests.cs`, `PacketBatchTests.cs`, `PacketDispatcherTests.cs`):**
   - Round-trip every primitive, `Utf8Span`, `String` (null, empty, ASCII, multi-byte emoji, long ASCII string > `MaxPayloadLength / 3` proving clamped reservation succeeds, and `>= 0xFFFF` byte rejection).
   - Verify `struct` packet dispatch through `NetworkWorkItem.Execute()` allocates **`0` bytes** across 100,000 invocations and guarantees `FrameLease.Dispose()` even when a handler throws.
   - Verify `ShardedWorkerDispatcher` preserves strict per-peer `Connected → Packet* → Disconnected` ordering across 64 concurrent peers and never executes on the calling/I/O thread.

---

### Phase 2 — `Security` Module (`IPacketCipher`, `AesGcmPacketCipher`, `XorPacketCipher`)

**Goal:** Implement zero-copy in-place payload encryption/decryption with directional sequence nonces, AAD length/order authentication, and mid-connection encryption upgrade support.

1. **`IPacketCipher` & `XorPacketCipher`:**
   - `0`-overhead symmetric cipher for lightweight testing and baseline comparison (`0` `try/catch`).
2. **`AesGcmPacketCipher`:**
   - `new AesGcm(key, AesGcm.TagByteSizes.MaxSize)` (`OverheadBytes => 16`, `0` `SYSLIB0053` warnings).
   - `stackalloc byte[12]` directional nonce (`CipherEndpointRole` prefix XOR per-connection 12-byte salt + 64-bit counter) and `stackalloc byte[12]` AAD (`[4B LE PlaintextLength][8B LE Sequence]`).
   - Exact-offset in-place `Encrypt` and `Decrypt` (isolated `catch (CryptographicException)` boundary in `TryDecryptInPlace`, incrementing `_inboundSeq` only on success).
3. **Phase 2 Exit Gate (`AesGcmPacketCipherTests.cs`):**
   - **Cross-OS In-Place Aliasing Test:** Encrypt and decrypt sizes `2 B`, `15 B`, `16 B`, `64 B`, `1,024 B`, and `65,000 B` strictly in-place (`Client → Server` and `Server → Client`).
   - **Tamper & Replay Rejection Tests:** Flip 1 bit in ciphertext/tag, truncate 1 byte, or reorder two frames → `TryDecryptInPlace` returns `false`, `_inboundSeq` does not advance, `0` exceptions escape.
   - **Zero-Allocation Check:** 10,000 `AesGcmPacketCipher` encrypt + decrypt cycles allocate **`0` bytes**.

---

### Phase 3 — `Peers`, `Sessions` & `Correlation` Modules

**Goal:** Build O(1) peer management, slow-peer drop guard, mid-connection encryption upgrade, thread-safe rooms/broadcasting, and zero-boxing reply-bit bidirectional request/response correlation.

1. **`DunePeer<TApp>` & `PeerTable<TApp>`:**
   - Slot-indexed `DunePeer<TApp>?[MaxConnections]` + `ConnectionContext.Tag` direct binding.
   - `Send<TPacket>` (`IPacketData` only — compile-time separation from correlated packets!), `Reply<TReq, TResp>`, `Reply<TResp>(int correlationId, in TResp)`, `ReplyAndEnableEncryption`, `EnableEncryption`, `MaxConsecutiveSendDrops` tracking, `Disconnect`, `DisconnectAfterFlush`.
2. **`SessionManager<TApp>` & `PeerSession<TApp>`:**
   - `GetOrCreateSession`, `TryGetSession`, `JoinSession`, `LeaveSession`, `RemoveSession`, automatic disconnect cleanup, and lock-free snapshot `Broadcast<TPacket>`.
3. **`Correlation` (`ICorrelatedPacketData`, `ICorrelatedPacket`, `RequestCorrelator`):**
   - `CorrelatedFrameWriter<TPacket>` reserving `min(6L + maxBytes + overhead, transportMaxPayloadLength)` and writing `[2B PacketId][4B WireCorrelationId][Fields]` (setting Reply Bit `0x8000_0000` on replies).
   - Lazy per-peer `RequestCorrelator` with `MaxPendingRequestsPerPeer` (`QueueFull`), cancellation-safe pooled `PendingRequestNode<TResponse>` (returns to pool only when `!hasCt || _ctr.Unregister()`), single-winner atomic `_state` CAS across `{Response, SendFailed, TimedOut, ConnectionLost, Cancelled}`, and `SweepExpired(long nowTicks)`.
4. **Phase 3 Exit Gate (`SessionManagerTests.cs`, `RequestCorrelatorTests.cs`):**
   - Concurrent `Join` / `Leave` / `Broadcast` stress test across 16 threads (`0 B` steady-state broadcast allocations).
   - **Bidirectional Same-ID Collision Test:** Client and server simultaneously send correlated requests with identical sequence IDs (including same packet type on both sides) → verify Reply Bit routes 100% of requests and replies with zero `TypeMismatch` or false completions.
   - **Correlator & Cancellation Pool Race Test:** 50,000 concurrent races between response arrival, timeout sweep, `FailAll(ConnectionLost)`, and `CancellationToken.Cancel()` → assert every request settles **exactly once** and pooled nodes never cancel a reused request (`0 B` steady-state allocs without CT).

---

### Phase 4 — `Runtime` Module (`DuneServer<TApp>` & `DuneClient<TApp>`)

**Goal:** Wire Layer 1 `NetworkHost` callbacks into complete server and client runtimes backed by `IPacketDispatcher<TApp>`, with hardened auto-reconnect, mid-connection encryption upgrade, and drop reporting.

1. **`DuneServer<TApp>`:**
   - Internal `ITransportCallbacks` bridge executing **only** decrypt → envelope validation → `IPacketDispatcher.TryEnqueue(NetworkWorkItem)` on I/O threads (never running user callbacks or `TryRead` on I/O threads!).
   - `Start()`, `StopAsync()`, `DisposeAsync()`, `Broadcast<TPacket>`, `Peers`, `Sessions`, shared correlation sweep timer, `OnPacketDropped`.
2. **`DuneClient<TApp>` & Hardened `ReconnectPolicy`:**
   - `ConnectAsync(CancellationToken)`, `DisconnectAsync()`, `DisposeAsync()`, `ReconnectPolicy` with `Jitter`, `BackoffMultiplier >= 1.0`, `NaN`/`Infinity` normalization, and overflow-safe tick math.
   - Generation-isolated `DunePeer<TApp>` replacement and background exponential-backoff reconnect loop (`Connecting → Connected → Reconnecting → Connected / FailedRetriesExhausted`).
3. **Phase 4 Exit Gate (`DuneServerClientIntegrationTests.cs`, `EncryptionUpgradeTests.cs`, `ReconnectPolicyTests.cs`, `DropAndBackpressureTests.cs`):**
   - **Off-I/O-Thread Proof:** Assert inside `OnPeerConnected`, `IPacket.Execute`, and `OnPeerDisconnected` that `Environment.CurrentManagedThreadId` belongs exclusively to the configured `ShardedWorkerDispatcher` or `ManualPumpDispatcher` thread (never a transport I/O thread).
   - **Plaintext Handshake → AES-GCM Upgrade Test:** Client sends plaintext `HandshakeRequest` → server calls `peer.ReplyAndEnableEncryption` → client calls `peer.EnableEncryption` → subsequent encrypted `LoginRequest` + `PingPacket` + `DisconnectAfterFlush` succeed end-to-end, including disconnect-mid-handshake cleanup (`0` leaked `AesGcm` handles).
   - **Reconnect & Jitter Math Tests:** Drop server mid-flight → pending correlated requests fail with `ConnectionLost`, client transitions `Connected → Reconnecting → Connected`; verify jitter bounds, `BackoffMultiplier < 1.0`, `NaN`/`Infinity`, and extreme attempt overflow guards; verify deliberate `DisconnectAsync()` stays `Disconnected`.
   - **Drop & Slow-Peer Tests:** Unknown `PacketId`, corrupt ciphertext (always disconnects!), `DeserializeFailed`, `DispatcherRejected` (releases `FrameLease`!), and `MaxConsecutiveSendDrops` auto-disconnect (`DisconnectReason.SendBackpressure`).

---

### Phase 5 — End-to-End Zero-Allocation Gate, Multi-Core Stress & NativeAOT

**Goal:** Prove full-stack performance (`DuneNetworking + DuneNetworkingInfrastructure + Encryption + IPacketDispatcher + Correlation`).

1. **Full-Stack Zero-Allocation Gate (`EndToEndZeroAllocationTests.cs`):**
   - Run `DuneServer<TestApp>` + `DuneClient<TestApp>` with `AesGcmPacketCipher` and `ShardedWorkerDispatcher` enabled.
   - Warm up, then execute **50,000 fire-and-forget `struct` packet round-trips** AND **10,000 correlated `struct` `SendRequestAsync` round-trips**; assert steady-state heap allocations per packet equal **`0` bytes** and `PinnedSlabPool` free == allocated after teardown.
2. **High-Concurrency Multi-Client Stress Suite:**
   - 250 concurrent `DuneClient`s hammering `DuneServer` across multiple sessions with handshake encryption upgrades, room broadcasts, correlated requests, and random connect/reconnect churn; assert `0` deadlocks, `0` unobserved exceptions, and clean `0`-peer shutdown.
3. **NativeAOT Publish Smoke Gate & BenchmarkDotNet Suite (`PacketRoundTripBenchmarks.cs`):**
   - Verify `dotnet publish /p:PublishAot=true` compiles both `DuneNetworking` and `DuneNetworkingInfrastructure` with `0` AOT/trimming warnings.
   - Measure end-to-end single-peer round-trip latency and multi-peer packets/sec (plaintext vs `AesGcmPacketCipher`, `ShardedWorkerDispatcher` vs `ManualPumpDispatcher`).
