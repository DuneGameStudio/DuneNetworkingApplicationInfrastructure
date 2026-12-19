# DuneNetworkingApplicationInfrastructure

Application-layer building blocks for the DuneNetworking library.

Provides a server runtime (accept + pipeline + sessions), a client runtime (connection state +
reconnect + pipeline), a per-connection send engine, and packet-drop observability, along with
reference client and server implementations. Request/response correlation is a **deferred
add-on** — specified in [`docs/specs/Correlation/Correlation-Spec.md`](docs/specs/Correlation/Correlation-Spec.md),
not yet part of the runtime.

## Projects

| Project | Description | Target |
|---------|-------------|--------|
| DuneApplication | Shared abstractions — managed peer (per-connection send engine), session interfaces, drop types | netstandard2.1 |
| DuneClient | Client connection manager with automatic reconnect + per-generation receive pipeline | netstandard2.1 |
| DuneServer | Server facade with peer and session management + four-loop pipeline (accept, setup, inbound/processing/outbound) | netstandard2.1 |

## Dependencies

All projects reference `DunePresentation` (and through it `DuneSession` / `DuneTransport`) from
the sibling [DuneNetworking](../DuneNetworking) repository.

## Building

```bash
dotnet build DuneNetworkingApplicationInfrastructure.sln
```

## Measuring it

`bench/DuneScaleBench` is the scale harness — the same client and server classes an application uses,
ramped to connection counts while an outside driver samples `/proc`. It is in the solution so it
cannot quietly stop compiling.

```bash
dotnet build bench/DuneScaleBench/DuneScaleBench.csproj
python3 bench/run_scale.py --connections 20000 --servers 4 --client-procs 2 --teardown
```

Every run leaves its raw records under `bench/out/`. The measured results, the method and the limits
of the machine it was measured on are in
[`docs/reports/Scale-Measurement.md`](docs/reports/Scale-Measurement.md).

## Architecture

```
DunePresentation (library)
├── IPeer, PeerClient, PeerServer, PacketRegistry
├── Packet / Serialization primitives

DuneApplication (abstractions + per-connection engine)
├── Peer layer
│   ├── IManagedPeer — peer identity over IPeer + send/receive engine contract
│   ├── DuneManagedPeer — bounded 64-slot send queue, CAS send state machine,
│   │                     transient retries with backoff
│   ├── IConnectionManager — client-side connect/reconnect facade
│   └── IPeerManager — server-side peer collection
└── Session layer
    ├── ISession — groups peers, lifecycle
    └── ISessionManager — create/destroy sessions, assign peers

DuneClient (client implementation)
├── Implements IConnectionManager via PeerClient
├── Lock-guarded connection state machine; announce-after-settle event ordering
├── Automatic reconnect with exponential backoff + optional jitter (policy-driven)
└── DuneClientPipeline — per-generation receive engine on an immutable
    generation snapshot (no mutable-field reads on the receive path)

DuneServer (server implementation)
├── DuneServer — facade (PeerServer + PeerManager + SessionManager + Pipeline)
├── DuneServerPipeline — accept pump (single-token protocol), setup channel
│   (drains on shutdown), inbound → processing → outbound stages
├── DunePeerManager — peer lifecycle management
├── DuneSessionManager — session CRUD, peer-to-session mapping
└── DuneSession — groups peers, tracks state
```

## Observability

Each pipeline has exactly two reporting surfaces, and both belong to the pipeline rather than to any
one connection:

- `ErrorSink` — an `Action<string, Guid, Exception>?` property (stage, peer, error) on
  `DuneServerPipeline` and `DuneClientPipeline`.
- `PacketDropped` — an `event Action<PacketDropInfo>?` on the same two types.

There is deliberately no per-connection or per-stage subscription. At the scale this library is built
for, a thousand handlers is a thousand places a subscriber can throw from inside a loop that is not
theirs, so the pipeline takes one of each and a subscriber that cares about one peer filters on the
`peerId` it is handed.

The rule that follows from it, and that the code is written to:

- **A decline fires no event.** Anything the caller could learn in its own frame comes back from the
  call; the sinks carry only what could not be known there.
- **A loop that ends badly reports once and ends completed**, never faulted — an unobserved task
  exception would reach the host process from a finalizer, where no handler of the application's can
  catch it (spec invariant 11).
- **A handler that throws is swallowed rather than rethrown** (`PipelineReports.Raise` /
  `PipelineReports.Log`): a subscriber that faults must not become the outage it was told about, and
  it must not end the loop that was reporting to it. The cost of that containment is that a broken
  handler fails silently, so the sinks are wired and asserted in the tests before anything else is.

Assign them before starting anything: what happened before you did is not queued somewhere, because
there is nothing to queue it in.

## Documentation

- [`docs/specs/Project-Spec.md`](docs/specs/Project-Spec.md) — the functional contract.
- [`docs/Roadmap.md`](docs/Roadmap.md) — the phase plan toward the ECS backend.
- [`docs/reports/Cleanup-Plan.md`](docs/reports/Cleanup-Plan.md) — the file-by-file cleanup pass:
  every item, what it fixed, the test that pins it, and the decisions left to the owner.
- [`docs/reports/Review-Guide.md`](docs/reports/Review-Guide.md) — how to re-verify a staged set.
- [`docs/reports/Scale-Measurement.md`](docs/reports/Scale-Measurement.md) — measured behaviour at
  connection counts, and what the defaults cost per connection.
