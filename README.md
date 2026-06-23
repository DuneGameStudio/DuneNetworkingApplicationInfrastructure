# DuneNetworkingApplicationInfrastructure

Application-layer building blocks for the DuneNetworking library.

Provides abstractions for managing peers, sessions, and request/response correlations, along with reference client and server implementations.

## Projects

| Project | Description | Target |
|---------|-------------|--------|
| DuneApplication | Shared abstractions — peer management, sessions, request/response | netstandard2.1 |
| DuneClient | Client connection manager with automatic reconnect | netstandard2.1 |
| DuneServer | Server facade with peer and session management | netstandard2.1 |

## Dependencies

All projects reference `DunePresentation` from the sibling [DuneNetworking](../DuneNetworking) repository.

## Building

```bash
dotnet build DuneNetworkingApplicationInfrastructure.sln
```

## Architecture

```
DunePresentation (library)
├── IPeer, PacketRegistry
├── Packet / Serialization primitives

DuneApplication (abstractions)
├── Peer layer
│   ├── IManagedPeer — thin wrapper over IPeer with id, metadata, events
│   ├── IConnectionManager — client-side connect/reconnect
│   └── IPeerManager — server-side peer collection
├── Session layer
│   ├── ISession — groups peers, lifecycle
│   └── ISessionManager — create/destroy sessions, assign peers
└── Request/Response layer
    ├── IRequestCorrelator — pair requests with responses
    ├── ICorrelatedPacket — packet with correlation id
    └── ICorrelationStrategy — match requests to responses

DuneClient (client implementation)
├── Implements IConnectionManager via PeerClient
├── Automatic reconnect with exponential backoff
└── Wraps each connection as DuneManagedPeer

DuneServer (server implementation)
├── DuneServer — facade (PeerServer + PeerManager + SessionManager)
├── DunePeerManager — peer lifecycle management
├── DuneSessionManager — session CRUD, peer-to-session mapping
└── DuneSession — groups peers, tracks state
```