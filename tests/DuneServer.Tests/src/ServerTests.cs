using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneApplication.Session;
using DuneApplication.Session.Interfaces;
using DunePresentation.Encryption.Interface;
using DunePresentation.Packet;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer;
using DunePresentation.Peer.Interfaces;
using DuneSession.SocketConnectors.Interface;
using DuneTransport.BufferManager;
using DuneTransport.Transport.Interface;
using DuneServer;
using Xunit;

namespace DuneServer.Tests
{
    public class ServerTests
    {
        // --- Stub Implementations ---
        private class StubManagedPeer : IManagedPeer
        {
            public Guid PeerId { get; }
            public IPeer Peer { get; }
            public bool IsConnected { get; set; } = true;
            public DateTime ConnectedAt { get; }
            public TimeSpan Uptime => IsConnected ? DateTime.UtcNow - ConnectedAt : TimeSpan.Zero;
            public IDictionary<string, object?> Metadata { get; } = new Dictionary<string, object?>();
            public bool DisconnectCalled;
            public void DisconnectAsync(DisconnectReason reason) { DisconnectCalled = true; IsConnected = false; }
            public bool Disposed;
            public void Dispose() { Disposed = true; Peer.Dispose(); }

            public StubManagedPeer()
            {
                PeerId = Guid.NewGuid();
                ConnectedAt = DateTime.UtcNow;
                Peer = new StubPeer();
            }
        }

        private class StubPeer : IPeer
        {
            public IConnection Connection => throw new NotImplementedException();
            public bool IsConnected => true;
            public event Action<PacketError>? OnSerializeFailed;
            public event Action<PacketError>? OnDeserializeFailed;
#pragma warning disable CS0067
            public Segment SerializeAndEncrypt<T>(T packet) where T : IPacket => default;
            public (IPacket Packet, Action<IPacket> Handler)? DecryptAndDeserialize(Segment segment) => null;
            public void Send(Segment segment, int packetSize) { }
            public void DisconnectAsync() { }
            public void Dispose() { }
#pragma warning restore CS0067
        }

        // --- DuneSession Tests ---
        [Fact]
        public void DuneSession_Construction_Defaults()
        {
            var session = new global::DuneServer.DuneSession("test");
            Assert.Equal("test", session.Name);
            Assert.Equal(SessionState.Created, session.State);
            Assert.Empty(session.Peers);
            Assert.NotNull(session.Metadata);
            Assert.NotEqual(Guid.Empty, session.SessionId);
        }

        [Fact]
        public void DuneSession_Activate()
        {
            var session = new global::DuneServer.DuneSession("test");
            session.Activate();
            Assert.Equal(SessionState.Active, session.State);
        }

        [Fact]
        public void DuneSession_End()
        {
            var session = new global::DuneServer.DuneSession("test");
            session.End();
            Assert.Equal(SessionState.Ending, session.State);
        }

        [Fact]
        public void DuneSession_Destroy()
        {
            var session = new global::DuneServer.DuneSession("test");
            bool destroyed = false;
            session.SessionDestroyed += s => destroyed = true;
            session.Destroy();
            Assert.Equal(SessionState.Destroyed, session.State);
            Assert.True(destroyed);
        }

        [Fact]
        public void DuneSession_StateChanged_OnlyOnValueChange()
        {
            var session = new global::DuneServer.DuneSession("test");
            int fireCount = 0;
            session.StateChanged += _ => fireCount++;
            session.Activate();
            Assert.Equal(1, fireCount);

            // Setting to same value should not fire
            session.Activate();
            Assert.Equal(1, fireCount);
        }

        [Fact]
        public void DuneSession_AddPeer_FiresJoined()
        {
            var session = new global::DuneServer.DuneSession("test");
            var peer = new StubManagedPeer();
            bool joined = false;
            session.PeerJoined += p => { joined = true; Assert.Same(peer, p); };
            session.AddPeer(peer);
            Assert.True(joined);
            Assert.Single(session.Peers);
        }

        [Fact]
        public void DuneSession_AddPeer_Duplicate_NoSecondFire()
        {
            var session = new global::DuneServer.DuneSession("test");
            var peer = new StubManagedPeer();
            int fireCount = 0;
            session.PeerJoined += _ => fireCount++;
            session.AddPeer(peer);
            session.AddPeer(peer);
            Assert.Equal(1, fireCount);
            Assert.Single(session.Peers);
        }

        [Fact]
        public void DuneSession_RemovePeer_Success()
        {
            var session = new global::DuneServer.DuneSession("test");
            var peer = new StubManagedPeer();
            session.AddPeer(peer);
            bool left = false;
            session.PeerLeft += p => { left = true; Assert.Same(peer, p); };
            bool result = session.RemovePeer(peer);
            Assert.True(result);
            Assert.True(left);
            Assert.Empty(session.Peers);
        }

        [Fact]
        public void DuneSession_RemovePeer_NotMember()
        {
            var session = new global::DuneServer.DuneSession("test");
            var peer = new StubManagedPeer();
            bool left = false;
            session.PeerLeft += _ => left = true;
            bool result = session.RemovePeer(peer);
            Assert.False(result);
            Assert.False(left);
        }

        [Fact]
        public void DuneSession_Peers_NoDefensiveCopyNeeded()
        {
            var session = new global::DuneServer.DuneSession("test");
            var peer = new StubManagedPeer();
            session.AddPeer(peer);

            // ConcurrentDictionary.Values is thread-safe for iteration - no defensive copy needed
            var peers = session.Peers;
            Assert.Single(peers);

            // The internal collection is protected by ConcurrentDictionary
            Assert.Single(session.Peers);
        }

        [Fact]
        public void DuneSession_Dispose_CallsDestroy()
        {
            var session = new global::DuneServer.DuneSession("test");
            session.Dispose();
            Assert.Equal(SessionState.Destroyed, session.State);
        }

        // --- DunePeerManager Tests ---
        [Fact]
        public void DunePeerManager_AddPeer_FiresConnected()
        {
            var manager = new DunePeerManager();
            var peer = new StubManagedPeer();
            bool connected = false;
            manager.PeerConnected += p => { connected = true; Assert.Same(peer, p); };
            manager.AddPeer(peer);
            Assert.True(connected);
            Assert.Equal(1, manager.PeerCount);
        }

        [Fact]
        public void DunePeerManager_RemovePeer_FiresDisconnected()
        {
            var manager = new DunePeerManager();
            var peer = new StubManagedPeer();
            manager.AddPeer(peer);
            bool disconnected = false;
            manager.PeerDisconnected += (p, r) => { disconnected = true; Assert.Same(peer, p); Assert.Equal(DisconnectReason.None, r); };
            manager.RemovePeer(peer);
            Assert.True(disconnected);
            Assert.Equal(0, manager.PeerCount);
        }

        [Fact]
        public void DunePeerManager_RemovePeer_NotMember()
        {
            var manager = new DunePeerManager();
            var peer = new StubManagedPeer();
            bool disconnected = false;
            manager.PeerDisconnected += (_, __) => disconnected = true;
            manager.RemovePeer(peer);
            Assert.False(disconnected);
            Assert.Equal(0, manager.PeerCount);
        }

        [Fact]
        public void DunePeerManager_Peers_NoDefensiveCopyNeeded()
        {
            var manager = new DunePeerManager();
            var peer = new StubManagedPeer();
            manager.AddPeer(peer);

            // ConcurrentDictionary.Values is thread-safe for iteration - no defensive copy needed
            var peers = manager.Peers;
            Assert.Single(peers);

            // Adding to the returned collection is not possible (not a List)
            // But the internal collection is protected by ConcurrentDictionary
            Assert.Single(manager.Peers);
        }

        [Fact]
        public void DunePeerManager_DisconnectPeer_ByGuid()
        {
            var manager = new DunePeerManager();
            var peer = new StubManagedPeer();
            manager.AddPeer(peer);
            var id = peer.PeerId;

            manager.DisconnectPeer(id, DisconnectReason.Kick);
            Assert.True(peer.DisconnectCalled);
            Assert.True(peer.Disposed);
            Assert.Equal(0, manager.PeerCount);
        }

        [Fact]
        public void DunePeerManager_DisconnectPeer_NotFound_NoOp()
        {
            var manager = new DunePeerManager();
            // Should not throw
            manager.DisconnectPeer(Guid.NewGuid(), DisconnectReason.None);
            Assert.Equal(0, manager.PeerCount);
        }

        [Fact]
        public void DunePeerManager_FindByPredicate_Match()
        {
            var manager = new DunePeerManager();
            var peer = new StubManagedPeer();
            manager.AddPeer(peer);

            var found = manager.FindByPredicate(p => p.PeerId == peer.PeerId);
            Assert.Same(peer, found);
        }

        [Fact]
        public void DunePeerManager_FindByPredicate_NoMatch()
        {
            var manager = new DunePeerManager();
            var peer = new StubManagedPeer();
            manager.AddPeer(peer);

            var found = manager.FindByPredicate(p => p.PeerId != peer.PeerId);
            Assert.Null(found);
        }

        [Fact]
        public void DunePeerManager_FindByPredicateAll()
        {
            var manager = new DunePeerManager();
            var peer1 = new StubManagedPeer();
            var peer2 = new StubManagedPeer();
            manager.AddPeer(peer1);
            manager.AddPeer(peer2);

            var all = manager.FindByPredicateAll(p => p.IsConnected);
            Assert.Equal(2, all.Count);
        }

        [Fact]
        public void DunePeerManager_Dispose_DisposesAll()
        {
            var manager = new DunePeerManager();
            var peer = new StubManagedPeer();
            manager.AddPeer(peer);
            manager.Dispose();
            Assert.True(peer.Disposed);
        }

        // --- DuneSessionManager Tests ---
        [Fact]
        public void DuneSessionManager_Create_FiresEvent()
        {
            var pm = new DunePeerManager();
            var manager = new DuneSessionManager(pm);
            bool created = false;
            manager.SessionCreated += s => created = true;
            var session = manager.Create("test");
            Assert.True(created);
            Assert.Equal("test", session.Name);
        }

        [Fact]
        public void DuneSessionManager_Destroy()
        {
            var pm = new DunePeerManager();
            var manager = new DuneSessionManager(pm);
            var session = manager.Create("test");
            manager.Destroy(session.SessionId);
            Assert.Null(manager.GetSession(session.SessionId));
        }

        [Fact]
        public void DuneSessionManager_AddPeerToSession()
        {
            var pm = new DunePeerManager();
            var manager = new DuneSessionManager(pm);
            var session = manager.Create("test");
            var peer = new StubManagedPeer();
            pm.AddPeer(peer);

            manager.AddPeerToSession(peer.PeerId, session.SessionId);

            Assert.Contains(peer, session.Peers);
            Assert.Same(session, manager.GetSessionForPeer(peer.PeerId));
        }

        [Fact]
        public void DuneSessionManager_AddPeerToSession_MoveFromOther()
        {
            var pm = new DunePeerManager();
            var manager = new DuneSessionManager(pm);
            var sessionA = manager.Create("A");
            var sessionB = manager.Create("B");
            var peer = new StubManagedPeer();
            pm.AddPeer(peer);

            manager.AddPeerToSession(peer.PeerId, sessionA.SessionId);
            Assert.Single(sessionA.Peers);

            bool moved = false;
            manager.PeerMoved += (p, old, @new) => { moved = true; Assert.Same(sessionA, old); Assert.Same(sessionB, @new); };
            manager.AddPeerToSession(peer.PeerId, sessionB.SessionId);

            Assert.True(moved);
            Assert.Empty(sessionA.Peers);
            Assert.Single(sessionB.Peers);
        }

        [Fact]
        public void DuneSessionManager_AddPeerToSession_PeerNotFound_NoOp()
        {
            var pm = new DunePeerManager();
            var manager = new DuneSessionManager(pm);
            var session = manager.Create("test");
            // Should not throw
            manager.AddPeerToSession(Guid.NewGuid(), session.SessionId);
        }

        [Fact]
        public void DuneSessionManager_RemovePeerFromSession()
        {
            var pm = new DunePeerManager();
            var manager = new DuneSessionManager(pm);
            var session = manager.Create("test");
            var peer = new StubManagedPeer();
            pm.AddPeer(peer);
            manager.AddPeerToSession(peer.PeerId, session.SessionId);

            manager.RemovePeerFromSession(peer.PeerId);

            Assert.Empty(session.Peers);
            Assert.Null(manager.GetSessionForPeer(peer.PeerId));
        }

        [Fact]
        public void DuneSessionManager_MovePeer()
        {
            var pm = new DunePeerManager();
            var manager = new DuneSessionManager(pm);
            var sessionA = manager.Create("A");
            var sessionB = manager.Create("B");
            var peer = new StubManagedPeer();
            pm.AddPeer(peer);
            manager.AddPeerToSession(peer.PeerId, sessionA.SessionId);

            bool moved = false;
            manager.PeerMoved += (p, old, @new) => { moved = true; Assert.Same(sessionA, old); Assert.Same(sessionB, @new); };
            manager.MovePeer(peer.PeerId, sessionB.SessionId);

            Assert.True(moved);
            Assert.Empty(sessionA.Peers);
            Assert.Single(sessionB.Peers);
        }

        [Fact]
        public void DuneSessionManager_GetSessionForPeer_Unmapped()
        {
            var pm = new DunePeerManager();
            var manager = new DuneSessionManager(pm);
            Assert.Null(manager.GetSessionForPeer(Guid.NewGuid()));
        }

        [Fact]
        public void DuneSessionManager_GetSession()
        {
            var pm = new DunePeerManager();
            var manager = new DuneSessionManager(pm);
            var session = manager.Create("test");
            var found = manager.GetSession(session.SessionId);
            Assert.Same(session, found);
            Assert.Null(manager.GetSession(Guid.NewGuid()));
        }

        [Fact]
        public void DuneSessionManager_Sessions_NoDefensiveCopyNeeded()
        {
            var pm = new DunePeerManager();
            var manager = new DuneSessionManager(pm);
            manager.Create("test");

            // ConcurrentDictionary.Values is thread-safe for iteration - no defensive copy needed
            var sessions = manager.Sessions;
            Assert.Single(sessions);

            // The internal collection is protected by ConcurrentDictionary
            Assert.Single(manager.Sessions);
        }

        [Fact]
        public void DuneSessionManager_SessionCount()
        {
            var pm = new DunePeerManager();
            var manager = new DuneSessionManager(pm);
            Assert.Equal(0, manager.SessionCount);
            manager.Create("A");
            Assert.Equal(1, manager.SessionCount);
            manager.Create("B");
            Assert.Equal(2, manager.SessionCount);
        }

        [Fact]
        public void DuneSessionManager_Dispose()
        {
            var pm = new DunePeerManager();
            var manager = new DuneSessionManager(pm);
            manager.Create("test");
            manager.Dispose();
            Assert.Empty(manager.Sessions);
        }

        // --- DuneServer Tests ---
        [Fact]
        public void DuneServer_Construction_DefaultSessionCreated()
        {
            var server = new global::DuneServer.DuneServer();
            Assert.Equal(1, server.SessionManager.SessionCount);
            var sessions = server.SessionManager.Sessions;
            Assert.Single(sessions);
            Assert.Equal("default", sessions.First().Name);
            server.Dispose();
        }

        [Fact]
        public void DuneServer_Dispose_Idempotent()
        {
            var server = new global::DuneServer.DuneServer();
            server.Dispose();
            server.Dispose();
        }

        [Fact]
        public void DuneServer_CreateSession()
        {
            var server = new global::DuneServer.DuneServer();
            var session = server.Create("custom");
            Assert.Equal(2, server.SessionManager.SessionCount);
            Assert.Equal("custom", session.Name);
            server.Dispose();
        }

        [Fact]
        public void DuneServer_DestroySession()
        {
            var server = new global::DuneServer.DuneServer();
            var session = server.Create("custom");
            server.Destroy(session.SessionId);
            Assert.Equal(1, server.SessionManager.SessionCount);
            server.Dispose();
        }

        [Fact]
        public void DuneServer_PeerEvents_Wired()
        {
            var server = new global::DuneServer.DuneServer();
            // Just verify we can subscribe without error
            server.PeerManager.PeerConnected += p => { };
            server.PeerManager.PeerDisconnected += (p, r) => { };
            server.Dispose();
        }

        [Fact]
        public void DuneServer_SessionEvents_Wired()
        {
            var server = new global::DuneServer.DuneServer();
            server.SessionManager.SessionCreated += s => { };
            server.SessionManager.SessionDestroyed += s => { };
            server.SessionManager.PeerMoved += (p, old, @new) => { };
            server.Dispose();
        }

        [Fact]
        public void DuneServer_StartListening_AndStopListening()
        {
            var server = new global::DuneServer.DuneServer();
            server.StartListening("127.0.0.1", 0);
            Assert.True(server.PeerServer.IsListening);
            server.StopListening();
            Assert.False(server.PeerServer.IsListening);
            server.Dispose();
        }

        [Fact]
        public void DuneServer_ExposesManagersDirectly()
        {
            var server = new global::DuneServer.DuneServer();

            // New API - direct manager access
            Assert.NotNull(server.PeerServer);
            Assert.NotNull(server.PeerManager);
            Assert.NotNull(server.SessionManager);

            // Functionality works through managers
            server.PeerManager.PeerConnected += p => { };
            server.SessionManager.SessionCreated += s => { };
            server.PeerServer.StartListening("127.0.0.1", 0);
            Assert.True(server.PeerServer.IsListening);
            server.PeerServer.StopListening();

            server.Dispose();
        }

        // --- Additional DuneSessionManager Tests ---

        [Fact]
        public void DuneSessionManager_Create_WithMetadata()
        {
            var pm = new DunePeerManager();
            var manager = new DuneSessionManager(pm);
            var metadata = new Dictionary<string, object?> { ["key"] = "value", ["count"] = 42 };
            var session = manager.Create("test", metadata);

            Assert.Equal("value", session.Metadata["key"]);
            Assert.Equal(42, session.Metadata["count"]);
            manager.Dispose();
        }

        [Fact]
        public void DuneSessionManager_Destroy_NonExistent_NoOp()
        {
            var pm = new DunePeerManager();
            var manager = new DuneSessionManager(pm);
            manager.Destroy(Guid.NewGuid()); // should not throw
            manager.Dispose();
        }

        // --- Additional DuneSession Tests ---

        [Fact]
        public void DuneSession_StateTransition_CreatedToDestroyed_Directly()
        {
            var session = new global::DuneServer.DuneSession("test");
            session.Destroy();
            Assert.Equal(SessionState.Destroyed, session.State);
        }

        // --- Additional DunePeerManager Tests ---

        [Fact]
        public void DunePeerManager_AddPeer_DuplicateBehavior()
        {
            var manager = new DunePeerManager();
            var peer = new StubManagedPeer();
            int connectedCount = 0;
            manager.PeerConnected += _ => connectedCount++;
            manager.AddPeer(peer);
            manager.AddPeer(peer); // duplicate - should be ignored

            Assert.Equal(1, manager.PeerCount); // deduplicated
            Assert.Equal(1, connectedCount);    // PeerConnected fires only once
            manager.Dispose();
        }

        [Fact]
        public void DunePeerManager_ConcurrentAddRemoveFind_NoExceptions()
        {
            var manager = new DunePeerManager();
            var errors = new System.Collections.Concurrent.ConcurrentQueue<Exception>();
            var completed = new CountdownEvent(3);

            // Thread 1: Add peers continuously
            Task.Run(() =>
            {
                try
                {
                    for (int i = 0; i < 1000; i++)
                    {
                        var peer = new StubManagedPeer();
                        manager.AddPeer(peer);
                        Thread.Sleep(1);
                    }
                }
                catch (Exception ex) { errors.Enqueue(ex); }
                finally { completed.Signal(); }
            });

            // Thread 2: Remove peers continuously
            Task.Run(() =>
            {
                try
                {
                    for (int i = 0; i < 500; i++)
                    {
                        var peers = manager.Peers;
                        var peer = peers.FirstOrDefault();
                        if (peer != null) manager.RemovePeer(peer);
                        Thread.Sleep(2);
                    }
                }
                catch (Exception ex) { errors.Enqueue(ex); }
                finally { completed.Signal(); }
            });

            // Thread 3: Find peers continuously (simulates pipeline threads)
            Task.Run(() =>
            {
                try
                {
                    for (int i = 0; i < 2000; i++)
                    {
                        var found = manager.FindByPredicate(p => p.IsConnected);
                        var all = manager.FindByPredicateAll(p => p.IsConnected);
                        var count = manager.PeerCount;
                        Thread.Sleep(1);
                    }
                }
                catch (Exception ex) { errors.Enqueue(ex); }
                finally { completed.Signal(); }
            });

            Assert.True(completed.Wait(TimeSpan.FromSeconds(30)));
            Assert.Empty(errors);
            manager.Dispose();
        }
    }
}