using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneApplication.Session;
using DuneApplication.Session.Interfaces;
using DuneServer;
using DuneTestingHelpers;
using Moq;
using Xunit;

namespace DuneServer.Tests
{
    public class DuneSessionManagerTests
    {
        [Fact]
        public void Constructor_NullPeerManager_ThrowsArgumentNullException()
        {
            Assert.Throws<ArgumentNullException>(() => new DuneSessionManager(null!));
        }

        [Fact]
        public void Create_FiresSessionCreated()
        {
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);
            ISession? createdSession = null;
            manager.SessionCreated += s => createdSession = s;

            var session = manager.Create("test-session");

            Assert.Equal(session, createdSession);
            Assert.Single(manager.Sessions);
        }

        [Fact]
        public void Destroy_RemovesSession()
        {
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);
            var session = manager.Create("test");

            manager.Destroy(session.SessionId);

            Assert.Equal(0, manager.SessionCount);
            Assert.Null(manager.GetSession(session.SessionId));
        }

        [Fact]
        public void Destroy_NonExistent_NoOp()
        {
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);
            bool destroyedFired = false;
            manager.SessionDestroyed += _ => destroyedFired = true;

            manager.Destroy(Guid.NewGuid());

            Assert.Equal(0, manager.SessionCount);
            Assert.False(destroyedFired);
        }

        [Fact]
        public void Destroy_FiresSessionDestroyed()
        {
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);
            var session = manager.Create("test");
            ISession? destroyedSession = null;
            manager.SessionDestroyed += s => destroyedSession = s;

            manager.Destroy(session.SessionId);

            Assert.Equal(session, destroyedSession);
        }

        [Fact]
        public void AddPeerToSession_AddsPeer()
        {
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);
            var session = manager.Create("test");
            var peer = TestFactory.CreateMockManagedPeer();
            peerManager.AddPeer(peer.Object);

            manager.AddPeerToSession(peer.Object.PeerId, session.SessionId);

            Assert.True(session.ContainsPeer(peer.Object.PeerId));
            Assert.Equal(session, manager.GetSessionForPeer(peer.Object.PeerId));
        }

        [Fact]
        public void AddPeerToSession_MoveFromOtherSession()
        {
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);
            var session1 = manager.Create("session1");
            var session2 = manager.Create("session2");
            var peer = TestFactory.CreateMockManagedPeer();
            peerManager.AddPeer(peer.Object);

            manager.AddPeerToSession(peer.Object.PeerId, session1.SessionId);
            Assert.True(session1.ContainsPeer(peer.Object.PeerId));

            manager.AddPeerToSession(peer.Object.PeerId, session2.SessionId);

            Assert.False(session1.ContainsPeer(peer.Object.PeerId));
            Assert.True(session2.ContainsPeer(peer.Object.PeerId));
        }

        [Fact]
        public void AddPeerToSession_PeerNotFound_NoOp()
        {
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);
            var session = manager.Create("test");

            manager.AddPeerToSession(Guid.NewGuid(), session.SessionId);
            Assert.Empty(session.Peers);
        }

        [Fact]
        public void RemovePeerFromSession_RemovesPeer()
        {
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);
            var session = manager.Create("test");
            var peer = TestFactory.CreateMockManagedPeer();
            peerManager.AddPeer(peer.Object);

            manager.AddPeerToSession(peer.Object.PeerId, session.SessionId);
            Assert.True(session.ContainsPeer(peer.Object.PeerId));

            manager.RemovePeerFromSession(peer.Object.PeerId);

            Assert.False(session.ContainsPeer(peer.Object.PeerId));
        }

        [Fact]
        public void MovePeer_MovesPeer()
        {
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);
            var session1 = manager.Create("session1");
            var session2 = manager.Create("session2");
            var peer = TestFactory.CreateMockManagedPeer();
            peerManager.AddPeer(peer.Object);

            manager.AddPeerToSession(peer.Object.PeerId, session1.SessionId);

            manager.MovePeer(peer.Object.PeerId, session2.SessionId);

            Assert.False(session1.ContainsPeer(peer.Object.PeerId));
            Assert.True(session2.ContainsPeer(peer.Object.PeerId));
        }

        [Fact]
        public void GetSessionForPeer_Unmapped()
        {
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);

            Assert.Null(manager.GetSessionForPeer(Guid.NewGuid()));
        }

        [Fact]
        public void GetSession_ReturnsSessionById()
        {
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);
            var session = manager.Create("test");

            Assert.Equal(session, manager.GetSession(session.SessionId));
        }

        [Fact]
        public void GetSessionByName_ReturnsCorrectSession()
        {
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);
            var session = manager.Create("unique-name");

            Assert.Equal(session, manager.GetSessionByName("unique-name"));
        }

        [Fact]
        public void GetSessionByName_ReturnsNullForUnknown()
        {
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);

            Assert.Null(manager.GetSessionByName("nonexistent"));
        }

        [Fact]
        public async Task Sessions_IterationDuringMutationIsSafe()
        {
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);
            var exceptions = new List<Exception>();

            var cts = new CancellationTokenSource();
            var mutator = Task.Run(() =>
            {
                while (!cts.Token.IsCancellationRequested)
                {
                    var session = manager.Create("temp-" + Guid.NewGuid());
                    manager.Destroy(session.SessionId);
                }
            }, cts.Token);

            try
            {
                for (int i = 0; i < 50; i++)
                {
                    foreach (var session in manager.Sessions)
                        _ = session.SessionId;
                    Thread.Sleep(1);
                }
            }
            catch (Exception ex)
            {
                exceptions.Add(ex);
            }

            cts.Cancel();
            // Awaited, bounded, and a timeout counted as a fault: the loop's only way out is the
            // token that was just cancelled, so a mutator still running means it is stuck inside
            // the manager — and `try { mutator.Wait(…) } catch { }` passed that silently.
            await ChurnSettle.WithFaultsCollected(mutator, exceptions, exceptions, seconds: 5);

            Assert.Empty(exceptions);
        }

        [Fact]
        public void SessionCount_ReflectsActualCount()
        {
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);

            Assert.Equal(0, manager.SessionCount);

            var session1 = manager.Create("s1");
            Assert.Equal(1, manager.SessionCount);

            var session2 = manager.Create("s2");
            Assert.Equal(2, manager.SessionCount);

            manager.Destroy(session1.SessionId);
            Assert.Equal(1, manager.SessionCount);
        }

        [Fact]
        public void PeerMovedEvent_FiredOnMove()
        {
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);
            var session1 = manager.Create("s1");
            var session2 = manager.Create("s2");
            var peer = TestFactory.CreateMockManagedPeer();
            peerManager.AddPeer(peer.Object);

            manager.AddPeerToSession(peer.Object.PeerId, session1.SessionId);

            IManagedPeer? movedPeer = null;
            ISession? oldSession = null, newSession = null;
            manager.PeerMoved += (p, o, n) => { movedPeer = p; oldSession = o; newSession = n; };

            manager.MovePeer(peer.Object.PeerId, session2.SessionId);

            Assert.Equal(peer.Object, movedPeer);
            Assert.Equal(session1, oldSession);
            Assert.Equal(session2, newSession);
        }

        [Fact]
        public void SessionCreatedEvent_FiredOnCreate()
        {
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);
            bool fired = false;
            manager.SessionCreated += _ => fired = true;

            manager.Create("test");

            Assert.True(fired);
        }

        [Fact]
        public void SessionDestroyedEvent_FiredOnDestroy()
        {
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);
            var session = manager.Create("test");
            bool fired = false;
            manager.SessionDestroyed += _ => fired = true;

            manager.Destroy(session.SessionId);

            Assert.True(fired);
        }

        [Fact]
        public void Dispose_ClearsAllSessions()
        {
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);
            var session1 = manager.Create("s1");
            var session2 = manager.Create("s2");

            manager.Dispose();

            Assert.Equal(0, manager.SessionCount);
        }

        [Fact]
        public async Task ConcurrentSessionOperations_NoExceptions()
        {
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);
            var exceptions = new List<Exception>();
            // The window is the test, so it is waited for rather than timed by the token: a token
            // that cancels itself after five seconds can also cancel before either loop has been
            // scheduled, leaving a run where nothing happened and no exception was thrown.
            var cts = new CancellationTokenSource();
            const int churnSeconds = 5;
            int creates = 0;
            var lockObj = new object();

            var creator = Task.Run(() =>
            {
                try
                {
                    while (!cts.Token.IsCancellationRequested)
                    {
                        var name = Guid.NewGuid().ToString();
                        manager.Create(name);
                        Interlocked.Increment(ref creates);
                        Thread.Sleep(1);
                    }
                }
                catch (Exception ex) { lock (lockObj) exceptions.Add(ex); }
            }, cts.Token);

            var destroyer = Task.Run(() =>
            {
                try
                {
                    while (!cts.Token.IsCancellationRequested)
                    {
                        if (manager.SessionCount > 0)
                        {
                            var session = manager.Sessions.FirstOrDefault();
                            if (session != null)
                                manager.Destroy(session.SessionId);
                        }
                        Thread.Sleep(1);
                    }
                }
                catch (Exception ex) { lock (lockObj) exceptions.Add(ex); }
            }, cts.Token);

            await Task.Delay(TimeSpan.FromSeconds(churnSeconds));
            cts.Cancel();
            // Bounded waits, so a manager that deadlocks fails this test by name instead of
            // hanging the run; faults still collected from both loops, all of them named.
            await ChurnSettle.WithFaultsCollected(creator, exceptions, lockObj);
            await ChurnSettle.WithFaultsCollected(destroyer, exceptions, lockObj);

            // Proof the two sides actually ran together — without it, a run in which the creator
            // never got scheduled passes for the same reason an empty one does.
            await ChurnSettle.WithFaultsCollected(creator, exceptions, lockObj);
            await ChurnSettle.WithFaultsCollected(destroyer, exceptions, lockObj);
            Assert.Empty(exceptions);
        }

        [Fact]
        public void Destroy_WithPeers_ClearsPeerMappings()
        {
            var peers = new DunePeerManager();
            var manager = new DuneSessionManager(peers);
            var session = manager.Create("temp");

            var peer = TestFactory.CreateMockManagedPeer().Object;
            peers.AddPeer(peer);
            manager.AddPeerToSession(peer.PeerId, session.SessionId);
            Assert.NotNull(manager.GetSessionForPeer(peer.PeerId));

            manager.Destroy(session.SessionId);

            // The mapping must not survive the session: a peer pointing at a
            // destroyed session is a ghost lookup waiting to happen.
            Assert.Null(manager.GetSessionForPeer(peer.PeerId));
            Assert.Equal(0, session.PeerCount);
        }



        [Fact]
        public void Destroy_DoesNotDisturb_MovedPeerMapping()
        {
            // A peer that moved out BEFORE the destroy must keep its new mapping:
            // clearing by membership alone is safe only because mapping and
            // membership stay in sync — pin the boundary explicitly.
            var peers = new DunePeerManager();
            var manager = new DuneSessionManager(peers);
            var home = manager.Create("home");
            var other = manager.Create("other");

            var peer = TestFactory.CreateMockManagedPeer().Object;
            peers.AddPeer(peer);
            manager.AddPeerToSession(peer.PeerId, home.SessionId);
            manager.MovePeer(peer.PeerId, other.SessionId);

            manager.Destroy(home.SessionId);

            Assert.Same(other, manager.GetSessionForPeer(peer.PeerId));
        }

        [Fact]
        public void DirectSessionDestroy_HealsManager_NoGhosts()
        {
            // ISession.Destroy is public: bypassing the manager must not leave a
            // ghost registry entry or stale peer mappings, and the manager still
            // announces the destroy.
            var peers = new DunePeerManager();
            var manager = new DuneSessionManager(peers);
            var session = manager.Create("temp");

            var peer = TestFactory.CreateMockManagedPeer().Object;
            peers.AddPeer(peer);
            manager.AddPeerToSession(peer.PeerId, session.SessionId);

            ISession? destroyed = null;
            manager.SessionDestroyed += s => destroyed = s;

            session.Destroy(); // DIRECT — no manager call

            Assert.Null(manager.GetSession(session.SessionId));
            Assert.Null(manager.GetSessionForPeer(peer.PeerId));
            Assert.Same(session, destroyed);
        }

        [Fact]
        public void DirectSessionRemovePeer_HealsMapping()
        {
            var peers = new DunePeerManager();
            var manager = new DuneSessionManager(peers);
            var session = manager.Create("temp");

            var peer = TestFactory.CreateMockManagedPeer().Object;
            peers.AddPeer(peer);
            manager.AddPeerToSession(peer.PeerId, session.SessionId);

            session.RemovePeer(peer); // DIRECT — no manager call

            Assert.Null(manager.GetSessionForPeer(peer.PeerId));
            Assert.Same(session, manager.GetSession(session.SessionId)); // session itself lives on
        }

    }
}
