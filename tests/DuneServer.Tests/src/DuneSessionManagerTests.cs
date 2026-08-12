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
            // Act + Assert
            Assert.Throws<ArgumentNullException>(() => new DuneSessionManager(null!));
        }

        [Fact]
        public void Create_FiresSessionCreated()
        {
            // Arrange
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);
            ISession? createdSession = null;
            manager.SessionCreated += s => createdSession = s;

            // Act
            var session = manager.Create("test-session");

            // Assert
            Assert.Equal(session, createdSession);
            Assert.Single(manager.Sessions);
        }

        [Fact]
        public void Destroy_RemovesSession()
        {
            // Arrange
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);
            var session = manager.Create("test");

            // Act
            manager.Destroy(session.SessionId);

            // Assert
            Assert.Equal(0, manager.SessionCount);
            Assert.Null(manager.GetSession(session.SessionId));
        }

        [Fact]
        public void Destroy_NonExistent_NoOp()
        {
            // Arrange
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);
            bool destroyedFired = false;
            manager.SessionDestroyed += _ => destroyedFired = true;

            // Act
            manager.Destroy(Guid.NewGuid());

            // Assert — no mutation, no event
            Assert.Equal(0, manager.SessionCount);
            Assert.False(destroyedFired);
        }

        [Fact]
        public void Destroy_FiresSessionDestroyed()
        {
            // Arrange
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);
            var session = manager.Create("test");
            ISession? destroyedSession = null;
            manager.SessionDestroyed += s => destroyedSession = s;

            // Act
            manager.Destroy(session.SessionId);

            // Assert
            Assert.Equal(session, destroyedSession);
        }

        [Fact]
        public void AddPeerToSession_AddsPeer()
        {
            // Arrange
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);
            var session = manager.Create("test");
            var peer = TestFactory.CreateMockManagedPeer();
            peerManager.AddPeer(peer.Object);

            // Act
            manager.AddPeerToSession(peer.Object.PeerId, session.SessionId);

            // Assert
            Assert.True(session.ContainsPeer(peer.Object.PeerId));
            // Verify the reverse index (_peerToSession) is also set — finding 4.4
            Assert.Equal(session, manager.GetSessionForPeer(peer.Object.PeerId));
        }

        [Fact]
        public void AddPeerToSession_MoveFromOtherSession()
        {
            // Arrange
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);
            var session1 = manager.Create("session1");
            var session2 = manager.Create("session2");
            var peer = TestFactory.CreateMockManagedPeer();
            peerManager.AddPeer(peer.Object);

            manager.AddPeerToSession(peer.Object.PeerId, session1.SessionId);
            Assert.True(session1.ContainsPeer(peer.Object.PeerId));

            // Act
            manager.AddPeerToSession(peer.Object.PeerId, session2.SessionId);

            // Assert
            Assert.False(session1.ContainsPeer(peer.Object.PeerId));
            Assert.True(session2.ContainsPeer(peer.Object.PeerId));
        }

        [Fact]
        public void AddPeerToSession_PeerNotFound_NoOp()
        {
            // Arrange
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);
            var session = manager.Create("test");

            // Act + Assert - should not throw, no session change
            manager.AddPeerToSession(Guid.NewGuid(), session.SessionId);
            Assert.Empty(session.Peers);
        }

        [Fact]
        public void RemovePeerFromSession_RemovesPeer()
        {
            // Arrange
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);
            var session = manager.Create("test");
            var peer = TestFactory.CreateMockManagedPeer();
            peerManager.AddPeer(peer.Object);

            manager.AddPeerToSession(peer.Object.PeerId, session.SessionId);
            Assert.True(session.ContainsPeer(peer.Object.PeerId));

            // Act
            manager.RemovePeerFromSession(peer.Object.PeerId);

            // Assert
            Assert.False(session.ContainsPeer(peer.Object.PeerId));
        }

        [Fact]
        public void MovePeer_MovesPeer()
        {
            // Arrange
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);
            var session1 = manager.Create("session1");
            var session2 = manager.Create("session2");
            var peer = TestFactory.CreateMockManagedPeer();
            peerManager.AddPeer(peer.Object);

            manager.AddPeerToSession(peer.Object.PeerId, session1.SessionId);

            // Act
            manager.MovePeer(peer.Object.PeerId, session2.SessionId);

            // Assert
            Assert.False(session1.ContainsPeer(peer.Object.PeerId));
            Assert.True(session2.ContainsPeer(peer.Object.PeerId));
        }

        [Fact]
        public void GetSessionForPeer_Unmapped()
        {
            // Arrange
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);

            // Act + Assert
            Assert.Null(manager.GetSessionForPeer(Guid.NewGuid()));
        }

        [Fact]
        public void GetSession_ReturnsSessionById()
        {
            // Arrange
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);
            var session = manager.Create("test");

            // Act + Assert
            Assert.Equal(session, manager.GetSession(session.SessionId));
        }

        [Fact]
        public void GetSessionByName_ReturnsCorrectSession()
        {
            // Arrange
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);
            var session = manager.Create("unique-name");

            // Act + Assert
            Assert.Equal(session, manager.GetSessionByName("unique-name"));
        }

        [Fact]
        public void GetSessionByName_ReturnsNullForUnknown()
        {
            // Arrange
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);

            // Act + Assert
            Assert.Null(manager.GetSessionByName("nonexistent"));
        }

        [Fact]
        public void Sessions_IterationDuringMutationIsSafe()
        {
            // Arrange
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

            // Act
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
            try { mutator.Wait(TimeSpan.FromSeconds(5)); } catch { }

            // Assert
            Assert.Empty(exceptions);
        }

        [Fact]
        public void SessionCount_ReflectsActualCount()
        {
            // Arrange
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);

            // Act + Assert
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
            // Arrange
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

            // Act
            manager.MovePeer(peer.Object.PeerId, session2.SessionId);

            // Assert
            Assert.Equal(peer.Object, movedPeer);
            Assert.Equal(session1, oldSession);
            Assert.Equal(session2, newSession);
        }

        [Fact]
        public void SessionCreatedEvent_FiredOnCreate()
        {
            // Arrange
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);
            bool fired = false;
            manager.SessionCreated += _ => fired = true;

            // Act
            manager.Create("test");

            // Assert
            Assert.True(fired);
        }

        [Fact]
        public void SessionDestroyedEvent_FiredOnDestroy()
        {
            // Arrange
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);
            var session = manager.Create("test");
            bool fired = false;
            manager.SessionDestroyed += _ => fired = true;

            // Act
            manager.Destroy(session.SessionId);

            // Assert
            Assert.True(fired);
        }

        [Fact]
        public void Dispose_ClearsAllSessions()
        {
            // Arrange
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);
            var session1 = manager.Create("s1");
            var session2 = manager.Create("s2");

            // Act
            manager.Dispose();

            // Assert
            Assert.Equal(0, manager.SessionCount);
            Assert.Equal(SessionState.Destroyed, session1.State);
            Assert.Equal(SessionState.Destroyed, session2.State);
        }

        [Fact]
        public void ConcurrentSessionOperations_NoExceptions()
        {
            // Arrange
            var peerManager = new DunePeerManager();
            var manager = new DuneSessionManager(peerManager);
            var exceptions = new List<Exception>();
            var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            var lockObj = new object();

            var creator = Task.Run(() =>
            {
                try
                {
                    while (!cts.Token.IsCancellationRequested)
                    {
                        var name = Guid.NewGuid().ToString();
                        manager.Create(name);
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

            // Act
            cts.Token.WaitHandle.WaitOne();

            // Assert
            try { creator.Wait(); } catch (AggregateException ex) { if (ex.InnerException is not TaskCanceledException) lock (lockObj) exceptions.Add(ex.InnerException); }
            try { destroyer.Wait(); } catch (AggregateException ex) { if (ex.InnerException is not TaskCanceledException) lock (lockObj) exceptions.Add(ex.InnerException); }
            Assert.Empty(exceptions);
        }
    }
}
