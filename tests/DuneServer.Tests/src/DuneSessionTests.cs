using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuneApplication.Peer.Interfaces;
using DuneApplication.Session;
using DuneApplication.Session.Interfaces;
using DuneServer;
using DuneTestingHelpers;
using Moq;
using Xunit;

namespace DuneServer.Tests
{
    public class DuneSessionTests
    {
        [Fact]
        public void Constructor_Defaults()
        {
            // Act
            var session = new DuneSession("test-session");

            // Assert
            Assert.Equal("test-session", session.Name);
            Assert.Equal(SessionState.Created, session.State);
            Assert.Empty(session.Peers);
            Assert.NotEqual(Guid.Empty, session.SessionId);
        }

        [Fact]
        public void Activate_TransitionsToActive()
        {
            // Arrange
            var session = new DuneSession("test");
            bool stateChangedFired = false;
            session.StateChanged += s => stateChangedFired = true;

            // Act
            session.Activate();

            // Assert
            Assert.Equal(SessionState.Active, session.State);
            Assert.True(stateChangedFired);
        }

        [Fact]
        public void Activate_WhenNotCreated_NoOp()
        {
            // Arrange
            var session = new DuneSession("test");
            session.Activate(); // Move to Active first

            // Act
            session.Activate(); // Try again when already Active

            // Assert - should still be Active, not changed
            Assert.Equal(SessionState.Active, session.State);
        }

        [Fact]
        public void End_TransitionsToEnding()
        {
            // Arrange
            var session = new DuneSession("test");
            session.Activate();
            bool stateChangedFired = false;
            session.StateChanged += s => stateChangedFired = true;

            // Act
            session.End();

            // Assert
            Assert.Equal(SessionState.Ending, session.State);
            Assert.True(stateChangedFired);
        }

        [Fact]
        public void End_WhenNotActive_NoOp()
        {
            // Arrange
            var session = new DuneSession("test");
            // State is Created, not Active

            // Act
            session.End();

            // Assert - should still be Created
            Assert.Equal(SessionState.Created, session.State);
        }

        [Fact]
        public void Destroy_TransitionsToDestroyedAndFiresEvent()
        {
            // Arrange
            var session = new DuneSession("test");
            bool destroyedFired = false;
            ISession? destroyedSession = null;
            session.SessionDestroyed += s => { destroyedFired = true; destroyedSession = s; };

            // Act
            session.Destroy();

            // Assert
            Assert.Equal(SessionState.Destroyed, session.State);
            Assert.True(destroyedFired);
            Assert.Equal(session, destroyedSession);
        }

        [Fact]
        public void Destroy_Idempotent()
        {
            // Arrange
            var session = new DuneSession("test");
            int destroyCount = 0;
            session.StateChanged += _ => destroyCount++;

            // Act
            session.Destroy();
            session.Destroy();

            // Assert - StateChanged fires only once (first Destroy)
            Assert.Equal(SessionState.Destroyed, session.State);
            Assert.Equal(1, destroyCount);
        }

        [Fact]
        public void StateChanged_OnlyOnValueChange()
        {
            // Arrange
            var session = new DuneSession("test");
            var states = new List<SessionState>();
            session.StateChanged += states.Add;

            // Act - transition through valid states
            session.Activate();     // Created -> Active
            session.End();          // Active -> Ending
            session.Destroy();     // Ending -> Destroyed
            session.Destroy();     // Idempotent, no change

            // Assert
            Assert.Equal(new[] { SessionState.Active, SessionState.Ending, SessionState.Destroyed }, states);
        }

        [Fact]
        public void AddPeer_FiresPeerJoined()
        {
            // Arrange
            var session = new DuneSession("test");
            var peer = TestFactory.CreateMockManagedPeer();
            IManagedPeer? joinedPeer = null;
            session.PeerJoined += p => joinedPeer = p;

            // Act
            session.AddPeer(peer.Object);

            // Assert
            Assert.Contains(session.Peers, p => p.PeerId == peer.Object.PeerId);
            Assert.Equal(peer.Object, joinedPeer);
        }

        [Fact]
        public void AddPeer_Duplicate_NoSecondFire()
        {
            // Arrange
            var session = new DuneSession("test");
            var peer = TestFactory.CreateMockManagedPeer();
            int joinCount = 0;
            session.PeerJoined += _ => joinCount++;

            // Act
            session.AddPeer(peer.Object);
            session.AddPeer(peer.Object);

            // Assert
            Assert.Equal(1, joinCount);
            Assert.Equal(1, session.PeerCount);
        }

        [Fact]
        public void RemovePeer_Success()
        {
            // Arrange
            var session = new DuneSession("test");
            var peer = TestFactory.CreateMockManagedPeer();
            session.AddPeer(peer.Object);
            IManagedPeer? leftPeer = null;
            session.PeerLeft += p => leftPeer = p;

            // Act
            var result = session.RemovePeer(peer.Object);

            // Assert
            Assert.True(result);
            Assert.Equal(peer.Object, leftPeer);
            Assert.Equal(0, session.PeerCount);
        }

        [Fact]
        public void RemovePeer_NotMember()
        {
            // Arrange
            var session = new DuneSession("test");
            var peer = TestFactory.CreateMockManagedPeer();
            bool leftFired = false;
            session.PeerLeft += _ => leftFired = true;

            // Act
            var result = session.RemovePeer(peer.Object);

            // Assert
            Assert.False(result);
            Assert.False(leftFired);
        }

        [Fact]
        public void Peers_IterationDuringMutationIsSafe()
        {
            // Arrange
            var session = new DuneSession("test");
            var exceptions = new List<Exception>();

            // Start a thread that adds and removes peers concurrently
            var cts = new CancellationTokenSource();
            var mutator = Task.Run(() =>
            {
                while (!cts.Token.IsCancellationRequested)
                {
                    var peer = TestFactory.CreateMockManagedPeer();
                    session.AddPeer(peer.Object);
                    session.RemovePeer(peer.Object);
                }
            }, cts.Token);

            // Act - enumerate during mutation
            try
            {
                foreach (var peer in session.Peers)
                {
                    // Force GC to potentially collect removed items
                    _ = peer.PeerId;
                    Thread.Sleep(1);
                }
            }
            catch (Exception ex)
            {
                exceptions.Add(ex);
            }

            cts.Cancel();
            try { mutator.Wait(TimeSpan.FromSeconds(5)); } catch { }

            // Assert - ConcurrentDictionary.Values should not throw
            Assert.Empty(exceptions);
        }

        [Fact]
        public void ContainsPeer_ReturnsTrueForMember()
        {
            // Arrange
            var session = new DuneSession("test");
            var peer = TestFactory.CreateMockManagedPeer();
            session.AddPeer(peer.Object);

            // Act + Assert
            Assert.True(session.ContainsPeer(peer.Object.PeerId));
        }

        [Fact]
        public void ContainsPeer_ReturnsFalseForNonMember()
        {
            // Arrange
            var session = new DuneSession("test");

            // Act + Assert
            Assert.False(session.ContainsPeer(Guid.NewGuid()));
        }

        [Fact]
        public void PeerCount_ReflectsActualCount()
        {
            // Arrange
            var session = new DuneSession("test");

            // Act + Assert
            Assert.Equal(0, session.PeerCount);

            var peer1 = TestFactory.CreateMockManagedPeer();
            var peer2 = TestFactory.CreateMockManagedPeer();
            session.AddPeer(peer1.Object);
            session.AddPeer(peer2.Object);
            Assert.Equal(2, session.PeerCount);

            session.RemovePeer(peer1.Object);
            Assert.Equal(1, session.PeerCount);
        }

        [Fact]
        public void Dispose_CallsDestroy()
        {
            // Arrange
            var session = new DuneSession("test");

            // Act
            session.Dispose();

            // Assert
            Assert.Equal(SessionState.Destroyed, session.State);
        }

        [Fact]
        public void StateTransition_CreatedToDestroyed_Directly()
        {
            // Arrange
            var session = new DuneSession("test");
            bool destroyedFired = false;
            session.SessionDestroyed += _ => destroyedFired = true;

            // Act - go directly from Created to Destroyed (no Activate/End)
            session.Destroy();

            // Assert
            Assert.Equal(SessionState.Destroyed, session.State);
            Assert.True(destroyedFired);
        }
    }
}
