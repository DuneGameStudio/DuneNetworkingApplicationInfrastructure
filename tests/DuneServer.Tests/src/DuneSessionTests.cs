using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using DuneApplication.Peer.Interfaces;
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
            var session = new DuneSession("test-session");

            Assert.Equal("test-session", session.Name);
            Assert.Empty(session.Peers);
            Assert.NotEqual(Guid.Empty, session.SessionId);
        }

        [Fact]
        public void Destroy_FiresSessionDestroyedOnce_AndClearsPeers()
        {
            var session = new DuneSession("test");
            var peer = TestFactory.CreateMockManagedPeer();
            session.AddPeer(peer.Object);
            int fireCount = 0;
            ISession? destroyed = null;
            session.SessionDestroyed += s => { fireCount++; destroyed = s; };

            session.Destroy();

            Assert.Equal(1, fireCount);
            Assert.Equal(session, destroyed);
            Assert.Empty(session.Peers);
        }

        [Fact]
        public void Destroy_IsIdempotent_FiresOnce()
        {
            var session = new DuneSession("test");
            int fireCount = 0;
            session.SessionDestroyed += _ => fireCount++;

            session.Destroy();
            session.Destroy();

            Assert.Equal(1, fireCount);
        }

        [Fact]
        public void Dispose_CallsDestroy_FiresSessionDestroyed()
        {
            var session = new DuneSession("test");
            int fireCount = 0;
            session.SessionDestroyed += _ => fireCount++;

            session.Dispose();

            Assert.Equal(1, fireCount);
        }

        [Fact]
        public void AddPeer_FiresPeerJoined()
        {
            var session = new DuneSession("test");
            var peer = TestFactory.CreateMockManagedPeer();
            IManagedPeer? joinedPeer = null;
            session.PeerJoined += p => joinedPeer = p;

            session.AddPeer(peer.Object);

            Assert.Contains(session.Peers, p => p.PeerId == peer.Object.PeerId);
            Assert.Equal(peer.Object, joinedPeer);
        }

        [Fact]
        public void AddPeer_Duplicate_NoSecondFire()
        {
            var session = new DuneSession("test");
            var peer = TestFactory.CreateMockManagedPeer();
            int joinCount = 0;
            session.PeerJoined += _ => joinCount++;

            session.AddPeer(peer.Object);
            session.AddPeer(peer.Object);

            Assert.Equal(1, joinCount);
            Assert.Equal(1, session.PeerCount);
        }

        [Fact]
        public void RemovePeer_Success_FiresPeerLeft()
        {
            var session = new DuneSession("test");
            var peer = TestFactory.CreateMockManagedPeer();
            session.AddPeer(peer.Object);
            IManagedPeer? leftPeer = null;
            session.PeerLeft += p => leftPeer = p;

            var result = session.RemovePeer(peer.Object);

            Assert.True(result);
            Assert.Equal(peer.Object, leftPeer);
            Assert.Equal(0, session.PeerCount);
        }

        [Fact]
        public void RemovePeer_NotMember_NoFire()
        {
            var session = new DuneSession("test");
            var peer = TestFactory.CreateMockManagedPeer();
            bool leftFired = false;
            session.PeerLeft += _ => leftFired = true;

            var result = session.RemovePeer(peer.Object);

            Assert.False(result);
            Assert.False(leftFired);
        }

        [Fact]
        public void ContainsPeer_ReturnsTrueForMember()
        {
            var session = new DuneSession("test");
            var peer = TestFactory.CreateMockManagedPeer();
            session.AddPeer(peer.Object);

            Assert.True(session.ContainsPeer(peer.Object.PeerId));
        }

        [Fact]
        public void ContainsPeer_ReturnsFalseForNonMember()
        {
            var session = new DuneSession("test");

            Assert.False(session.ContainsPeer(Guid.NewGuid()));
        }

        [Fact]
        public void PeerCount_ReflectsActualCount()
        {
            var session = new DuneSession("test");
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
        public void Peers_IterationSafeUnderConcurrentMutation()
        {
            var session = new DuneSession("test");
            var exceptions = new List<Exception>();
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

            try
            {
                foreach (var peer in session.Peers)
                {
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

            Assert.Empty(exceptions);
        }

        [Fact]
        public void R8_SessionDestroyedReentersManager_DoesNotDeadlock()
        {
                var manager = new DuneSessionManager(new DunePeerManager());
                var session = manager.Create("reenter");
                var other = manager.Create("other");

                session.SessionDestroyed += _ => manager.Destroy(other.SessionId);

                var t1 = Task.Run(() => manager.Destroy(session.SessionId));
                var t2 = Task.Run(() => manager.Destroy(other.SessionId));
                var finished = Task.WaitAll(new Task[] { t1, t2 }, TimeSpan.FromSeconds(10));
                Assert.True(finished, "Re-entering the manager from a session event deadlocked (R-8)");
                manager.Dispose();
            }
    }
}
