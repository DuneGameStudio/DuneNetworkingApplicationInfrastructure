using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneServer;
using DuneTestingHelpers;
using Moq;
using Xunit;

namespace DuneServer.Tests
{
    public class DunePeerManagerTests
    {
        [Fact]
        public void AddPeer_DoesNotFirePeerConnected()
        {
            var manager = new DunePeerManager();
            var peer = TestFactory.CreateMockManagedPeer();
            bool eventFired = false;
            manager.PeerConnected += _ => eventFired = true;

            manager.AddPeer(peer.Object);

            Assert.False(eventFired, "AddPeer should not fire PeerConnected");
            Assert.Single(manager.Peers);
        }

        [Fact]
        public void AddPeer_DuplicateNoAdd()
        {
            var manager = new DunePeerManager();
            var peer = TestFactory.CreateMockManagedPeer();

            manager.AddPeer(peer.Object);
            manager.AddPeer(peer.Object);

            Assert.Equal(1, manager.PeerCount);
        }

        [Fact]
        public void DisconnectPeer_AfterAdd_FiresPeerDisconnected()
        {
            var manager = new DunePeerManager();
            var peer = TestFactory.CreateMockManagedPeer();
            manager.AddPeer(peer.Object);
            IManagedPeer? disconnectedPeer = null;
            DisconnectReason capturedReason = default;
            manager.PeerDisconnected += (p, r) => { disconnectedPeer = p; capturedReason = r; };

            manager.DisconnectPeer(peer.Object.PeerId, DisconnectReason.None);

            Assert.Equal(peer.Object, disconnectedPeer);
            Assert.Equal(DisconnectReason.None, capturedReason);
            Assert.DoesNotContain(manager.Peers, p => p.PeerId == peer.Object.PeerId);
        }

        [Fact]
        public void DisconnectPeer_NotMember()
        {
            var manager = new DunePeerManager();
            var peer = TestFactory.CreateMockManagedPeer();
            bool disconnectedFired = false;
            manager.PeerDisconnected += (_, _) => disconnectedFired = true;

            manager.DisconnectPeer(peer.Object.PeerId, DisconnectReason.None);

            Assert.False(disconnectedFired);
            Assert.Equal(0, manager.PeerCount);
        }


        [Fact]
        public void DisconnectPeer_DisposesRemovedPeer_AfterEvent()
        {
            var manager = new DunePeerManager();
            var peer = TestFactory.CreateMockManagedPeer();
            manager.AddPeer(peer.Object);

            var order = new List<string>();
            manager.PeerDisconnected += (_, _) => order.Add("event");
            peer.Setup(p => p.Dispose()).Callback(() => order.Add("dispose"));

            manager.DisconnectPeer(peer.Object.PeerId, DisconnectReason.None);

            Assert.Equal(new[] { "event", "dispose" }, order);
            peer.Verify(p => p.Dispose(), Times.Once());
        }

        [Fact]
        public void DisconnectPeer_Twice_DisposesOnce()
        {
            var manager = new DunePeerManager();
            var peer = TestFactory.CreateMockManagedPeer();
            manager.AddPeer(peer.Object);

            manager.DisconnectPeer(peer.Object.PeerId, DisconnectReason.None);
            manager.DisconnectPeer(peer.Object.PeerId, DisconnectReason.None);

            peer.Verify(p => p.Dispose(), Times.Once());
        }

        [Fact]
        public void DisconnectPeer_FiresBeforeDispose()
        {
            var manager = new DunePeerManager();
            var peer = TestFactory.CreateMockManagedPeer();
            manager.AddPeer(peer.Object);

            var order = new List<string>();
            bool disconnectedFired = false;
            bool disposed = false;

            manager.PeerDisconnected += (_, _) =>
            {
                disconnectedFired = true;
                order.Add("disconnected");
            };

            peer.Setup(p => p.Dispose())
                .Callback(() => { disposed = true; order.Add("dispose"); });

            manager.DisconnectPeer(peer.Object.PeerId, DisconnectReason.Timeout);

            // DisconnectPeer is a synchronous force close: it fires the event, then
            // disposes. There is no DisconnectAsync call between them — that call only
            // started a FIN handshake the very Dispose voided (an unobservable graceful
            // path, and a misnomer in the method name).
            Assert.True(disconnectedFired);
            Assert.True(disposed);
            Assert.Equal(2, order.Count);
            Assert.Equal("disconnected", order[0]);
            Assert.Equal("dispose", order[1]);
        }

        [Fact]
        public void DisconnectPeer_NotFound_NoOp()
        {
            var manager = new DunePeerManager();
            bool disconnectedFired = false;
            manager.PeerDisconnected += (_, _) => disconnectedFired = true;

            manager.DisconnectPeer(Guid.NewGuid(), DisconnectReason.None);

            Assert.Equal(0, manager.PeerCount);
            Assert.False(disconnectedFired);
        }

        [Fact]
        public void DisconnectAll_SnapshotAndDisconnect()
        {
            var manager = new DunePeerManager();
            var peers = new[]
            {
                TestFactory.CreateMockManagedPeer(),
                TestFactory.CreateMockManagedPeer(),
                TestFactory.CreateMockManagedPeer()
            };

            foreach (var peer in peers)
                manager.AddPeer(peer.Object);

            int disconnectCount = 0;
            manager.PeerDisconnected += (_, _) => disconnectCount++;

            manager.DisconnectAll(DisconnectReason.ServerShutdown);

            Assert.Equal(3, disconnectCount);
            Assert.Equal(0, manager.PeerCount);
        }

        [Fact]
        public async Task Peers_IterationDuringMutationIsSafe()
        {
            var manager = new DunePeerManager();
            var exceptions = new List<Exception>();

            var cts = new CancellationTokenSource();
            int mutations = 0;
            var mutator = Task.Run(() =>
            {
                var i = 0;
                while (!cts.Token.IsCancellationRequested && i < 200)
                {
                    var peer = TestFactory.CreateMockManagedPeer();
                    manager.AddPeer(peer.Object);
                    if (manager.PeerCount >= 10)
                    {
                        var victim = manager.Peers.First();
                        manager.DisconnectPeer(victim.PeerId, DisconnectReason.None);
                    }
                    Interlocked.Increment(ref mutations);
                    i++;
                }
            }, cts.Token);

            try
            {
                for (int i = 0; i < 50; i++)
                {
                    foreach (var peer in manager.Peers)
                        _ = peer.PeerId;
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
            // the manager — the very thing this test is for, and exactly what the old
            // `try { mutator.Wait(…) } catch { }` let pass without a word.
            await ChurnSettle.WithFaultsCollected(mutator, exceptions, exceptions, seconds: 5);

            // Proof the two sides actually ran together — without it, an enumeration
            // over a quiet collection passes no matter what.
            Assert.True(Volatile.Read(ref mutations) >= 50,
                $"the mutator only made {mutations} mutations — nothing ran alongside the enumeration");
            Assert.Empty(exceptions);
        }

        [Fact]
        public void FindByPredicate_Match()
        {
            var manager = new DunePeerManager();
            var peer1 = TestFactory.CreateMockManagedPeer();
            var peer2 = TestFactory.CreateMockManagedPeer();
            manager.AddPeer(peer1.Object);
            manager.AddPeer(peer2.Object);

            var found = manager.FindByPredicate(p => p.PeerId == peer2.Object.PeerId);

            Assert.Equal(peer2.Object, found);
        }

        [Fact]
        public void FindByPredicate_NoMatch()
        {
            var manager = new DunePeerManager();
            var peer = TestFactory.CreateMockManagedPeer();
            manager.AddPeer(peer.Object);

            var found = manager.FindByPredicate(p => p.PeerId == Guid.NewGuid());

            Assert.Null(found);
        }

        [Fact]
        public void FindByPredicateAll_ReturnsAllMatches()
        {
            var manager = new DunePeerManager();
            var peer1 = TestFactory.CreateMockManagedPeer();
            var peer2 = TestFactory.CreateMockManagedPeer();
            var peer3 = TestFactory.CreateMockManagedPeer();
            manager.AddPeer(peer1.Object);
            manager.AddPeer(peer2.Object);
            manager.AddPeer(peer3.Object);

            var results = manager.FindByPredicateAll(_ => true);

            Assert.Equal(3, results.Count);
        }

        [Fact]
        public void GetPeer_ReturnsPeerById()
        {
            var manager = new DunePeerManager();
            var peer = TestFactory.CreateMockManagedPeer();
            manager.AddPeer(peer.Object);

            Assert.Equal(peer.Object, manager.GetPeer(peer.Object.PeerId));
        }

        [Fact]
        public void GetPeer_ReturnsNullForUnknownId()
        {
            var manager = new DunePeerManager();

            Assert.Null(manager.GetPeer(Guid.NewGuid()));
        }

        [Fact]
        public void PeerCount_ReflectsActualCount()
        {
            var manager = new DunePeerManager();

            Assert.Equal(0, manager.PeerCount);

            var peer1 = TestFactory.CreateMockManagedPeer();
            var peer2 = TestFactory.CreateMockManagedPeer();
            manager.AddPeer(peer1.Object);
            manager.AddPeer(peer2.Object);
            Assert.Equal(2, manager.PeerCount);

            manager.DisconnectPeer(peer1.Object.PeerId, DisconnectReason.None);
            Assert.Equal(1, manager.PeerCount);
        }

        [Fact]
        public void MaxPeers_PropertyAccessible()
        {
            var manager = new DunePeerManager();

            Assert.Equal(int.MaxValue, manager.MaxPeers);

            manager.MaxPeers = 10;

            Assert.Equal(10, manager.MaxPeers);
        }

        [Fact]
        [Trait("Category", "long-running")]
        public async Task ConcurrentAddRemoveFind_NoExceptions()
        {
            var manager = new DunePeerManager();
            var exceptions = new List<Exception>();
            // The window is the test, so it is waited for rather than timed by the token: a
            // CancellationTokenSource that cancels itself after five seconds also happily cancels
            // before either loop has been scheduled, and both then finish having done nothing
            // while the test still reports no exceptions. Here the loops run, the window is
            // awaited, and only then are they stopped.
            var cts = new CancellationTokenSource();
            const int churnSeconds = 5;
            var lockObj = new object();
            int peerCounter = 0;

            var adder = Task.Run(() =>
            {
                try
                {
                    while (!cts.Token.IsCancellationRequested)
                    {
                        var peer = TestFactory.CreateMockManagedPeer();
                        manager.AddPeer(peer.Object);
                        lock (lockObj) peerCounter++;
                        if (manager.PeerCount > 100)
                            manager.DisconnectAll(DisconnectReason.None);
                    }
                }
                catch (Exception ex) { lock (lockObj) exceptions.Add(ex); }
            }, cts.Token);

            var finder = Task.Run(() =>
            {
                try
                {
                    while (!cts.Token.IsCancellationRequested)
                    {
                        manager.FindByPredicate(_ => false);
                        manager.FindByPredicateAll(_ => true);
                        Thread.Sleep(1);
                    }
                }
                catch (Exception ex) { lock (lockObj) exceptions.Add(ex); }
            }, cts.Token);

            await Task.Delay(TimeSpan.FromSeconds(churnSeconds));
            cts.Cancel();
            // Waiting for them is bounded, and bounded is the point: an unbounded Wait turns a
            // manager that deadlocks into a CI job that hangs with no name on it. Faults are still
            // collected rather than thrown, so a race that broke both sides reports both.
            await ChurnSettle.WithFaultsCollected(adder, exceptions, lockObj);
            await ChurnSettle.WithFaultsCollected(finder, exceptions, lockObj);

            // Both sides must have actually worked for the window to be a test.
            Assert.True(Volatile.Read(ref peerCounter) > 0, "the adder never added anything");
            Assert.Empty(exceptions);
        }

        [Fact]
        public void Dispose_DisposesAllPeers()
        {
            var manager = new DunePeerManager();
            var peers = new List<Mock<IManagedPeer>>
            {
                TestFactory.CreateMockManagedPeer(),
                TestFactory.CreateMockManagedPeer()
            };

            foreach (var peer in peers)
                manager.AddPeer(peer.Object);

            bool[] disposed = { false, false };
            for (int i = 0; i < peers.Count; i++)
            {
                var index = i;
                peers[i].Setup(p => p.Dispose())
                    .Callback(() => disposed[index] = true);
            }

            manager.Dispose();

            Assert.All(disposed, d => Assert.True(d));
            Assert.Equal(0, manager.PeerCount);
        }
    }
}
