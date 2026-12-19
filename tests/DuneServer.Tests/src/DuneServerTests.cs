using System;
using System.Threading;
using System.Threading.Tasks;
using System.Linq;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneApplication.Session;
using DuneApplication.Session.Interfaces;
using DunePresentation.Encryption.Interface;
using DunePresentation.Packet;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer;
using DunePresentation.Peer.Interfaces;
using DuneTestingHelpers;

using DuneTransport.Transport;
using DuneTransport.Transport.Interface;
using Moq;
using Xunit;

namespace DuneServer.Tests
{
    public class DuneServerTests
    {

        [Fact]
        public void Constructor_WiresAllComponents()
        {
            var server = new TestableDuneServer();

            Assert.NotNull(server.PeerServer);
            Assert.NotNull(server.PeerManager);
            Assert.NotNull(server.SessionManager);
            Assert.NotNull(server.DefaultSession);
            Assert.Equal(1, server.SessionManager.SessionCount);

            server.Dispose();
        }

        [Fact]
        public void Constructor_CreatesDefaultSession()
        {
            var server = new TestableDuneServer();

            Assert.NotNull(server.DefaultSession);
            Assert.Equal("default", server.DefaultSession.Name);
            Assert.NotNull(server.SessionManager.GetSession(server.DefaultSession.SessionId));

            server.Dispose();
        }

        /// <summary>
        /// <see cref="DuneServer.MaxPeers"/> must be the number the accept gate applies, not the
        /// number the constructor was handed. The peer manager owns the capacity and its own
        /// <c>MaxPeers</c> is publicly settable, so a copy stored on the server drifts the moment
        /// anyone sets it, and the server then reports a limit it is not enforcing.
        /// </summary>
        [Fact]
        public void MaxPeers_ReportsWhatTheGateIsApplying()
        {
            var server = new TestableDuneServer();
            try
            {
                Assert.Equal(int.MaxValue, server.MaxPeers);

                ((DunePeerManager)server.PeerManager).MaxPeers = 64;

                Assert.Equal(64, server.MaxPeers);
            }
            finally
            {
                server.Dispose();
            }
        }

        [Fact]
        public void Constructor_MaxPeersZero_Throws()
        {
            Assert.Throws<ArgumentOutOfRangeException>(() =>
                new TestableDuneServer(new PacketRegistry(), maxPeers: 0));
        }


        [Fact]
        public void OnServerPeerConnected_AddsPeerToManagerAndSession()
        {
            var server = new TestableDuneServer();
            var peer = TestFactory.CreateMockPeer(connected: true);

            server.RaisePeerConnected(peer.Object);

            Assert.Single(server.PeerManager.Peers);
            var managedPeer = server.PeerManager.Peers.FirstOrDefault();
            Assert.NotNull(managedPeer);
            Assert.True(server.DefaultSession.ContainsPeer(managedPeer.PeerId));
            Assert.Equal(server.DefaultSession, server.GetSessionForPeer(managedPeer.PeerId));

            server.Dispose();
        }

        [Fact]
        public void OnServerPeerConnected_RejectsWhenMaxPeersReached()
        {
            var server = new TestableDuneServer(new PacketRegistry(), maxPeers: 1);
            var peer1 = TestFactory.CreateMockPeer(connected: true);
            var peer2 = TestFactory.CreateMockPeer(connected: true);

            server.RaisePeerConnected(peer1.Object);
            Assert.Equal(1, server.PeerManager.PeerCount);

            server.RaisePeerConnected(peer2.Object);
            Assert.Equal(1, server.PeerManager.PeerCount);

            server.Dispose();
        }

        [Fact]
        public void OnServerPeerConnected_CreatesManagedPeer()
        {
            var server = new TestableDuneServer();
            var peer = TestFactory.CreateMockPeer(connected: true);

            server.RaisePeerConnected(peer.Object);

            Assert.Single(server.PeerManager.Peers);
            var managedPeer = server.PeerManager.Peers.FirstOrDefault();
            Assert.NotNull(managedPeer);
            Assert.Same(peer.Object, managedPeer.Peer);
            Assert.True(managedPeer.IsConnected);

            server.Dispose();
        }

        [Fact]
        public void OnServerPeerConnected_WiresPeerIntoPipeline()
        {
            var server = new TestableDuneServer();
            var peer = TestFactory.CreateMockPeer(connected: true);

            server.RaisePeerConnected(peer.Object);

            var managedPeer = server.PeerManager.Peers.FirstOrDefault();
            Assert.NotNull(managedPeer);
            Assert.Equal(server.DefaultSession, server.SessionManager.GetSessionForPeer(managedPeer.PeerId));

            server.Dispose();
        }


        [Fact]
        public void DisconnectPeer_RemovesFromSession()
        {
            var server = new TestableDuneServer();
            var peer = TestFactory.CreateMockPeer(connected: true);
            server.RaisePeerConnected(peer.Object);

            var managedPeer = server.PeerManager.Peers.FirstOrDefault();
            Assert.NotNull(managedPeer);

            server.PeerManager.DisconnectPeer(managedPeer.PeerId, DisconnectReason.None);

            Assert.Null(server.SessionManager.GetSessionForPeer(managedPeer.PeerId));

            server.Dispose();
        }


        [Fact]
        public void Dispose_CleansUpPeers()
        {
            var server = new TestableDuneServer();
            var peer = TestFactory.CreateMockPeer(connected: true);
            server.RaisePeerConnected(peer.Object);

            server.Dispose();

            Assert.Empty(server.PeerManager.Peers);
            Assert.Equal(0, server.PeerManager.PeerCount);
        }

        [Fact]
        public void Dispose_Idempotent()
        {
            var server = new TestableDuneServer();
            server.Dispose();
            server.Dispose(); 
        }


        [Fact]
        public void CreateSession_CreatesNewSession()
        {
            var server = new TestableDuneServer();
            var session = server.Create("custom");

            Assert.NotNull(session);
            Assert.Equal("custom", session.Name);
            Assert.Equal(2, server.SessionManager.SessionCount);

            server.Dispose();
        }

        [Fact]
        public void DestroySession_RemovesSession()
        {
            var server = new TestableDuneServer();
            var session = server.Create("custom");
            server.Destroy(session.SessionId);

            Assert.Null(server.SessionManager.GetSession(session.SessionId));
            Assert.Equal(1, server.SessionManager.SessionCount);

            server.Dispose();
        }

        [Fact]
        public void AddPeerToSession_RoutesToSessionManager()
        {
            var server = new TestableDuneServer();
            var session = server.Create("custom");
            var peer = TestFactory.CreateMockPeer(connected: true);
            server.RaisePeerConnected(peer.Object);

            var managedPeer = server.PeerManager.Peers.FirstOrDefault();
            Assert.NotNull(managedPeer);

            server.AddPeerToSession(managedPeer.PeerId, session.SessionId);

            Assert.True(session.ContainsPeer(managedPeer.PeerId));
            Assert.Equal(session, server.GetSessionForPeer(managedPeer.PeerId));

            server.Dispose();
        }

        [Fact]
        public void RemovePeerFromSession_RemovesPeer()
        {
            var server = new TestableDuneServer();
            var peer = TestFactory.CreateMockPeer(connected: true);
            server.RaisePeerConnected(peer.Object);

            var managedPeer = server.PeerManager.Peers.FirstOrDefault();
            Assert.NotNull(managedPeer);

            server.RemovePeerFromSession(managedPeer.PeerId);

            Assert.False(server.DefaultSession.ContainsPeer(managedPeer.PeerId));
            Assert.Null(server.GetSessionForPeer(managedPeer.PeerId));

            server.Dispose();
        }

        [Fact]
        public void MovePeer_RoutesToSessionManager()
        {
            var server = new TestableDuneServer();
            var session1 = server.Create("session1");
            var session2 = server.Create("session2");
            var peer = TestFactory.CreateMockPeer(connected: true);
            server.RaisePeerConnected(peer.Object);

            var managedPeer = server.PeerManager.Peers.FirstOrDefault();
            Assert.NotNull(managedPeer);

            server.AddPeerToSession(managedPeer.PeerId, session1.SessionId);
            server.MovePeer(managedPeer.PeerId, session2.SessionId);

            Assert.True(session2.ContainsPeer(managedPeer.PeerId));
            Assert.False(session1.ContainsPeer(managedPeer.PeerId));
            Assert.Equal(session2, server.GetSessionForPeer(managedPeer.PeerId));

            server.Dispose();
        }

        [Fact]
        public void GetSession_ReturnsSession()
        {
            var server = new TestableDuneServer();
            var session = server.GetSession(server.DefaultSession.SessionId);

            Assert.NotNull(session);
            Assert.Equal(server.DefaultSession, session);

            server.Dispose();
        }

        [Fact]
        public void GetSessionForPeer_ReturnsSession()
        {
            var server = new TestableDuneServer();
            var peer = TestFactory.CreateMockPeer(connected: true);
            server.RaisePeerConnected(peer.Object);

            var managedPeer = server.PeerManager.Peers.FirstOrDefault();
            Assert.NotNull(managedPeer);
            var session = server.GetSessionForPeer(managedPeer.PeerId);

            Assert.NotNull(session);
            Assert.Equal(server.DefaultSession, session);

            server.Dispose();
        }


        [Fact]
        public void HandlePacket_ReturnsFalseByDefault()
        {
            var server = new TestableDuneServer();
            var packet = TestFactory.CreateMockPacket();

            Assert.False(server.HandlePacketForTest(Guid.NewGuid(), packet.Object));

            server.Dispose();
        }


        [Fact]
        public void WirePeerCallbacks_WiresTransportEvents()
        {
            var server = new TestableDuneServer();
            var peer = TestFactory.CreateMockPeer(connected: true);

            server.RaisePeerConnected(peer.Object);

            Assert.Single(server.PeerManager.Peers);
            var managedPeer = server.PeerManager.Peers.FirstOrDefault();
            Assert.NotNull(managedPeer);
            Assert.True(server.DefaultSession.ContainsPeer(managedPeer.PeerId));

            server.Dispose();
        }


        [Fact]
        public void SetupPeer_VirtualDispatch_AllowsOverride()
        {
            var server = new TestableDuneServer();
            var peer = TestFactory.CreateMockPeer(connected: true);

            server.RaisePeerConnected(peer.Object);

            var managedPeer = server.PeerManager.Peers.FirstOrDefault();
            Assert.NotNull(managedPeer);
            Assert.True(server.DefaultSession.ContainsPeer(managedPeer.PeerId));

            server.Dispose();
        }

        [Fact]
        public void SetupPeer_WithStartPipeline_UsesChannel()
        {
            var server = new TestableDuneServer();
            server.StartPipeline();

            var peer = TestFactory.CreateMockPeer(connected: true);
            server.RaisePeerConnected(peer.Object);

            System.Threading.Thread.Sleep(100);

            var managedPeer = server.PeerManager.Peers.FirstOrDefault();
            Assert.NotNull(managedPeer);
            Assert.True(server.DefaultSession.ContainsPeer(managedPeer.PeerId));

            server.Dispose();
        }

        [Fact]
        public void SetupThread_Dispose_WaitsForCompletion()
        {
            // "Waits for completion" needs the loop to exist and the wait to be
            // observed: Dispose on a never-started server has nothing to prove.
            var server = new TestableDuneServer();
            server.StartPipeline();

            server.Dispose();

            var setupTask = (Task?)typeof(DuneServer)
                .GetField("_setupTask", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!
                .GetValue(server);
            Assert.NotNull(setupTask);
            Assert.True(setupTask!.IsCompleted, "Dispose returned while the setup loop was still running");
            Assert.False(setupTask.IsFaulted,
                $"the setup loop ended by throwing: {setupTask.Exception?.GetBaseException().Message}");

            server.Dispose(); // still idempotent afterwards
        }

        [Fact]
        public async Task SetupThread_DisposeAfterStartPipeline_WaitsForSetupThread()
        {
            var server = new TestableDuneServer();
            server.StartPipeline();

            // Race Dispose against the loop's startup: whichever order they land in,
            // Dispose must return only once there is no loop left running.
            var dispose = Task.Run(() => server.Dispose());

            // The deadline is kept, and losing the race against it is what fails the test. The
            // point of the shape is that the deadline cannot be dropped by accident: a bare Wait
            // whose answer nobody looked at lets a server that never finished tearing down pass.
            await Task.WhenAny(dispose, Task.Delay(TimeSpan.FromSeconds(10)));
            Assert.True(dispose.IsCompleted, "Dispose did not return within 10 s");
            Assert.False(dispose.IsFaulted, $"Dispose threw: {dispose.Exception?.GetBaseException().Message}");

            var setupTask = (Task?)typeof(DuneServer)
                .GetField("_setupTask", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!
                .GetValue(server);
            Assert.True(setupTask is null || setupTask.IsCompleted,
                "a loop was still running when Dispose returned");
        }


        private class TestableDuneServer : DuneServer
        {
            protected override void SetupPeer(IManagedPeer managedPeer)
            {
                base.SetupPeer(managedPeer);
            }

            public TestableDuneServer(PacketRegistry? registry = null, Func<IPacketEncryptor>? encryptorFactory = null,
                int maxPeers = int.MaxValue)
                : base(registry ?? new PacketRegistry(), encryptorFactory, maxPeers)
            {
            }

            public void RaisePeerConnected(IPeer peer)
            {
                // Since B1, inbound connections are routed through the setup channel only
                // (the synchronous pre-pipeline fallback is gone): start the pipeline so
                // the setup loop can process the peer, then wait for it to settle.
                StartPipeline();
                OnServerPeerConnected(peer);
                WaitUntilPeerSettled(peer);
            }

            private void WaitUntilPeerSettled(IPeer peer)
            {
                var sw = System.Diagnostics.Stopwatch.StartNew();
                while (sw.Elapsed < TimeSpan.FromSeconds(5))
                {
                    if (PeerManager.FindByPredicate(p => p.Peer == peer) != null)
                        return;
                    System.Threading.Thread.Sleep(5);
                }
            }

            public bool HandlePacketForTest(Guid peerId, IPacket packet)
            {
                return HandlePacket(peerId, packet);
            }
        }

        [Fact]
        public void MaxPeers_ExposesConstructorValue()
        {
            var server = new TestableDuneServer(maxPeers: 42);
            Assert.Equal(42, server.MaxPeers);
            server.Dispose();
        }

        [Fact]
        public void TryStartListening_WithoutPipeline_RefusesSilently()
        {
            var server = new TestableDuneServer();
            // No StartPipeline: nobody would read the setup channel, so listening
            // must refuse with the connector's own catch-all state-rejection code.
            Assert.False(server.TryStartListening("127.0.0.1", 0, out var error));
            Assert.Equal(System.Net.Sockets.SocketError.SocketError, error);
            server.Dispose();
        }

        [Fact]
        public void StopListening_BeforeAnyListen_IsNoOp_AndListeningStillWorksAfter()
        {
            var server = new TestableDuneServer();
            var probe = new System.Net.Sockets.TcpListener(System.Net.IPAddress.Loopback, 0);
            probe.Start();
            var port = ((System.Net.IPEndPoint)probe.LocalEndpoint).Port;
            probe.Stop(); // release the port so the server can bind it
            try
            {
                server.StartPipeline();
                server.StopListening(); // never listening: safe no-op, connector not killed
                Assert.True(server.TryStartListening("127.0.0.1", port, out var error), $"listen failed: {error}");
            }
            finally
            {
                server.Stop();
                server.Dispose();
            }
        }

        [Fact]
        public void DisconnectPeer_RoutesToManager_AndCarriesReason()
        {
            var server = new TestableDuneServer();
            DisconnectReason? got = null;
            server.PeerManager.PeerDisconnected += (p, r) => got = r;

            var managed = TestFactory.CreateMockManagedPeer().Object;
            ((DunePeerManager)server.PeerManager).AddPeer(managed);

            server.DisconnectPeer(managed.PeerId, DisconnectReason.Kick);

            Assert.Null(server.PeerManager.GetPeer(managed.PeerId));
            Assert.Equal(DisconnectReason.Kick, got);
            server.Dispose();
        }

        /// <summary>
        /// The awaitable shutdown signal, replacing the <c>WaitHandle</c> this used to expose. The
        /// handle version cost a kernel wait object for the life of the token source to deliver one
        /// signal per process, and needed a thread parked on it; this costs a registration for as long
        /// as one caller waits. Asserted from the outside on purpose: while it is armed it must not
        /// fire, and one <see cref="DuneServer.Stop"/> must be enough to release it.
        /// </summary>
        [Fact]
        public async Task WaitForShutdownAsync_CompletesWhenTheServerStops()
        {
            var server = new TestableDuneServer();
            using var cts = new CancellationTokenSource();
            var waiting = server.WaitForShutdownAsync(cts.Token);

            Assert.False(waiting.IsCompleted);

            server.Stop();

            await waiting.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(waiting.IsCompletedSuccessfully);

            server.Dispose();
        }

        /// <summary>
        /// A host that asks whether the server came down, after it came down, gets an answer rather
        /// than a timeout: waiting on a door that is already open is a shutdown sequence hanging on
        /// something that will never happen again. Disposal counts, because disposal stops.
        /// </summary>
        [Fact]
        public async Task WaitForShutdownAsync_AfterStopOrDispose_CompletesImmediately()
        {
            var stopped = new TestableDuneServer();
            stopped.Stop();
            await stopped.WaitForShutdownAsync().WaitAsync(TimeSpan.FromSeconds(5));
            stopped.Dispose();

            var disposed = new TestableDuneServer();
            disposed.Dispose();
            await disposed.WaitForShutdownAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }

        /// <summary>
        /// Cancelling the caller's token abandons the WAIT, not the server: the caller said it stopped
        /// caring, not that the server should come down. Both halves matter — the wait has to end, and
        /// a server nobody stopped must still be running afterwards.
        /// </summary>
        [Fact]
        public async Task WaitForShutdownAsync_CallerTokenGoesAway_WaitsEndsWithoutStoppingTheServer()
        {
            var server = new TestableDuneServer();
            using var first = new CancellationTokenSource();
            using var second = new CancellationTokenSource();
            var abandoned = server.WaitForShutdownAsync(first.Token);
            var stillWaiting = server.WaitForShutdownAsync(second.Token);

            first.Cancel();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                () => abandoned.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.False(stillWaiting.IsCompleted);

            // A waiter that left early must not have taken the signal down with it: the waiter that
            // is still there is released by the same single Stop.
            server.Stop();
            await stillWaiting.WaitAsync(TimeSpan.FromSeconds(5));

            server.Dispose();
        }

        [Fact]
        public async System.Threading.Tasks.Task DisposeAsync_StopsAndCompletes_Idempotently()
        {
            var server = new TestableDuneServer();
            server.StartPipeline();
            await server.DisposeAsync();
            await server.DisposeAsync(); // second call must be a silent no-op
        }



        [Fact]
        public void DuneServer_ImplementsIDisposable_SyncDisposeUsable()
        {
            // The class exposes a synchronous Dispose and must advertise it:
            // without IDisposable it cannot be used with using/DI containers.
            var server = new TestableDuneServer();
            Assert.IsAssignableFrom<IDisposable>(server);
            ((IDisposable)server).Dispose();
        }


    }
}
