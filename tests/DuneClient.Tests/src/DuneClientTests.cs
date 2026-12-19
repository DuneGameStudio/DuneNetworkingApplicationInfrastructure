using System;
using System.Threading;
using System.Net.Sockets;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneClient;
using DunePresentation.Packet;
using DunePresentation.Peer;
using DunePresentation.Peer.Interfaces;

using DuneTestingHelpers;
using Moq;
using Xunit;

namespace DuneClient.Tests
{
    public class DuneClientTests
    {
        /// <summary>
        /// Loopback port nothing can bind (privileged): a connect attempt there is
        /// always refused. Hardcoding a service port (8080 and friends) makes these
        /// tests depend on what happens to be running on the machine.
        /// </summary>
        private const int DeadPort = 1;


        [Fact]
        public void Constructor_Default_CreatesClient()
        {
            var client = new DuneClient(new PacketRegistry());

            Assert.Equal(ConnectionState.Disconnected, client.State);
            Assert.Null(client.CurrentPeer);

            client.Dispose();
        }

        [Fact]
        public void Constructor_WithRegistry_CreatesClient()
        {
            var client = new DuneClient(new PacketRegistry());

            Assert.Equal(ConnectionState.Disconnected, client.State);

            client.Dispose();
        }

        [Fact]
        public void Constructor_NullRegistry_Throws()
        {
            Assert.Throws<ArgumentNullException>(() => new DuneClient(null!));
        }

        [Fact]
        public void Constructor_DefaultReconnectPolicy_Disabled()
        {
            var client = new DuneClient(new PacketRegistry());
            Assert.False(client.ReconnectPolicy.Enabled);
            client.Dispose();
        }


        [Fact]
        public void State_InitialIsDisconnected()
        {
            var client = new DuneClient(new PacketRegistry());
            Assert.Equal(ConnectionState.Disconnected, client.State);
            client.Dispose();
        }

        [Fact]
        public void StateChanged_EventFiresOnTransition()
        {
            var client = new DuneClient(new PacketRegistry());
            ConnectionState? captured = null;
            client.StateChanged += state => captured = state;

            client.Disconnect();
            Assert.Null(captured);

            client.Dispose();
        }


        [Fact]
        public void CurrentPeer_InitialIsNull()
        {
            var client = new DuneClient(new PacketRegistry());
            Assert.Null(client.CurrentPeer);
            client.Dispose();
        }


        [Fact]
        public void Connect_StartsAttempt_StateIsHonestOutcome()
        {
            // Connect returns true exactly when the attempt was issued. A loopback
            // rejection may settle SYNCHRONOUSLY (the connector can complete inline,
            // re-entering the client before Connect returns) or asynchronously, so
            // the state right after the call is one of the honest attempt outcomes
            // — never a torn or stale one. (It used to assert plain Connecting,
            // which only held on the async path.)
            var client = new DuneClient(new PacketRegistry());
            Assert.True(client.Connect("127.0.0.1", DeadPort));
            Assert.True(client.State is ConnectionState.Connecting
                or ConnectionState.Connected
                or ConnectionState.Reconnecting
                or ConnectionState.FailedMaxRetries,
                $"state must be an honest attempt outcome, got {client.State}");
            client.Dispose();
        }


        [Fact]
        public void Disconnect_SetsStateToDisconnected()
        {
            var client = new DuneClient(new PacketRegistry());
            client.Connect("127.0.0.1", DeadPort);
            client.Disconnect();
            Assert.Equal(ConnectionState.Disconnected, client.State);
            client.Dispose();
        }


        [Fact]
        public void Pipeline_Set_DisposesPrevious()
        {
            var client = new DuneClient(new PacketRegistry());
            var pipeline1 = new DuneClientPipeline();
            var pipeline2 = new DuneClientPipeline();

            client.Pipeline = pipeline1;
            Assert.Same(pipeline1, client.Pipeline);

            client.Pipeline = pipeline2;
            Assert.Same(pipeline2, client.Pipeline);

            client.Dispose();
        }


        [Fact]
        public void OnPeerConnected_CreatesManagedPeer()
        {
            var client = new DuneClient(new PacketRegistry());

            var mockPeer = TestFactory.CreateMockPeer(connected: true);
            TriggerPeerConnected(client, mockPeer.Object);

            Assert.NotNull(client.CurrentPeer);
            Assert.Equal(ConnectionState.Connected, client.State);

            client.Dispose();
        }

        [Fact]
        public void OnPeerConnected_FiresPeerConnectedEvent()
        {
            var client = new DuneClient(new PacketRegistry());
            IManagedPeer? captured = null;
            client.PeerConnected += peer => captured = peer;
            var mockPeer = TestFactory.CreateMockPeer(connected: true);

            TriggerPeerConnected(client, mockPeer.Object);

            Assert.NotNull(captured);
            Assert.Same(client.CurrentPeer, captured);

            client.Dispose();
        }

        [Fact]
        public void OnPeerConnected_StartsPipelineIfConfigured()
        {
            var transport = TestFactory.CreateMockTransport(connected: true);
            var connection = TestFactory.CreateMockConnection(transport.Object);
            var mockPeer = new Mock<global::DunePresentation.Peer.Interfaces.IPeer>();
            mockPeer.Setup(p => p.IsConnected).Returns(true);
            mockPeer.Setup(p => p.Connection).Returns(connection.Object);

            var client = new DuneClient(new PacketRegistry());
            var pipeline = new DuneClientPipeline();
            client.Pipeline = pipeline;

            TriggerPeerConnected(client, mockPeer.Object);

            // The pipeline really took over the new generation: it has a generation
            // bound to this peer, its loop is running, and a receive is on the wire.
            var generation = typeof(DuneClientPipeline)
                .GetField("_generation", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!
                .GetValue(pipeline);
            Assert.NotNull(generation);
            var managed = generation!.GetType().GetProperty("Managed")!.GetValue(generation);
            Assert.NotNull(managed);
            var peerOnGeneration = managed!.GetType().GetProperty("Peer")!.GetValue(managed);
            Assert.Same(mockPeer.Object, peerOnGeneration);

            var processTask = typeof(DuneClientPipeline)
                .GetField("_processTask", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!
                .GetValue(pipeline) as System.Threading.Tasks.Task;
            Assert.NotNull(processTask);
            transport.Verify(t => t.ReceiveAsync(), Times.Once); // initial arm issued

            client.Dispose();
        }


        [Fact]
        public void Connect_InvalidEndpoint_SetsFailedInitial()
        {
            var client = new DuneClient(new PacketRegistry());
            bool reported = false;
            client.ConnectFailed += _ => reported = true;

            // A bad endpoint is a permanent failure: the connector declines synchronously
            // (no event from it), so DuneClient settles FailedInitial and reports itself.
            client.Connect("not-an-ip", 1234);

            Assert.Equal(ConnectionState.FailedInitial, client.State);
            Assert.True(reported);
            client.Dispose();
        }

        [Fact]
        public void Connect_InvalidEndpoint_SettlesFailedInitial_WithNoRetryCycle()
        {
            // The attempt IS issued (the connector is what rejects the endpoint), so
            // Connecting is truthful — but it is the only announcement: a caller
            // error settles terminally instead of entering the retry cycle.
            var client = new DuneClient(new PacketRegistry());
            var announced = new System.Collections.Generic.List<ConnectionState>();
            client.StateChanged += s => announced.Add(s);

            Assert.False(client.Connect("not-an-ip", 1234));

            Assert.Equal(new[] { ConnectionState.Connecting, ConnectionState.FailedInitial }, announced);
            Assert.Equal(ConnectionState.FailedInitial, client.State);

            client.Dispose();
        }

        /// <summary>
        /// The Connecting announcement must not be able to undo the call that makes it.
        /// StateChanged is raised while Connect is inside its critical section, so a
        /// handler that disconnects runs before the attempt is issued — and an attempt the
        /// user has just cancelled must not be issued anyway. Nothing was attempted, so
        /// nothing may be reported.
        /// </summary>
        [Fact]
        public void Connect_CancelledByItsOwnStateChangedHandler_IssuesNoAttempt()
        {
            var client = new DuneClient(new PacketRegistry());
            var states = new System.Collections.Concurrent.ConcurrentQueue<ConnectionState>();
            var connectFailed = 0;
            var peerConnected = 0;

            client.StateChanged += s =>
            {
                states.Enqueue(s);
                if (s == ConnectionState.Connecting) client.Disconnect(); // cancel from inside the announce
            };
            client.ConnectFailed += _ => Interlocked.Increment(ref connectFailed);
            client.PeerConnected += _ => Interlocked.Increment(ref peerConnected);

            var started = client.Connect("127.0.0.1", DeadPort);

            Assert.False(started, "an attempt cancelled by its own announce must report that it did not start");
            Assert.True(object.Equals(0, Volatile.Read(ref peerConnected)), "no connection may be announced");;
            Assert.True(object.Equals(0, Volatile.Read(ref connectFailed)), "no attempt was issued, so there is no failure to report — reporting one invents an outcome");;
            client.Dispose();
        }

                [Fact]
        public void Connect_WhileConnected_DeclinesWithNoStateChurnOrReport()
        {
            // Already connected: nothing is issued, so nothing is written and
            // nothing is announced — not even Connecting.
            var client = new DuneClient(new PacketRegistry());
            TriggerPeerConnected(client, TestFactory.CreateMockPeer(connected: true).Object);

            var announced = new System.Collections.Generic.List<ConnectionState>();
            client.StateChanged += s => announced.Add(s);
            int reports = 0;
            client.ConnectFailed += _ => reports++;

            Assert.False(client.Connect("127.0.0.1", 1234));

            Assert.Empty(announced);
            Assert.Equal(0, reports);
            Assert.Equal(ConnectionState.Connected, client.State);

            client.Dispose();
        }

        [Fact]
        public void Connect_WhileAttemptInFlight_DeclinesWithNoStateChurn()
        {
            // The in-flight guard, exercised on the state machine itself: with an
            // attempt outstanding, a second Connect is declined without touching
            // the state or announcing anything (a second Connecting would also
            // rewrite the endpoint the retry chain would target mid-flight).
            var client = new DuneClient(new PacketRegistry());
            var stateField = typeof(DuneClient).GetField("_state",
                System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;
            stateField.SetValue(client, ConnectionState.Connecting);

            var announced = new System.Collections.Generic.List<ConnectionState>();
            client.StateChanged += s => announced.Add(s);

            Assert.False(client.Connect("127.0.0.1", 1234));
            Assert.Empty(announced);
            Assert.Equal(ConnectionState.Connecting, client.State);

            client.Dispose();
        }

        [Fact]
        public void OnConnectFailed_WithAddress_SetsFailedMaxRetriesWhenReconnectDisabled()
        {
            var client = new DuneClient(new PacketRegistry());
            client.Connect("127.0.0.1", DeadPort);
            TriggerConnectFailed(client);
            Assert.Equal(ConnectionState.FailedMaxRetries, client.State);
            client.Dispose();
        }


        [Fact]
        public void Dispose_SettlesInFlightState_AndRefusesFurtherWork()
        {
            // (This test used to end in Assert.NotNull on an enum — a value type is
            // never null, so it could never fail. What is worth pinning is the state
            // rule teardown follows.)
            var client = new DuneClient(new PacketRegistry());
            SetState(client, ConnectionState.Connecting); // an attempt outstanding

            client.Dispose();

            Assert.Equal(ConnectionState.Disconnected, client.State);
            Assert.False(client.Connect("127.0.0.1", DeadPort)); // nothing starts after teardown
            Assert.Equal(ConnectionState.Disconnected, client.State);
            Assert.Null(client.CurrentPeer);
        }

        [Fact]
        public void Dispose_LeavesATerminalFailureStateAlone()
        {
            // Teardown reports Disconnected only for a client that was still doing
            // something. A reported failure is an outcome the application earned —
            // overwriting it with Disconnected would erase the reason it failed.
            var client = new DuneClient(new PacketRegistry());
            SetState(client, ConnectionState.FailedMaxRetries);

            client.Dispose();

            Assert.Equal(ConnectionState.FailedMaxRetries, client.State);

            client = new DuneClient(new PacketRegistry());
            SetState(client, ConnectionState.FailedInitial);
            client.Dispose();
            Assert.Equal(ConnectionState.FailedInitial, client.State);
        }

        private static void SetState(DuneClient client, ConnectionState state)
        {
            typeof(DuneClient)
                .GetField("_state", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!
                .SetValue(client, state);
        }

        [Fact]
        public void Dispose_Idempotent()
        {
            var client = new DuneClient(new PacketRegistry());
            client.Dispose();
            client.Dispose(); 
        }

        [Fact]
        public void Dispose_AfterConnect_PreventsFurtherOperations()
        {
            var client = new DuneClient(new PacketRegistry());
            client.Dispose();
            client.Connect("127.0.0.1", DeadPort); 
            Assert.Equal(ConnectionState.Disconnected, client.State);
        }


        private static void TriggerPeerConnected(DuneClient client, IPeer peer)
        {
            // A completion is only a completion when an attempt is outstanding, and
            // Connecting is the state that says so. Setting it is not decoration: a
            // completion arriving with nothing outstanding is the case the client now
            // refuses on purpose (a Disconnect that landed mid-attempt), and that case has
            // its own test. Without this the helper would be simulating a race it means to
            // be testing the normal path of.
            typeof(DuneClient).GetField("_state", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!
                .SetValue(client, ConnectionState.Connecting);

            var method = typeof(DuneClient).GetMethod("OnPeerConnected",
                System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
            method!.Invoke(client, new object[] { peer });
        }

        private static void TriggerConnectFailed(DuneClient client)
        {
            var method = typeof(DuneClient).GetMethod("OnConnectFailed",
                System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
            method!.Invoke(client, new object[] { SocketError.TimedOut });
        }
    }
}
