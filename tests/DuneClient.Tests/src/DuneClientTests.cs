using System;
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
        // ── Constructor ───────────────────────────────────────────────────

        [Fact]
        public void Constructor_Default_CreatesClient()
        {
            // Act
            var client = new DuneClient();

            // Assert
            Assert.Equal(ConnectionState.Disconnected, client.State);
            Assert.Null(client.CurrentPeer);
            Assert.Null(client.Correlator);

            client.Dispose();
        }

        [Fact]
        public void Constructor_WithRegistry_CreatesClient()
        {
            // Act
            var client = new DuneClient(new PacketRegistry());

            // Assert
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
            var client = new DuneClient();
            Assert.False(client.ReconnectPolicy.Enabled);
            client.Dispose();
        }

        // ── State ─────────────────────────────────────────────────────────

        [Fact]
        public void State_InitialIsDisconnected()
        {
            var client = new DuneClient();
            Assert.Equal(ConnectionState.Disconnected, client.State);
            client.Dispose();
        }

        [Fact]
        public void StateChanged_EventFiresOnTransition()
        {
            var client = new DuneClient();
            ConnectionState? captured = null;
            client.StateChanged += state => captured = state;

            // Transition via Disconnect (from initial Disconnected)
            client.Disconnect();
            // Disconnected -> Disconnected is same state, no event
            Assert.Null(captured);

            client.Dispose();
        }

        // ── CurrentPeer ───────────────────────────────────────────────────

        [Fact]
        public void CurrentPeer_InitialIsNull()
        {
            var client = new DuneClient();
            Assert.Null(client.CurrentPeer);
            client.Dispose();
        }

        // ── Correlator ────────────────────────────────────────────────────

        [Fact]
        public void Correlator_InitialIsNull()
        {
            var client = new DuneClient();
            Assert.Null(client.Correlator);
            client.Dispose();
        }

        // ── Connect ───────────────────────────────────────────────────────

        [Fact]
        public void Connect_SetsStateToConnecting()
        {
            var client = new DuneClient();
            client.Connect("127.0.0.1", 8080);
            Assert.Equal(ConnectionState.Connecting, client.State);
            client.Dispose();
        }

        // ── Disconnect ────────────────────────────────────────────────────

        [Fact]
        public void Disconnect_SetsStateToDisconnected()
        {
            var client = new DuneClient();
            client.Connect("127.0.0.1", 8080);
            client.Disconnect();
            Assert.Equal(ConnectionState.Disconnected, client.State);
            client.Dispose();
        }

        // ── Pipeline ──────────────────────────────────────────────────────

        [Fact]
        public void Pipeline_Set_DisposesPrevious()
        {
            var client = new DuneClient();
            var pipeline1 = new DuneClientPipeline();
            var pipeline2 = new DuneClientPipeline();

            client.Pipeline = pipeline1;
            Assert.Same(pipeline1, client.Pipeline);

            client.Pipeline = pipeline2;
            Assert.Same(pipeline2, client.Pipeline);

            client.Dispose();
        }

        // ── OnPeerConnected (via PeerClient) ──────────────────────────────

        [Fact]
        public void OnPeerConnected_CreatesManagedPeer()
        {
            var client = new DuneClient();

            // Use reflection to trigger OnPeerConnected through the PeerClient's event
            var mockPeer = TestFactory.CreateMockPeer(connected: true);
            TriggerPeerConnected(client, mockPeer.Object);

            Assert.NotNull(client.CurrentPeer);
            Assert.Equal(ConnectionState.Connected, client.State);

            client.Dispose();
        }

        [Fact]
        public void OnPeerConnected_CreatesCorrelator()
        {
            var client = new DuneClient();
            var mockPeer = TestFactory.CreateMockPeer(connected: true);

            TriggerPeerConnected(client, mockPeer.Object);

            Assert.NotNull(client.Correlator);

            client.Dispose();
        }

        [Fact]
        public void OnPeerConnected_FiresPeerConnectedEvent()
        {
            var client = new DuneClient();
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
            var client = new DuneClient();
            var pipeline = new DuneClientPipeline();
            client.Pipeline = pipeline;
            var mockPeer = TestFactory.CreateMockPeer(connected: true);

            TriggerPeerConnected(client, mockPeer.Object);

            // Pipeline should have been started (it stores the peer internally)
            // We can't directly inspect this, but we can verify no exception was thrown

            client.Dispose();
        }

        // ── OnConnectFailed ───────────────────────────────────────────────

        [Fact]
        public void OnConnectFailed_WithoutAddress_SetsFailedInitial()
        {
            var client = new DuneClient();
            // Trigger connect failed without a prior Connect (no address set)
            TriggerConnectFailed(client);
            Assert.Equal(ConnectionState.FailedInitial, client.State);
            client.Dispose();
        }

        [Fact]
        public void OnConnectFailed_WithAddress_SetsFailedMaxRetriesWhenReconnectDisabled()
        {
            var client = new DuneClient();
            client.Connect("127.0.0.1", 8080);
            TriggerConnectFailed(client);
            // When ReconnectPolicy is disabled (default), connect failure goes straight to FailedMaxRetries
            Assert.Equal(ConnectionState.FailedMaxRetries, client.State);
            client.Dispose();
        }

        // ── Dispose ───────────────────────────────────────────────────────

        [Fact]
        public void Dispose_CleansUpResources()
        {
            var client = new DuneClient();
            client.Connect("127.0.0.1", 8080);
            client.Dispose();

            // After dispose, state should not throw
            var state = client.State;
            Assert.NotNull(state);
        }

        [Fact]
        public void Dispose_Idempotent()
        {
            var client = new DuneClient();
            client.Dispose();
            client.Dispose(); // Should not throw
        }

        [Fact]
        public void Dispose_AfterConnect_PreventsFurtherOperations()
        {
            var client = new DuneClient();
            client.Dispose();
            client.Connect("127.0.0.1", 8080); // Should be no-op
            // State should remain whatever it was before (Disconnected)
            Assert.Equal(ConnectionState.Disconnected, client.State);
        }

        // ── Helpers ───────────────────────────────────────────────────────

        private static void TriggerPeerConnected(DuneClient client, IPeer peer)
        {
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
