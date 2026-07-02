using System;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DunePresentation.Packet;
using DunePresentation.Peer.Interfaces;
using Xunit;
using DuneClientClass = DuneClient.DuneClient;

namespace DuneClient.Tests
{
    public class ClientTests
    {
        [Fact]
        public void DuneClient_Construction_ThrowsOnNullPacketRegistry()
        {
            Assert.Throws<ArgumentNullException>(() => new DuneClientClass(null!));
        }

        [Fact]
        public void DuneClient_Construction_InitialStateIsDisconnected()
        {
            var client = new DuneClientClass();
            Assert.Equal(ConnectionState.Disconnected, client.State);
            client.Dispose();
        }

        [Fact]
        public void DuneClient_Connect_SetsStateToConnecting()
        {
            var client = new DuneClientClass();
            client.Connect("127.0.0.1", 59999);
            Assert.Equal(ConnectionState.Connecting, client.State);
            client.Dispose();
        }

        [Fact]
        public async Task DuneClient_Connect_NonExistentServer_Fails()
        {
            var client = new DuneClientClass();
            client.ReconnectPolicy = new ReconnectPolicy
            {
                Enabled = false
            };

            var tcs = new TaskCompletionSource<ConnectionState>();
            client.StateChanged += state =>
            {
                if (state == ConnectionState.FailedMaxRetries)
                    tcs.TrySetResult(state);
            };

            client.Connect("127.0.0.1", 59999);

            var state = await tcs.Task.WaitAsync(TimeSpan.FromSeconds(10));
            client.Dispose();
            Assert.Equal(ConnectionState.FailedMaxRetries, state);
        }

        [Fact]
        public void DuneClient_StateChanged_FiresOnTransition()
        {
            var states = new System.Collections.Generic.List<ConnectionState>();
            var client = new DuneClientClass();
            client.StateChanged += states.Add;

            client.Connect("127.0.0.1", 59999);
            client.Dispose();

            Assert.Contains(ConnectionState.Connecting, states);
        }

        [Fact]
        public void DuneClient_Disconnect_SetsStateToDisconnected()
        {
            var client = new DuneClientClass();
            client.Disconnect();
            Assert.Equal(ConnectionState.Disconnected, client.State);
            client.Dispose();
        }

        [Fact]
        public void DuneClient_Dispose_Idempotent()
        {
            var client = new DuneClientClass();
            client.Dispose();
            client.Dispose();
        }

        [Fact]
        public void DuneClient_Connect_Disconnect_Connect_Cycle()
        {
            var client = new DuneClientClass();
            client.ReconnectPolicy = new ReconnectPolicy
            {
                Enabled = false
            };

            client.Disconnect();
            Assert.Equal(ConnectionState.Disconnected, client.State);

            client.Connect("127.0.0.1", 59999);
            Assert.Equal(ConnectionState.Connecting, client.State);

            client.Disconnect();
            Assert.Equal(ConnectionState.Disconnected, client.State);

            client.Connect("127.0.0.1", 59998);
            Assert.Equal(ConnectionState.Connecting, client.State);

            client.Dispose();
        }

        [Fact]
        public void DuneClient_ReconnectPolicy_AccessibleAndSettable()
        {
            var client = new DuneClientClass();

            var policy = client.ReconnectPolicy;
            Assert.False(policy.Enabled);

            client.ReconnectPolicy = new ReconnectPolicy
            {
                Enabled = true,
                MaxAttempts = 5,
                InitialDelay = TimeSpan.FromSeconds(2),
                MaxDelay = TimeSpan.FromSeconds(30)
            };

            Assert.True(client.ReconnectPolicy.Enabled);
            Assert.Equal(5, client.ReconnectPolicy.MaxAttempts);
            Assert.Equal(TimeSpan.FromSeconds(2), client.ReconnectPolicy.InitialDelay);
            Assert.Equal(TimeSpan.FromSeconds(30), client.ReconnectPolicy.MaxDelay);

            client.Dispose();
        }

        [Fact]
        public void DuneClient_CurrentPeer_IsNullBeforeConnect()
        {
            var client = new DuneClientClass();
            Assert.Null(client.CurrentPeer);
            client.Dispose();
        }

        [Fact]
        public void DuneClient_PeerConnected_Event_Subscribable()
        {
            var client = new DuneClientClass();
            bool fired = false;
            client.PeerConnected += _ => fired = true;
            // No exception on subscription
            client.Dispose();
        }

        [Fact]
        public void DuneClient_PeerDisconnected_Event_Subscribable()
        {
            var client = new DuneClientClass();
            bool fired = false;
            client.PeerDisconnected += _ => fired = true;
            // No exception on subscription
            client.Dispose();
        }

        [Fact]
        public void DuneClient_Connect_AfterDispose_NoOp()
        {
            var client = new DuneClientClass();
            client.Dispose();

            client.Connect("127.0.0.1", 8080);
            Assert.Equal(ConnectionState.Disconnected, client.State);
        }

        [Fact]
        public void DuneClient_Disconnect_AfterDispose_NoOp()
        {
            var client = new DuneClientClass();
            client.Dispose();

            client.Disconnect(); // should not throw
        }

        [Fact]
        public void DuneClient_Dispose_WhenConnecting_NoException()
        {
            var client = new DuneClientClass();
            client.ReconnectPolicy = new ReconnectPolicy { Enabled = false };
            client.Connect("127.0.0.1", 59997);
            client.Dispose(); // should not throw even mid-connection
        }

        [Fact]
        public async Task DuneClient_Reconnect_Disabled_GoesToFailedMaxRetries()
        {
            var states = new System.Collections.Generic.List<ConnectionState>();
            var client = new DuneClientClass();
            client.ReconnectPolicy = new ReconnectPolicy { Enabled = false };
            client.StateChanged += s => states.Add(s);

            var tcs = new TaskCompletionSource<ConnectionState>();
            client.StateChanged += state =>
            {
                if (state == ConnectionState.FailedMaxRetries)
                    tcs.TrySetResult(state);
            };

            client.Connect("127.0.0.1", 59996);

            await tcs.Task.WaitAsync(TimeSpan.FromSeconds(10));
            client.Dispose();

            // State goes: Disconnected → Connecting → Reconnecting → FailedMaxRetries
            // (Reconnecting fires as part of the connect failure handling, even when reconnect is disabled)
            Assert.Contains(ConnectionState.Connecting, states);
            Assert.Contains(ConnectionState.Reconnecting, states);
            Assert.Contains(ConnectionState.FailedMaxRetries, states);
        }
    }
}