using System;
using System.Collections.Generic;
using System.Net.Sockets;
using DuneApplication.Peer;
using DuneApplication.RequestResponse;
using DuneApplication.RequestResponse.Interfaces;
using DunePresentation.Packet;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer.Interfaces;
using DuneSession.SocketConnectors.Interface;
using DuneTransport.BufferManager;
using DuneTransport.Transport;
using DuneTransport.Transport.Interface;
using DemoPackets;
using Xunit;

namespace DuneApplication.Tests
{
    /// <summary>
    /// Fake <see cref="IPeer"/> implementation for unit testing the correlator without a real network connection.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Captures sent packets and their correlation IDs in <see cref="SentPackets"/> so tests can
    /// construct matching responses. Supports <see cref="SimulateSerializeFail"/> to exercise
    /// serialization error paths.
    /// </para>
    /// </remarks>
    public class MockPeer : IPeer
    {
        public bool IsConnected { get; private set; } = true;
        public IConnection Connection => _connection;
        public List<(Segment Segment, Guid? CorrelationId)> SentPackets { get; } = new List<(Segment, Guid?)>();
        public bool SimulateSerializeFail { get; set; }
        private readonly SegmentedBuffer _pool = new SegmentedBuffer(8192, 32);

        private readonly MockConnection _connection = new MockConnection();

#pragma warning disable CS0067
        public event Action<PacketError>? OnSerializeFailed;
        public event Action<PacketError>? OnDeserializeFailed;
#pragma warning restore CS0067

        public Segment SerializeAndEncrypt<T>(T packet) where T : IPacket
        {
            if (SimulateSerializeFail)
            {
                OnSerializeFailed?.Invoke(PacketError.SerializationError);
                // Matches real Peer.SerializeAndEncrypt: fires event, returns default(Segment) with SegmentIndex == 0
                return default;
            }

            if (!_pool.TryReserveSegment(out var segment))
            {
                OnSerializeFailed?.Invoke(PacketError.PoolExhausted);
                return default;
            }

            packet.segment = segment;
            packet.PacketSize = segment.Memory.Length;

            var correlationId = packet is ICorrelatedPacket c ? c.CorrelationId : (Guid?)null;
            SentPackets.Add((segment, correlationId));

            return segment;
        }

        public (IPacket Packet, Action<IPacket> Handler)? DecryptAndDeserialize(Segment segment)
        {
            OnDeserializeFailed?.Invoke(PacketError.DeserializeError);
            throw new InvalidOperationException("Deserialize failed");
        }

        public void Send(Segment segment, int packetSize) { }
        public void DisconnectAsync() { IsConnected = false; }
        public void Dispose() { IsConnected = false; }

#pragma warning disable CS0067
        private class MockConnection : IConnection
        {
            public bool IsConnected => true;
            public ITransport Transport => new MockTransport();
            public event Action? OnDisconnected;
            public void DisconnectAsync() { }
            public void Dispose() { }
        }

        private class MockTransport : ITransport
        {
            public bool IsConnected => true;
            public bool IsDisposed => false;
            public bool ReceiveArmed => false;
            public bool SendArmed => false;
            public event Action<ITransport>? OnPacketSent;
            public event Action<ITransport, Segment, TransportError>? OnPacketSendFailed;
            public event Action<ITransport, Segment>? OnPacketReceived;
            public event Action<ITransport, TransportError>? OnPacketReceiveFailed;
            public void ReceiveAsync() { }
            public void SendAsync(Segment segment, int packetSize) { }
            public bool TryReserveSendPacket(out Segment segment) { segment = default; return false; }
            public void Dispose() { }
        }
#pragma warning restore CS0067
    }

    /// <summary>
    /// Validates the <see cref="RequestCorrelator"/> lifecycle: successful responses, timeouts,
    /// connection loss, cancellation, type mismatch, and bulk cancellation.
    /// </summary>
    public class CorrelatorTests
    {
        /// <summary>Verifies that a matching response delivered via <c>OnResponse</c> invokes the callback with a success result.</summary>
        [Fact]
        public void SendRequest_Succeeds_WhenResponseArrives()
        {
            var peer = new MockPeer();
            var correlator = new RequestCorrelator(peer);
            correlator.RegisterCorrelation<PingRequest, PongResponse>();

            var response = new PongResponse { Text = "pong" };
            bool callbackInvoked = false;
            CorrelationResult<PongResponse>? result = null;

            correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest { Text = "ping" },
                TimeSpan.FromSeconds(5),
                r => { callbackInvoked = true; result = r; });

            var correlationId = peer.SentPackets[0].CorrelationId!.Value;
            response.CorrelationId = correlationId;
            correlator.OnResponse(response);

            Assert.True(callbackInvoked);
            Assert.NotNull(result);
            Assert.True(result.Value.Success);
            Assert.Equal("pong", result.Value.Response!.Text);
            Assert.Null(result.Value.FailureReason);

            correlator.Dispose();
        }

        /// <summary>Verifies that <c>ProcessTimeouts</c> fires the callback with a timeout failure for requests past their deadline.</summary>
        [Fact]
        public void ProcessTimeouts_Fires_WhenDeadlineExceeds()
        {
            var peer = new MockPeer();
            var correlator = new RequestCorrelator(peer);
            correlator.RegisterCorrelation<PingRequest, PongResponse>();

            bool callbackInvoked = false;
            CorrelationResult<PongResponse>? result = null;

            correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest { Text = "ping" },
                TimeSpan.FromSeconds(1),
                r => { callbackInvoked = true; result = r; });

            correlator.ProcessTimeouts(DateTimeOffset.UtcNow.AddSeconds(2));

            Assert.True(callbackInvoked);
            Assert.NotNull(result);
            Assert.False(result.Value.Success);
            Assert.Equal(CorrelationFailureReason.Timeout, result.Value.FailureReason);

            correlator.Dispose();
        }

        /// <summary>Verifies that <c>OnConnectionLost</c> fails all pending requests with <c>ConnectionLost</c>.</summary>
        [Fact]
        public void OnConnectionLost_FailsAllPending()
        {
            var peer = new MockPeer();
            var correlator = new RequestCorrelator(peer);
            correlator.RegisterCorrelation<PingRequest, PongResponse>();

            var results = new List<CorrelationResult<PongResponse>>();

            correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest { Text = "ping1" },
                TimeSpan.FromSeconds(30),
                r => results.Add(r));

            correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest { Text = "ping2" },
                TimeSpan.FromSeconds(30),
                r => results.Add(r));

            correlator.OnConnectionLost();

            Assert.Equal(2, results.Count);
            Assert.All(results, r => Assert.False(r.Success));
            Assert.All(results, r => Assert.Equal(CorrelationFailureReason.ConnectionLost, r.FailureReason));

            correlator.Dispose();
        }

        /// <summary>Verifies that <c>CancelRequest</c> fails only the specified request with <c>Cancelled</c>.</summary>
        [Fact]
        public void CancelRequest_FailsSingleRequest()
        {
            var peer = new MockPeer();
            var correlator = new RequestCorrelator(peer);
            correlator.RegisterCorrelation<PingRequest, PongResponse>();

            bool callbackInvoked = false;
            CorrelationResult<PongResponse>? result = null;

            var request = correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest { Text = "ping" },
                TimeSpan.FromSeconds(30),
                r => { callbackInvoked = true; result = r; });

            correlator.CancelRequest(request.CorrelationId);

            Assert.True(callbackInvoked);
            Assert.NotNull(result);
            Assert.False(result.Value.Success);
            Assert.Equal(CorrelationFailureReason.Cancelled, result.Value.FailureReason);

            correlator.Dispose();
        }

        /// <summary>Verifies that a response with the wrong type fails the pending request with <c>Mismatch</c>.</summary>
        [Fact]
        public void OnResponse_Mismatch_FailsWhenResponseTypeDoesNotMatch()
        {
            var peer = new MockPeer();
            var correlator = new RequestCorrelator(peer);
            correlator.RegisterCorrelation<PingRequest, PongResponse>();

            bool callbackInvoked = false;
            CorrelationResult<PongResponse>? result = null;

            correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest { Text = "ping" },
                TimeSpan.FromSeconds(30),
                r => { callbackInvoked = true; result = r; });

            var correlationId = peer.SentPackets[0].CorrelationId!.Value;
            var wrongResponse = new PingRequest { Text = "wrong", CorrelationId = correlationId };
            correlator.OnResponse(wrongResponse);

            Assert.True(callbackInvoked);
            Assert.NotNull(result);
            Assert.False(result.Value.Success);
            Assert.Equal(CorrelationFailureReason.Mismatch, result.Value.FailureReason);

            correlator.Dispose();
        }

        /// <summary>Verifies that <c>ClearPendingRequests</c> fails all pending requests with <c>Cancelled</c>.</summary>
        [Fact]
        public void ClearPendingRequests_FailsAllPending()
        {
            var peer = new MockPeer();
            var correlator = new RequestCorrelator(peer);
            correlator.RegisterCorrelation<PingRequest, PongResponse>();

            var results = new List<CorrelationResult<PongResponse>>();

            correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest { Text = "ping1" },
                TimeSpan.FromSeconds(30),
                r => results.Add(r));

            correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest { Text = "ping2" },
                TimeSpan.FromSeconds(30),
                r => results.Add(r));

            correlator.ClearPendingRequests();

            Assert.Equal(2, results.Count);
            Assert.All(results, r => Assert.False(r.Success));
            Assert.All(results, r => Assert.Equal(CorrelationFailureReason.Cancelled, r.FailureReason));

            correlator.Dispose();
        }

        /// <summary>Verifies that serialization failure cleans up the pending request and fires the callback with <c>SerializationError</c>.</summary>
        [Fact]
        public void SendRequest_SerializationFailure_CleansUpPending()
        {
            var peer = new MockPeer { SimulateSerializeFail = true };
            var correlator = new RequestCorrelator(peer);
            correlator.RegisterCorrelation<PingRequest, PongResponse>();

            bool callbackInvoked = false;
            CorrelationResult<PongResponse>? result = null;

            correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest { Text = "ping" },
                TimeSpan.FromSeconds(5),
                r => { callbackInvoked = true; result = r; });

            Assert.True(callbackInvoked);
            Assert.NotNull(result);
            Assert.False(result.Value.Success);
            Assert.Equal(CorrelationFailureReason.SerializationError, result.Value.FailureReason);
            Assert.Empty(correlator.PendingRequests); // pending entry cleaned up

            correlator.Dispose();
        }

        /// <summary>Verifies that <c>SendRequest</c> throws <c>ObjectDisposedException</c> after dispose.</summary>
        [Fact]
        public void SendRequest_ThrowsWhenDisposed()
        {
            var peer = new MockPeer();
            var correlator = new RequestCorrelator(peer);
            correlator.RegisterCorrelation<PingRequest, PongResponse>();
            correlator.Dispose();

            Assert.Throws<ObjectDisposedException>(() =>
                correlator.SendRequest<PingRequest, PongResponse>(
                    new PingRequest { Text = "ping" },
                    TimeSpan.FromSeconds(5),
                    _ => { }));
        }

        /// <summary>Verifies that <c>SendRequest</c> throws <c>ArgumentNullException</c> for null request.</summary>
        [Fact]
        public void SendRequest_ThrowsOnNullRequest()
        {
            var peer = new MockPeer();
            var correlator = new RequestCorrelator(peer);
            correlator.RegisterCorrelation<PingRequest, PongResponse>();

            Assert.Throws<ArgumentNullException>(() =>
                correlator.SendRequest<PingRequest, PongResponse>(
                    null!,
                    TimeSpan.FromSeconds(5),
                    _ => { }));

            correlator.Dispose();
        }

        /// <summary>Verifies that <c>SendRequest</c> works without prior registration (generic constraints ensure type safety).</summary>
        [Fact]
        public void SendRequest_WorksWithoutRegistration()
        {
            var peer = new MockPeer();
            var correlator = new RequestCorrelator(peer);

            bool callbackInvoked = false;
            CorrelationResult<PongResponse>? result = null;
            correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest { Text = "ping" },
                TimeSpan.FromSeconds(5),
                r => { callbackInvoked = true; result = r; });

            var correlationId = peer.SentPackets[0].CorrelationId!.Value;
            var response = new PongResponse { Text = "pong", CorrelationId = correlationId };
            correlator.OnResponse(response);

            Assert.True(callbackInvoked);
            Assert.NotNull(result);
            Assert.True(result.Value.Success);
            Assert.Single(peer.SentPackets);

            correlator.Dispose();
        }

        /// <summary>Verifies that <c>SendRequest</c> throws <c>ArgumentOutOfRangeException</c> for non-positive timeout.</summary>
        [Fact]
        public void SendRequest_ThrowsOnInvalidTimeout()
        {
            var peer = new MockPeer();
            var correlator = new RequestCorrelator(peer);
            correlator.RegisterCorrelation<PingRequest, PongResponse>();

            Assert.Throws<ArgumentOutOfRangeException>(() =>
                correlator.SendRequest<PingRequest, PongResponse>(
                    new PingRequest { Text = "ping" },
                    TimeSpan.Zero,
                    _ => { }));

            correlator.Dispose();
        }

        /// <summary>Verifies that <c>OnResponse</c> throws <c>ArgumentNullException</c> for null response.</summary>
        [Fact]
        public void OnResponse_NullResponse_Throws()
        {
            var peer = new MockPeer();
            var correlator = new RequestCorrelator(peer);

            Assert.Throws<ArgumentNullException>(() => correlator.OnResponse(null!));
            correlator.Dispose();
        }

        /// <summary>Verifies that <c>OnResponse</c> with an unknown correlation ID is a no-op.</summary>
        [Fact]
        public void OnResponse_UnknownCorrelationId_NoOp()
        {
            var peer = new MockPeer();
            var correlator = new RequestCorrelator(peer);
            correlator.RegisterCorrelation<PingRequest, PongResponse>();

            // No requests sent, so this correlation ID is unknown
            correlator.OnResponse(new PongResponse { CorrelationId = Guid.NewGuid(), Text = "pong" });
            // Should not throw, no callback invoked
            Assert.Empty(correlator.PendingRequests);

            correlator.Dispose();
        }

        /// <summary>Verifies that <c>Dispose</c> cancels all pending requests with <c>Cancelled</c>.</summary>
        [Fact]
        public void Dispose_CancelsAllPendingRequests()
        {
            var peer = new MockPeer();
            var correlator = new RequestCorrelator(peer);
            correlator.RegisterCorrelation<PingRequest, PongResponse>();

            bool callbackInvoked = false;
            CorrelationResult<PongResponse>? result = null;

            correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest { Text = "ping" },
                TimeSpan.FromSeconds(30),
                r => { callbackInvoked = true; result = r; });

            correlator.Dispose();

            Assert.True(callbackInvoked);
            Assert.NotNull(result);
            Assert.False(result.Value.Success);
            Assert.Equal(CorrelationFailureReason.Cancelled, result.Value.FailureReason);
        }

        /// <summary>Verifies that <c>ProcessTimeouts</c> with no expired requests is a no-op.</summary>
        [Fact]
        public void ProcessTimeouts_NoExpired_NoOp()
        {
            var peer = new MockPeer();
            var correlator = new RequestCorrelator(peer);
            correlator.RegisterCorrelation<PingRequest, PongResponse>();

            bool callbackInvoked = false;
            correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest { Text = "ping" },
                TimeSpan.FromHours(1),
                r => { callbackInvoked = true; });

            correlator.ProcessTimeouts(DateTimeOffset.UtcNow);

            Assert.False(callbackInvoked);
            Assert.Single(correlator.PendingRequests);

            correlator.Dispose();
        }

        /// <summary>
        /// Verifies that <c>ProcessTimeouts</c> is reentrant-safe: if a callback triggers another
        /// <c>ProcessTimeouts</c> call (e.g., via nested event), it doesn't corrupt state or deadlock.
        /// </summary>
        [Fact]
        public void ProcessTimeouts_ReentrantCallback_DoesNotCorrupt()
        {
            var peer = new MockPeer();
            var correlator = new RequestCorrelator(peer);
            correlator.RegisterCorrelation<PingRequest, PongResponse>();

            // Send two requests with very short timeouts
            var req1 = new PingRequest { Text = "ping1" };
            var req2 = new PingRequest { Text = "ping2" };

            var callbackInvokedCount = 0;
            var firstCallbackInvoked = false;

            correlator.SendRequest<PingRequest, PongResponse>(
                req1,
                TimeSpan.FromMilliseconds(1),
                r =>
                {
                    callbackInvokedCount++;
                    firstCallbackInvoked = true;
                    // Reentrant call: from inside a timeout callback, process timeouts again
                    // This simulates a scenario where timeout handling triggers more timeout processing
                    correlator.ProcessTimeouts(DateTimeOffset.UtcNow.AddSeconds(2));
                });

            correlator.SendRequest<PingRequest, PongResponse>(
                req2,
                TimeSpan.FromMilliseconds(1),
                r => callbackInvokedCount++);

            // First call to ProcessTimeouts - both should expire
            // The first callback will reentrantly call ProcessTimeouts again
            correlator.ProcessTimeouts(DateTimeOffset.UtcNow.AddSeconds(2));

            // Both callbacks should have been invoked exactly once each
            Assert.Equal(2, callbackInvokedCount);
            Assert.True(firstCallbackInvoked);
            Assert.Empty(correlator.PendingRequests);

            // Second ProcessTimeouts call (from reentrancy) should be a no-op
            correlator.ProcessTimeouts(DateTimeOffset.UtcNow.AddSeconds(3));
            Assert.Equal(2, callbackInvokedCount); // No additional callbacks

            correlator.Dispose();
        }

        /// <summary>
        /// Verifies that <c>ProcessTimeouts</c> correctly handles a callback that disposes the correlator.
        /// </summary>
        [Fact]
        public void ProcessTimeouts_CallbackDisposesCorrelator_HandlesGracefully()
        {
            var peer = new MockPeer();
            var correlator = new RequestCorrelator(peer);
            correlator.RegisterCorrelation<PingRequest, PongResponse>();

            correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest { Text = "ping" },
                TimeSpan.FromMilliseconds(1),
                r =>
                {
                    // Dispose from inside the callback
                    correlator.Dispose();
                });

            // Should not throw even though callback disposes during execution
            correlator.ProcessTimeouts(DateTimeOffset.UtcNow.AddSeconds(2));

            // Correlator is now disposed
            Assert.Throws<ObjectDisposedException>(() =>
                correlator.SendRequest<PingRequest, PongResponse>(
                    new PingRequest { Text = "ping2" },
                    TimeSpan.FromSeconds(1),
                    _ => { }));
        }
    }
}