using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneApplication.RequestResponse;
using DuneApplication.RequestResponse.Interfaces;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer.Interfaces;
using DuneTransport.BufferManager;

using DemoPackets;
using DuneTestingHelpers;
using Moq;
using Xunit;

namespace DuneApplication.Tests.Peer
{
    public class IRequestCorrelatorContractTests
    {
        // ── Null/Disposed Guards ──────────────────────────────────────────

        [Fact]
        public void SendRequest_ThrowsOnNullRequest()
        {
            // Arrange
            var correlator = CreateCorrelator();

            // Act + Assert
            Assert.Throws<ArgumentNullException>(() =>
                correlator.SendRequest<PingRequest, PongResponse>(null!, TimeSpan.FromSeconds(1), _ => { }));
        }

        [Fact]
        public void SendRequest_ThrowsOnNullCallback()
        {
            // Arrange
            var correlator = CreateCorrelator();

            // Act + Assert
            Assert.Throws<ArgumentNullException>(() =>
                correlator.SendRequest<PingRequest, PongResponse>(new PingRequest(), TimeSpan.FromSeconds(1), null!));
        }

        [Fact]
        public void SendRequest_ThrowsOnNonPositiveTimeout()
        {
            // Arrange
            var correlator = CreateCorrelator();

            // Act + Assert
            Assert.Throws<ArgumentOutOfRangeException>(() =>
                correlator.SendRequest<PingRequest, PongResponse>(new PingRequest(), TimeSpan.Zero, _ => { }));
        }

        [Fact]
        public void SendRequest_ThrowsWhenDisposed()
        {
            // Arrange
            var correlator = CreateCorrelator();
            correlator.Dispose();

            // Act + Assert
            Assert.Throws<ObjectDisposedException>(() =>
                correlator.SendRequest<PingRequest, PongResponse>(new PingRequest(), TimeSpan.FromSeconds(1), _ => { }));
        }

        // ── Connection State ──────────────────────────────────────────────

        [Fact]
        public void SendRequest_ConnectionLost_FailsImmediately()
        {
            // Arrange
            var mockPeer = TestFactory.CreateMockPeer(connected: false);
            var correlator = new RequestCorrelator(mockPeer.Object);

            CorrelationResult<PongResponse>? capturedResult = null;

            // Act
            correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest(),
                TimeSpan.FromSeconds(10),
                result => capturedResult = result);

            // Assert
            Assert.NotNull(capturedResult);
            Assert.False(capturedResult.Value.Success);
            Assert.Equal(CorrelationFailureReason.ConnectionLost, capturedResult.Value.FailureReason);
        }

        [Fact]
        public void SendRequest_SerializationFailure_FailsRequest()
        {
            // Arrange
            var mockPeer = TestFactory.CreateMockPeer(connected: true);
            var segment = new Segment(0, new Memory<byte>(new byte[0]), null!); // SegmentIndex=0 means failure
            mockPeer.Setup(p => p.SerializeAndEncrypt(It.IsAny<PingRequest>())).Returns(segment);

            var correlator = new RequestCorrelator(mockPeer.Object);

            CorrelationResult<PongResponse>? capturedResult = null;

            // Act
            correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest(),
                TimeSpan.FromSeconds(10),
                result => capturedResult = result);

            // Assert
            Assert.NotNull(capturedResult);
            Assert.False(capturedResult.Value.Success);
            Assert.Equal(CorrelationFailureReason.SerializationError, capturedResult.Value.FailureReason);
        }

        // ── OnResponse ────────────────────────────────────────────────────

        [Fact]
        public void OnResponse_ThrowsOnNullResponse()
        {
            // Arrange
            var correlator = CreateCorrelator();

            // Act + Assert
            Assert.Throws<ArgumentNullException>(() => correlator.OnResponse(null!));
        }

        [Fact]
        public void OnResponse_UnknownCorrelationId_NoOp()
        {
            // Arrange - use ExternalSendCallback so the request is registered without serialization
            var correlator = CreateCorrelatorWithSendCallback();
            bool callbackFired = false;

            correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest(),
                TimeSpan.FromSeconds(10),
                _ => callbackFired = true);

            // Act - send response with completely different CorrelationId
            var wrongResponse = new PongResponse { CorrelationId = -1 };
            correlator.OnResponse(wrongResponse);

            // Assert - no callback fired for unknown ID
            Assert.False(callbackFired);
        }

        [Fact]
        public void OnResponse_MismatchType_FailsWithMismatch()
        {
            // Arrange
            var correlator = CreateCorrelatorWithSendCallback();
            CorrelationResult<PongResponse>? capturedResult = null;

            var requestState = correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest(),
                TimeSpan.FromSeconds(10),
                result => capturedResult = result);

            // Act - send response of wrong type with matching CorrelationId
            var wrongResponse = new PingRequest { CorrelationId = requestState.CorrelationId };
            correlator.OnResponse(wrongResponse);

            // Assert
            Assert.NotNull(capturedResult);
            Assert.False(capturedResult.Value.Success);
            Assert.Equal(CorrelationFailureReason.Mismatch, capturedResult.Value.FailureReason);
        }

        // ── ProcessTimeouts ──────────────────────────────────────────────

        [Fact]
        public void ProcessTimeouts_ThrowsWhenDisposed()
        {
            // Arrange
            var correlator = CreateCorrelator();
            correlator.Dispose();

            // Act + Assert
            Assert.Throws<ObjectDisposedException>(() => correlator.ProcessTimeouts(DateTimeOffset.UtcNow));
        }

        [Fact]
        public void ProcessTimeouts_FailsExpiredRequests()
        {
            // Arrange
            var correlator = CreateCorrelatorWithSendCallback();
            CorrelationResult<PongResponse>? capturedResult = null;

            correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest(),
                TimeSpan.FromSeconds(10),
                result => capturedResult = result);

            // Act - pass a future deadline so the request is expired
            var expiredNow = DateTimeOffset.UtcNow.AddHours(1);
            correlator.ProcessTimeouts(expiredNow);

            // Assert
            Assert.NotNull(capturedResult);
            Assert.False(capturedResult.Value.Success);
            Assert.Equal(CorrelationFailureReason.Timeout, capturedResult.Value.FailureReason);
            // Verify elapsed time reflects the ~1 hour gap (finding 4.2)
            Assert.True(capturedResult.Value.Elapsed >= TimeSpan.FromMinutes(55),
                $"Expected elapsed >= 55min, got {capturedResult.Value.Elapsed.TotalMinutes}min");
        }

        // ── CancelRequest ────────────────────────────────────────────────

        [Fact]
        public void CancelRequest_ReturnsFalseForUnknownId()
        {
            // Arrange
            var correlator = CreateCorrelator();

            // Act
            var result = correlator.CancelRequest(int.MaxValue);

            // Assert
            Assert.False(result);
        }

        [Fact]
        public void CancelRequest_ReturnsTrueForKnownId()
        {
            // Arrange
            var correlator = CreateCorrelatorWithSendCallback();
            CorrelationResult<PongResponse>? capturedResult = null;

            var requestState = correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest(),
                TimeSpan.FromSeconds(10),
                result => capturedResult = result);

            // Act
            var cancelled = correlator.CancelRequest(requestState.CorrelationId);

            // Assert
            Assert.True(cancelled);
            Assert.NotNull(capturedResult);
            Assert.False(capturedResult.Value.Success);
            Assert.Equal(CorrelationFailureReason.Cancelled, capturedResult.Value.FailureReason);
        }

        // ── ClearPendingRequests ─────────────────────────────────────────

        [Fact]
        public void ClearPendingRequests_CancelsAll()
        {
            // Arrange
            var correlator = CreateCorrelatorWithSendCallback();
            var results = new List<CorrelationResult<PongResponse>>();

            correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest(),
                TimeSpan.FromSeconds(10),
                r => results.Add(r));

            correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest(),
                TimeSpan.FromSeconds(10),
                r => results.Add(r));

            // Act
            correlator.ClearPendingRequests();

            // Assert
            Assert.Equal(2, results.Count);
            Assert.All(results, r =>
            {
                Assert.False(r.Success);
                Assert.Equal(CorrelationFailureReason.Cancelled, r.FailureReason);
            });
        }

        // ── OnConnectionLost ─────────────────────────────────────────────

        [Fact]
        public void OnConnectionLost_FailsAllPending()
        {
            // Arrange
            var correlator = CreateCorrelatorWithSendCallback();
            var results = new List<CorrelationResult<PongResponse>>();

            correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest(),
                TimeSpan.FromSeconds(10),
                r => results.Add(r));

            correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest(),
                TimeSpan.FromSeconds(10),
                r => results.Add(r));

            // Act
            correlator.OnConnectionLost();

            // Assert
            Assert.Equal(2, results.Count);
            Assert.All(results, r =>
            {
                Assert.False(r.Success);
                Assert.Equal(CorrelationFailureReason.ConnectionLost, r.FailureReason);
            });
        }

        // ── Dispose ──────────────────────────────────────────────────────

        [Fact]
        public void Dispose_CancelsAllPending()
        {
            // Arrange
            var correlator = CreateCorrelatorWithSendCallback();
            var results = new List<CorrelationResult<PongResponse>>();

            correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest(),
                TimeSpan.FromSeconds(10),
                r => results.Add(r));

            // Act
            correlator.Dispose();

            // Assert
            Assert.Single(results);
            Assert.False(results[0].Success);
            Assert.Equal(CorrelationFailureReason.Cancelled, results[0].FailureReason);
        }

        [Fact]
        public void Dispose_Idempotent()
        {
            // Arrange
            var correlator = CreateCorrelator();

            // Act
            correlator.Dispose();
            correlator.Dispose();

            // Assert — second dispose didn't throw; verify disposed state by confirming
            // any subsequent operation throws ObjectDisposedException
            Assert.Throws<ObjectDisposedException>(() =>
                correlator.SendRequest<PingRequest, PongResponse>(new PingRequest(), TimeSpan.FromSeconds(1), _ => { }));
        }

        // ── ExternalSendCallback ─────────────────────────────────────────

        [Fact]
        public void ExternalSendCallback_UsedWhenSet()
        {
            // Arrange
            var mockPeer = TestFactory.CreateMockPeer(connected: true);
            var correlator = new RequestCorrelator(mockPeer.Object);

            bool externalCallbackCalled = false;
            bool serializeCalled = false;

            correlator.ExternalSendCallback = packet => externalCallbackCalled = true;
            mockPeer.Setup(p => p.SerializeAndEncrypt(It.IsAny<PingRequest>()))
                .Callback(() => serializeCalled = true);

            // Act
            correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest(),
                TimeSpan.FromSeconds(10),
                _ => { });

            // Assert - external callback used, SerializeAndEncrypt NOT called
            Assert.True(externalCallbackCalled);
            Assert.False(serializeCalled);
        }

        // ── PendingRequests ──────────────────────────────────────────────

        [Fact]
        public void PendingRequests_EnumeratesLive()
        {
            // Arrange
            var correlator = CreateCorrelatorWithSendCallback();
            var before = DateTime.UtcNow;

            var req1 = correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest(), TimeSpan.FromSeconds(10), _ => { });
            var req2 = correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest(), TimeSpan.FromSeconds(10), _ => { });

            // Act
            var pending = correlator.PendingRequests.ToList();

            // Assert — both requests show up with distinct IDs
            Assert.Equal(2, pending.Count);
            Assert.All(pending, p => Assert.NotNull(p.Request));
            Assert.All(pending, p => Assert.Null(p.Response));
            Assert.All(pending, p => Assert.False(p.IsCompleted));

            // CorrelationIds match what SendRequest returned
            var ids = pending.Select(p => p.CorrelationId).OrderBy(x => x).ToList();
            Assert.Equal(
                new[] { req1.CorrelationId, req2.CorrelationId }.OrderBy(x => x).ToList(),
                ids);

            // SentAt is recent, PendingTime is non-negative
            var after = DateTime.UtcNow;
            Assert.All(pending, p => Assert.True(p.SentAt >= before && p.SentAt <= after));
            Assert.All(pending, p => Assert.True(p.PendingTime >= TimeSpan.Zero));
        }

        // ── OnResponse Success Path (findings 1.1, 2.1) ─────────────────

        [Fact]
        public void OnResponse_Success_MatchesCallbackWithSuccessResult()
        {
            // Arrange
            var correlator = CreateCorrelatorWithSendCallback();
            CorrelationResult<PongResponse>? capturedResult = null;

            var requestState = correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest(),
                TimeSpan.FromSeconds(10),
                result => capturedResult = result);

            // Act
            var response = new PongResponse { CorrelationId = requestState.CorrelationId, Text = "pong" };
            correlator.OnResponse(response);

            // Assert
            Assert.NotNull(capturedResult);
            Assert.True(capturedResult.Value.Success);
            Assert.NotNull(capturedResult.Value.Response);
            Assert.Equal("pong", capturedResult.Value.Response!.Text);
            Assert.Equal(requestState.CorrelationId, capturedResult.Value.CorrelationId);
            Assert.True(capturedResult.Value.Elapsed > TimeSpan.Zero);
            Assert.Null(capturedResult.Value.FailureReason);
        }

        [Fact]
        public void OnResponse_Success_FiresOnResponseReceivedEvent()
        {
            // Arrange
            var correlator = CreateCorrelatorWithSendCallback();
            CorrelationRequest? capturedEvent = null;

            var requestState = correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest(),
                TimeSpan.FromSeconds(10),
                _ => { });

            correlator.OnResponseReceived += ev => capturedEvent = ev;

            // Act
            var response = new PongResponse { CorrelationId = requestState.CorrelationId };
            correlator.OnResponse(response);

            // Assert
            Assert.NotNull(capturedEvent);
            Assert.True(capturedEvent.Value.IsCompleted);
            Assert.Equal(requestState.CorrelationId, capturedEvent.Value.CorrelationId);
            Assert.NotNull(capturedEvent.Value.Response);
        }

        // ── Dispose Guards (finding 1.3) ─────────────────────────────────

        [Fact]
        public void OnResponse_ThrowsWhenDisposed()
        {
            // Arrange
            var correlator = CreateCorrelator();
            correlator.Dispose();

            // Act + Assert
            Assert.Throws<ObjectDisposedException>(() => correlator.OnResponse(new PongResponse()));
        }

        [Fact]
        public void CancelRequest_ThrowsWhenDisposed()
        {
            // Arrange
            var correlator = CreateCorrelator();
            correlator.Dispose();

            // Act + Assert
            Assert.Throws<ObjectDisposedException>(() => correlator.CancelRequest(123));
        }

        [Fact]
        public void ClearPendingRequests_ThrowsWhenDisposed()
        {
            // Arrange
            var correlator = CreateCorrelator();
            correlator.Dispose();

            // Act + Assert
            Assert.Throws<ObjectDisposedException>(() => correlator.ClearPendingRequests());
        }

        // ── Helpers ──────────────────────────────────────────────────────

        private RequestCorrelator CreateCorrelator()
        {
            var mockPeer = TestFactory.CreateMockPeer(connected: true);
            return new RequestCorrelator(mockPeer.Object);
        }

        private RequestCorrelator CreateCorrelatorWithSendCallback()
        {
            var mockPeer = TestFactory.CreateMockPeer(connected: true);
            var correlator = new RequestCorrelator(mockPeer.Object);
            correlator.ExternalSendCallback = packet => { }; // no-op external send
            return correlator;
        }
    }
}
