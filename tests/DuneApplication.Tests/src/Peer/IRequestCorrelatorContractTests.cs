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

        [Fact]
        public void SendRequest_ThrowsOnNullRequest()
        {
            var correlator = CreateCorrelator();

            Assert.Throws<ArgumentNullException>(() =>
                correlator.SendRequest<PingRequest, PongResponse>(null!, TimeSpan.FromSeconds(1), _ => { }));
        }

        [Fact]
        public void SendRequest_ThrowsOnNullCallback()
        {
            var correlator = CreateCorrelator();

            Assert.Throws<ArgumentNullException>(() =>
                correlator.SendRequest<PingRequest, PongResponse>(new PingRequest(), TimeSpan.FromSeconds(1), null!));
        }

        [Fact]
        public void SendRequest_ThrowsOnNonPositiveTimeout()
        {
            var correlator = CreateCorrelator();

            Assert.Throws<ArgumentOutOfRangeException>(() =>
                correlator.SendRequest<PingRequest, PongResponse>(new PingRequest(), TimeSpan.Zero, _ => { }));
        }

        [Fact]
        public void SendRequest_ThrowsWhenDisposed()
        {
            var correlator = CreateCorrelator();
            correlator.Dispose();

            Assert.Throws<ObjectDisposedException>(() =>
                correlator.SendRequest<PingRequest, PongResponse>(new PingRequest(), TimeSpan.FromSeconds(1), _ => { }));
        }


        [Fact]
        public void SendRequest_ConnectionLost_FailsImmediately()
        {
            var mockPeer = TestFactory.CreateMockPeer(connected: false);
            var correlator = new RequestCorrelator(mockPeer.Object);

            CorrelationResult<PongResponse>? capturedResult = null;

            correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest(),
                TimeSpan.FromSeconds(10),
                result => capturedResult = result);

            Assert.NotNull(capturedResult);
            Assert.False(capturedResult.Value.Success);
            Assert.Equal(CorrelationFailureReason.ConnectionLost, capturedResult.Value.FailureReason);
        }

        [Fact]
        public void SendRequest_SerializationFailure_FailsRequest()
        {
            var mockPeer = TestFactory.CreateMockPeer(connected: true);
            // Null segment is the failure sentinel; the returned reason is the new return-value contract.
            mockPeer.Setup(p => p.SerializeAndEncrypt(It.IsAny<PingRequest>()))
                .Returns((null, DunePresentation.Packet.PacketError.SerializationError));

            var correlator = new RequestCorrelator(mockPeer.Object);

            CorrelationResult<PongResponse>? capturedResult = null;

            correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest(),
                TimeSpan.FromSeconds(10),
                result => capturedResult = result);

            Assert.NotNull(capturedResult);
            Assert.False(capturedResult.Value.Success);
            Assert.Equal(CorrelationFailureReason.SerializationError, capturedResult.Value.FailureReason);
        }


        [Fact]
        public void OnResponse_ThrowsOnNullResponse()
        {
            var correlator = CreateCorrelator();

            Assert.Throws<ArgumentNullException>(() => correlator.OnResponse(null!));
        }

        [Fact]
        public void OnResponse_UnknownCorrelationId_NoOp()
        {
            var correlator = CreateCorrelatorWithSendCallback();
            bool callbackFired = false;

            correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest(),
                TimeSpan.FromSeconds(10),
                _ => callbackFired = true);

            var wrongResponse = new PongResponse { CorrelationId = -1 };
            correlator.OnResponse(wrongResponse);

            Assert.False(callbackFired);
        }

        [Fact]
        public void OnResponse_MismatchType_FailsWithMismatch()
        {
            var correlator = CreateCorrelatorWithSendCallback();
            CorrelationResult<PongResponse>? capturedResult = null;

            var requestState = correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest(),
                TimeSpan.FromSeconds(10),
                result => capturedResult = result);

            var wrongResponse = new PingRequest { CorrelationId = requestState.CorrelationId };
            correlator.OnResponse(wrongResponse);

            Assert.NotNull(capturedResult);
            Assert.False(capturedResult.Value.Success);
            Assert.Equal(CorrelationFailureReason.Mismatch, capturedResult.Value.FailureReason);
        }


        [Fact]
        public void ProcessTimeouts_ThrowsWhenDisposed()
        {
            var correlator = CreateCorrelator();
            correlator.Dispose();

            Assert.Throws<ObjectDisposedException>(() => correlator.ProcessTimeouts(DateTimeOffset.UtcNow));
        }

        [Fact]
        public void ProcessTimeouts_FailsExpiredRequests()
        {
            var correlator = CreateCorrelatorWithSendCallback();
            CorrelationResult<PongResponse>? capturedResult = null;

            correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest(),
                TimeSpan.FromSeconds(10),
                result => capturedResult = result);

            var expiredNow = DateTimeOffset.UtcNow.AddHours(1);
            correlator.ProcessTimeouts(expiredNow);

            Assert.NotNull(capturedResult);
            Assert.False(capturedResult.Value.Success);
            Assert.Equal(CorrelationFailureReason.Timeout, capturedResult.Value.FailureReason);
            Assert.True(capturedResult.Value.Elapsed >= TimeSpan.FromMinutes(55),
                $"Expected elapsed >= 55min, got {capturedResult.Value.Elapsed.TotalMinutes}min");
        }


        [Fact]
        public void CancelRequest_ReturnsFalseForUnknownId()
        {
            var correlator = CreateCorrelator();

            var result = correlator.CancelRequest(int.MaxValue);

            Assert.False(result);
        }

        [Fact]
        public void CancelRequest_ReturnsTrueForKnownId()
        {
            var correlator = CreateCorrelatorWithSendCallback();
            CorrelationResult<PongResponse>? capturedResult = null;

            var requestState = correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest(),
                TimeSpan.FromSeconds(10),
                result => capturedResult = result);

            var cancelled = correlator.CancelRequest(requestState.CorrelationId);

            Assert.True(cancelled);
            Assert.NotNull(capturedResult);
            Assert.False(capturedResult.Value.Success);
            Assert.Equal(CorrelationFailureReason.Cancelled, capturedResult.Value.FailureReason);
        }


        [Fact]
        public void ClearPendingRequests_CancelsAll()
        {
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

            correlator.ClearPendingRequests();

            Assert.Equal(2, results.Count);
            Assert.All(results, r =>
            {
                Assert.False(r.Success);
                Assert.Equal(CorrelationFailureReason.Cancelled, r.FailureReason);
            });
        }


        [Fact]
        public void OnConnectionLost_FailsAllPending()
        {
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

            correlator.OnConnectionLost();

            Assert.Equal(2, results.Count);
            Assert.All(results, r =>
            {
                Assert.False(r.Success);
                Assert.Equal(CorrelationFailureReason.ConnectionLost, r.FailureReason);
            });
        }


        [Fact]
        public void Dispose_CancelsAllPending()
        {
            var correlator = CreateCorrelatorWithSendCallback();
            var results = new List<CorrelationResult<PongResponse>>();

            correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest(),
                TimeSpan.FromSeconds(10),
                r => results.Add(r));

            correlator.Dispose();

            Assert.Single(results);
            Assert.False(results[0].Success);
            Assert.Equal(CorrelationFailureReason.Cancelled, results[0].FailureReason);
        }

        [Fact]
        public void Dispose_Idempotent()
        {
            var correlator = CreateCorrelator();

            correlator.Dispose();
            correlator.Dispose();

            Assert.Throws<ObjectDisposedException>(() =>
                correlator.SendRequest<PingRequest, PongResponse>(new PingRequest(), TimeSpan.FromSeconds(1), _ => { }));
        }


        [Fact]
        public void ExternalSendCallback_UsedWhenSet()
        {
            var mockPeer = TestFactory.CreateMockPeer(connected: true);
            var correlator = new RequestCorrelator(mockPeer.Object);

            bool externalCallbackCalled = false;
            bool serializeCalled = false;

            correlator.ExternalSendCallback = packet => { externalCallbackCalled = true; return null; };
            mockPeer.Setup(p => p.SerializeAndEncrypt(It.IsAny<PingRequest>()))
                .Callback(() => serializeCalled = true);

            correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest(),
                TimeSpan.FromSeconds(10),
                _ => { });

            Assert.True(externalCallbackCalled);
            Assert.False(serializeCalled);
        }

        [Fact]
        public void ExternalSendCallback_FailureReason_FailsRequestImmediatelyWithThatReason()
        {
            var correlator = CreateCorrelator();
            correlator.ExternalSendCallback = _ => CorrelationFailureReason.SendDropped;

            CorrelationResult<PongResponse>? result = null;
            int callbackCount = 0;

            correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest(),
                TimeSpan.FromMinutes(5), 
                r => { result = r; Interlocked.Increment(ref callbackCount); });

            Assert.NotNull(result);
            Assert.False(result!.Value.Success);
            Assert.Equal(CorrelationFailureReason.SendDropped, result.Value.FailureReason);
            Assert.Equal(1, callbackCount);
            Assert.Equal(0, correlator.PendingCount);
        }

        [Fact]
        public void ExternalSendCallback_Accepted_KeepsRequestPending()
        {
            var correlator = CreateCorrelator();
            correlator.ExternalSendCallback = _ => null;

            var pending = 0;
            correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest(),
                TimeSpan.FromSeconds(10),
                _ => Interlocked.Increment(ref pending));

            Assert.Equal(0, pending);
            Assert.Equal(1, correlator.PendingCount);
        }


        [Fact]
        public void FailPending_FailsMatchingRequestWithGivenReason()
        {
            var correlator = CreateCorrelator();
            correlator.ExternalSendCallback = _ => null;
            CorrelationResult<PongResponse>? result = null;
            var request = correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest(), TimeSpan.FromSeconds(10), r => result = r);

            var failed = correlator.FailPending(request.CorrelationId, CorrelationFailureReason.ReceiveDropped);

            Assert.True(failed);
            Assert.NotNull(result);
            Assert.False(result!.Value.Success);
            Assert.Equal(CorrelationFailureReason.ReceiveDropped, result.Value.FailureReason);
            Assert.Equal(0, correlator.PendingCount);
        }

        [Fact]
        public void FailPending_UnknownId_ReturnsFalse()
        {
            var correlator = CreateCorrelator();
            Assert.False(correlator.FailPending(424242, CorrelationFailureReason.ReceiveDropped));
        }

        [Fact]
        public void FailPending_AfterDispose_Throws()
        {
            var correlator = CreateCorrelator();
            correlator.Dispose();
            Assert.Throws<ObjectDisposedException>(() => correlator.FailPending(1, CorrelationFailureReason.SendDropped));
        }


        [Fact]
        public void PendingRequests_EnumeratesLive()
        {
            var correlator = CreateCorrelatorWithSendCallback();
            var before = DateTime.UtcNow;

            var req1 = correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest(), TimeSpan.FromSeconds(10), _ => { });
            var req2 = correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest(), TimeSpan.FromSeconds(10), _ => { });

            var pending = correlator.PendingRequests.ToList();

            Assert.Equal(2, pending.Count);
            Assert.All(pending, p => Assert.NotNull(p.Request));
            Assert.All(pending, p => Assert.Null(p.Response));
            Assert.All(pending, p => Assert.False(p.IsCompleted));

            var ids = pending.Select(p => p.CorrelationId).OrderBy(x => x).ToList();
            Assert.Equal(
                new[] { req1.CorrelationId, req2.CorrelationId }.OrderBy(x => x).ToList(),
                ids);

            var after = DateTime.UtcNow;
            Assert.All(pending, p => Assert.True(p.SentAt >= before && p.SentAt <= after));
            Assert.All(pending, p => Assert.True(p.PendingTime >= TimeSpan.Zero));
        }


        [Fact]
        public void OnResponse_Success_MatchesCallbackWithSuccessResult()
        {
            var correlator = CreateCorrelatorWithSendCallback();
            CorrelationResult<PongResponse>? capturedResult = null;

            var requestState = correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest(),
                TimeSpan.FromSeconds(10),
                result => capturedResult = result);

            var response = new PongResponse { CorrelationId = requestState.CorrelationId, Text = "pong" };
            correlator.OnResponse(response);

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
            var correlator = CreateCorrelatorWithSendCallback();
            CorrelationRequest? capturedEvent = null;

            var requestState = correlator.SendRequest<PingRequest, PongResponse>(
                new PingRequest(),
                TimeSpan.FromSeconds(10),
                _ => { });

            correlator.OnResponseReceived += ev => capturedEvent = ev;

            var response = new PongResponse { CorrelationId = requestState.CorrelationId };
            correlator.OnResponse(response);

            Assert.NotNull(capturedEvent);
            Assert.True(capturedEvent.Value.IsCompleted);
            Assert.Equal(requestState.CorrelationId, capturedEvent.Value.CorrelationId);
            Assert.NotNull(capturedEvent.Value.Response);
        }


        [Fact]
        public void OnResponse_ThrowsWhenDisposed()
        {
            var correlator = CreateCorrelator();
            correlator.Dispose();

            Assert.Throws<ObjectDisposedException>(() => correlator.OnResponse(new PongResponse()));
        }

        [Fact]
        public void CancelRequest_ThrowsWhenDisposed()
        {
            var correlator = CreateCorrelator();
            correlator.Dispose();

            Assert.Throws<ObjectDisposedException>(() => correlator.CancelRequest(123));
        }

        [Fact]
        public void ClearPendingRequests_ThrowsWhenDisposed()
        {
            var correlator = CreateCorrelator();
            correlator.Dispose();

            Assert.Throws<ObjectDisposedException>(() => correlator.ClearPendingRequests());
        }


        private RequestCorrelator CreateCorrelator()
        {
            var mockPeer = TestFactory.CreateMockPeer(connected: true);
            return new RequestCorrelator(mockPeer.Object);
        }

        private RequestCorrelator CreateCorrelatorWithSendCallback()
        {
            var mockPeer = TestFactory.CreateMockPeer(connected: true);
            var correlator = new RequestCorrelator(mockPeer.Object);
            correlator.ExternalSendCallback = packet => null; 
            return correlator;
        }
    }
}
