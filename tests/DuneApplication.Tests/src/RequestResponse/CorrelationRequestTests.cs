using System;
using DuneApplication.RequestResponse;
using DuneApplication.RequestResponse.Interfaces;
using Xunit;

namespace DuneApplication.Tests.RequestResponse
{
    public class CorrelationRequestTests
    {
        private class TestCorrelatedPacket : ICorrelatedPacket
        {
            public int CorrelationId { get; set; }
        }

        [Fact]
        public void Constructor_PopulatesAllFields()
        {
            // Arrange
            int correlationId = 42;
            var request = new TestCorrelatedPacket { CorrelationId = correlationId };
            var response = new TestCorrelatedPacket { CorrelationId = correlationId };
            bool isCompleted = true;
            DateTime sentAt = new DateTime(2024, 1, 1, 0, 0, 0, DateTimeKind.Utc);
            TimeSpan pendingTime = TimeSpan.FromSeconds(5);

            // Act
            var correlationRequest = new CorrelationRequest(
                correlationId, request, response, isCompleted, sentAt, pendingTime);

            // Assert
            Assert.Equal(correlationId, correlationRequest.CorrelationId);
            Assert.Same(request, correlationRequest.Request);
            Assert.Same(response, correlationRequest.Response);
            Assert.True(correlationRequest.IsCompleted);
            Assert.Equal(sentAt, correlationRequest.SentAt);
            Assert.Equal(pendingTime, correlationRequest.PendingTime);
        }

        [Fact]
        public void PendingTime_PositiveWhenElapsed()
        {
            // Arrange
            int correlationId = 1;
            var request = new TestCorrelatedPacket();
            DateTime sentAt = DateTime.UtcNow.AddMinutes(-1);
            TimeSpan pendingTime = DateTime.UtcNow - sentAt;

            // Act
            var correlationRequest = new CorrelationRequest(
                correlationId, request, null, false, sentAt, pendingTime);

            // Assert
            Assert.True(correlationRequest.PendingTime > TimeSpan.Zero);
        }
    }
}
