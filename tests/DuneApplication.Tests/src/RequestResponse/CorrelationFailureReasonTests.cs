using System;
using System.Collections.Generic;
using System.Linq;
using DuneApplication.RequestResponse;
using Xunit;

namespace DuneApplication.Tests.RequestResponse
{
    public class CorrelationFailureReasonTests
    {
        [Fact]
        public void EnumValues_AreStable()
        {
            // Arrange / Act
            var values = Enum.GetValues(typeof(CorrelationFailureReason)).Cast<CorrelationFailureReason>().ToList();

            // Assert
            Assert.Contains(CorrelationFailureReason.Timeout, values);
            Assert.Contains(CorrelationFailureReason.ConnectionLost, values);
            Assert.Contains(CorrelationFailureReason.SerializationError, values);
            Assert.Contains(CorrelationFailureReason.Mismatch, values);
            Assert.Contains(CorrelationFailureReason.Cancelled, values);
            Assert.Equal(5, values.Count);
        }

        [Theory]
        [InlineData(CorrelationFailureReason.Timeout)]
        [InlineData(CorrelationFailureReason.ConnectionLost)]
        [InlineData(CorrelationFailureReason.SerializationError)]
        [InlineData(CorrelationFailureReason.Mismatch)]
        [InlineData(CorrelationFailureReason.Cancelled)]
        public void CreateFailure_EachReasonRoundTrips(CorrelationFailureReason reason)
        {
            // Arrange
            int correlationId = 42;
            TimeSpan elapsed = TimeSpan.FromMilliseconds(100);

            // Act
            var result = CorrelationResult<object>.CreateFailure(correlationId, elapsed, reason);

            // Assert
            Assert.Equal(reason, result.FailureReason);
        }
    }
}
