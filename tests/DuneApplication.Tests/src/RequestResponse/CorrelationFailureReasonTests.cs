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
            Assert.Equal(0, (int)CorrelationFailureReason.Timeout);
            Assert.Equal(1, (int)CorrelationFailureReason.ConnectionLost);
            Assert.Equal(2, (int)CorrelationFailureReason.SerializationError);
            Assert.Equal(3, (int)CorrelationFailureReason.Mismatch);
            Assert.Equal(4, (int)CorrelationFailureReason.Cancelled);
            Assert.Equal(5, (int)CorrelationFailureReason.SendDropped);
            Assert.Equal(6, (int)CorrelationFailureReason.ReceiveDropped);
            Assert.Equal(7, Enum.GetValues(typeof(CorrelationFailureReason)).Length);
        }

        [Theory]
        [InlineData(CorrelationFailureReason.Timeout)]
        [InlineData(CorrelationFailureReason.ConnectionLost)]
        [InlineData(CorrelationFailureReason.SerializationError)]
        [InlineData(CorrelationFailureReason.Mismatch)]
        [InlineData(CorrelationFailureReason.Cancelled)]
        [InlineData(CorrelationFailureReason.SendDropped)]
        [InlineData(CorrelationFailureReason.ReceiveDropped)]
        public void CreateFailure_EachReasonRoundTrips(CorrelationFailureReason reason)
        {
            int correlationId = 42;
            TimeSpan elapsed = TimeSpan.FromMilliseconds(100);

            var result = CorrelationResult<object>.CreateFailure(correlationId, elapsed, reason);

            Assert.Equal(reason, result.FailureReason);
        }
    }
}
