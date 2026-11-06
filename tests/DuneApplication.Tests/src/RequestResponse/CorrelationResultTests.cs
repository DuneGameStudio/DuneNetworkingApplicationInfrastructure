using System;
using DuneApplication.RequestResponse;
using Xunit;

namespace DuneApplication.Tests.RequestResponse
{
    public class CorrelationResultTests
    {
        [Fact]
        public void CreateSuccess_PopulatesAllFields()
        {
            var response = new object();
            int correlationId = 42;
            TimeSpan elapsed = TimeSpan.FromMilliseconds(150);

            var result = CorrelationResult<object>.CreateSuccess(response, correlationId, elapsed);

            Assert.True(result.Success);
            Assert.Same(response, result.Response);
            Assert.Equal(correlationId, result.CorrelationId);
            Assert.Equal(elapsed, result.Elapsed);
            Assert.Null(result.FailureReason);
        }

        [Fact]
        public void CreateFailure_PopulatesAllFields()
        {
            int correlationId = 42;
            TimeSpan elapsed = TimeSpan.FromMilliseconds(150);
            CorrelationFailureReason reason = CorrelationFailureReason.Timeout;

            var result = CorrelationResult<object>.CreateFailure(correlationId, elapsed, reason);

            Assert.False(result.Success);
            Assert.Null(result.Response);
            Assert.Equal(correlationId, result.CorrelationId);
            Assert.Equal(elapsed, result.Elapsed);
            Assert.Equal(reason, result.FailureReason);
        }

        [Fact]
        public void CreateSuccess_ElapsedTimePreserved()
        {
            var response = new object();
            int correlationId = 1;
            TimeSpan elapsed = TimeSpan.FromSeconds(3);

            var result = CorrelationResult<object>.CreateSuccess(response, correlationId, elapsed);

            Assert.Equal(elapsed, result.Elapsed);
            Assert.Equal(3000, result.Elapsed.TotalMilliseconds);
        }

        [Fact]
        public void CreateFailure_ElapsedTimePreserved()
        {
            int correlationId = 1;
            TimeSpan elapsed = TimeSpan.FromMilliseconds(250);
            CorrelationFailureReason reason = CorrelationFailureReason.Timeout;

            var result = CorrelationResult<object>.CreateFailure(correlationId, elapsed, reason);

            Assert.Equal(elapsed, result.Elapsed);
            Assert.Equal(250, result.Elapsed.TotalMilliseconds);
        }
    }
}
