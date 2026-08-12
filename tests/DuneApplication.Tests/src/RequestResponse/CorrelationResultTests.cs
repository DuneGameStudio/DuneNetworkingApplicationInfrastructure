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
            // Arrange
            var response = new object();
            int correlationId = 42;
            TimeSpan elapsed = TimeSpan.FromMilliseconds(150);

            // Act
            var result = CorrelationResult<object>.CreateSuccess(response, correlationId, elapsed);

            // Assert
            Assert.True(result.Success);
            Assert.Same(response, result.Response);
            Assert.Equal(correlationId, result.CorrelationId);
            Assert.Equal(elapsed, result.Elapsed);
            Assert.Null(result.FailureReason);
        }

        [Fact]
        public void CreateFailure_PopulatesAllFields()
        {
            // Arrange
            int correlationId = 42;
            TimeSpan elapsed = TimeSpan.FromMilliseconds(150);
            CorrelationFailureReason reason = CorrelationFailureReason.Timeout;

            // Act
            var result = CorrelationResult<object>.CreateFailure(correlationId, elapsed, reason);

            // Assert
            Assert.False(result.Success);
            Assert.Null(result.Response);
            Assert.Equal(correlationId, result.CorrelationId);
            Assert.Equal(elapsed, result.Elapsed);
            Assert.Equal(reason, result.FailureReason);
        }

        [Fact]
        public void CreateSuccess_ElapsedTimePreserved()
        {
            // Arrange
            var response = new object();
            int correlationId = 1;
            TimeSpan elapsed = TimeSpan.FromSeconds(3);

            // Act
            var result = CorrelationResult<object>.CreateSuccess(response, correlationId, elapsed);

            // Assert
            Assert.Equal(elapsed, result.Elapsed);
            Assert.Equal(3000, result.Elapsed.TotalMilliseconds);
        }

        [Fact]
        public void CreateFailure_ElapsedTimePreserved()
        {
            // Arrange
            int correlationId = 1;
            TimeSpan elapsed = TimeSpan.FromMilliseconds(250);
            CorrelationFailureReason reason = CorrelationFailureReason.Timeout;

            // Act
            var result = CorrelationResult<object>.CreateFailure(correlationId, elapsed, reason);

            // Assert
            Assert.Equal(elapsed, result.Elapsed);
            Assert.Equal(250, result.Elapsed.TotalMilliseconds);
        }
    }
}
