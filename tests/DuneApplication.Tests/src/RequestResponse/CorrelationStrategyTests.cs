using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using DuneApplication.RequestResponse;
using DuneApplication.RequestResponse.Interfaces;
using Xunit;

namespace DuneApplication.Tests.RequestResponse
{
    public class CorrelationStrategyTests
    {
        private class TestCorrelatedPacket : ICorrelatedPacket
        {
            public int CorrelationId { get; set; }
        }

        [Fact]
        public void GenerateCorrelationId_SequentialAndUnique()
        {
            // Arrange
            var strategy = new CorrelationStrategy();
            var request = new TestCorrelatedPacket();

            // Act
            int id1 = strategy.GenerateCorrelationId(request);
            int id2 = strategy.GenerateCorrelationId(request);

            // Assert
            Assert.True(id1 > 0);
            Assert.True(id2 > 0);
            Assert.NotEqual(id1, id2);
        }

        [Fact]
        public void GenerateCorrelationId_WrapsAtMaxValue()
        {
            // Arrange
            var strategy = new CorrelationStrategy();
            var request = new TestCorrelatedPacket();

            // Use reflection to access the internal CorrelationIdGenerator
            var generatorField = typeof(CorrelationStrategy).GetField("_generator", BindingFlags.NonPublic | BindingFlags.Instance);
            var generator = generatorField?.GetValue(strategy) as CorrelationIdGenerator;

            Assert.NotNull(generator);

            // Set the internal counter to int.MaxValue so the next increment overflows.
            // Interlocked.Increment wraps int.MaxValue -> int.MinValue;
            // GetNext detects (next <= 0), resets counter to 1, and returns 1.
            var currentField = typeof(CorrelationIdGenerator).GetField("_current", BindingFlags.NonPublic | BindingFlags.Instance);
            currentField?.SetValue(generator, int.MaxValue);

            // Act
            int id1 = strategy.GenerateCorrelationId(request); // overflows, wraps to 1
            int id2 = strategy.GenerateCorrelationId(request);  // counter was reset to 1, increments to 2

            // Assert — wraps to 1, then continues from 2
            Assert.Equal(1, id1);
            Assert.Equal(2, id2);
        }

        [Fact]
        public void GenerateCorrelationId_UniqueAcrossRequests()
        {
            // Arrange
            var strategy = new CorrelationStrategy();
            var ids = new HashSet<int>();
            int count = 100;

            // Act
            for (int i = 0; i < count; i++)
            {
                var request = new TestCorrelatedPacket();
                int id = strategy.GenerateCorrelationId(request);
                ids.Add(id);
            }

            // Assert
            Assert.Equal(count, ids.Count);
            Assert.True(ids.All(id => id > 0));
        }
    }
}
