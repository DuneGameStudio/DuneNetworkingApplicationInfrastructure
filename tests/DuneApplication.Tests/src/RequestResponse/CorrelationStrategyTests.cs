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
            var strategy = new CorrelationStrategy();
            var request = new TestCorrelatedPacket();

            int id1 = strategy.GenerateCorrelationId(request);
            int id2 = strategy.GenerateCorrelationId(request);

            Assert.True(id1 > 0);
            Assert.True(id2 > 0);
            Assert.NotEqual(id1, id2);
        }

        [Fact]
        public void GenerateCorrelationId_WrapsAtMaxValue()
        {
            var strategy = new CorrelationStrategy();
            var request = new TestCorrelatedPacket();

            var generatorField = typeof(CorrelationStrategy).GetField("_generator", BindingFlags.NonPublic | BindingFlags.Instance);
            var generator = generatorField?.GetValue(strategy) as CorrelationIdGenerator;

            Assert.NotNull(generator);

            var currentField = typeof(CorrelationIdGenerator).GetField("_current", BindingFlags.NonPublic | BindingFlags.Instance);
            currentField?.SetValue(generator, int.MaxValue);

            int id1 = strategy.GenerateCorrelationId(request); 
            int id2 = strategy.GenerateCorrelationId(request);  

            Assert.Equal(1, id1);
            Assert.Equal(2, id2);
        }

        [Fact]
        public void GenerateCorrelationId_UniqueAcrossRequests()
        {
            var strategy = new CorrelationStrategy();
            var ids = new HashSet<int>();
            int count = 100;

            for (int i = 0; i < count; i++)
            {
                var request = new TestCorrelatedPacket();
                int id = strategy.GenerateCorrelationId(request);
                ids.Add(id);
            }

            Assert.Equal(count, ids.Count);
            Assert.True(ids.All(id => id > 0));
        }
    }
}
