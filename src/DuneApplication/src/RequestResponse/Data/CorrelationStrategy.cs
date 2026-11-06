using System;
using DuneApplication.RequestResponse.Interfaces;

namespace DuneApplication.RequestResponse
{
    public class CorrelationStrategy : ICorrelationStrategy
    {
        private readonly CorrelationIdGenerator _generator = new CorrelationIdGenerator();

        public int GenerateCorrelationId(ICorrelatedPacket request) => _generator.GetNext();
    }
}