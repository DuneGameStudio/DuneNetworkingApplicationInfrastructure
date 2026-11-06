using System;

namespace DuneApplication.RequestResponse.Interfaces
{
    public interface ICorrelationStrategy
    {
        int GenerateCorrelationId(ICorrelatedPacket request);
    }
}
