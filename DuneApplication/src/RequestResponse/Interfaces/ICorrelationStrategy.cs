using System;

namespace DuneApplication.RequestResponse.Interfaces
{
    public interface ICorrelationStrategy
    {
        Guid GenerateCorrelationId(ICorrelatedPacket request);
        bool Matches(ICorrelatedPacket request, ICorrelatedPacket response);
    }
}
