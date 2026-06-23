using System;

namespace DuneApplication.RequestResponse.Interfaces
{
    public interface ICorrelatedPacket
    {
        Guid CorrelationId { get; set; }
    }
}
