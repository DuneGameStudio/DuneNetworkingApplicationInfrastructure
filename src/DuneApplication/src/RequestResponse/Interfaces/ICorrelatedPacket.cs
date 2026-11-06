namespace DuneApplication.RequestResponse.Interfaces
{
    public interface ICorrelatedPacket
    {
        int CorrelationId { get; set; }
    }
}
