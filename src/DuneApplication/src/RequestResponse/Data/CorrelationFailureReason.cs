namespace DuneApplication.RequestResponse
{
    public enum CorrelationFailureReason
    {
        Timeout,
        ConnectionLost,
        SerializationError,
        Mismatch,
        Cancelled,
        SendDropped,
        ReceiveDropped
    }
}