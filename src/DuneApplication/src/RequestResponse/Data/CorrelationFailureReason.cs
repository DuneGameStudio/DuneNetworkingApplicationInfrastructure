namespace DuneApplication.RequestResponse
{
    /// <summary>Reasons a correlated request/response pairing can fail.</summary>
    public enum CorrelationFailureReason
    {
        /// <summary>Response deadline exceeded before answer arrived.</summary>
        Timeout,
        /// <summary>Peer disconnected while request was pending.</summary>
        ConnectionLost,
        /// <summary>Serialization failed while preparing the request.</summary>
        SerializationError,
        /// <summary>Received response type doesn't match the expected type.</summary>
        Mismatch,
        /// <summary>Request was explicitly cancelled by the caller.</summary>
        Cancelled
    }
}