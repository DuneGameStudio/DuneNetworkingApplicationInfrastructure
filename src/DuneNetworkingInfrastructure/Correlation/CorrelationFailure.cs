namespace DuneNetworkingInfrastructure.Correlation;

/// <summary>Failure reason for an unsuccessful correlated request.</summary>
public enum CorrelationFailure : byte
{
    /// <summary>Request succeeded with a matching typed response.</summary>
    None = 0,

    /// <summary>No reply arrived before the requested timeout elapsed.</summary>
    TimedOut = 1,

    /// <summary>Peer disconnected before a reply arrived.</summary>
    ConnectionLost = 2,

    /// <summary>Caller's cancellation token triggered before a reply arrived.</summary>
    Cancelled = 3,

    /// <summary>Sending the request frame failed synchronously at Layer 1.</summary>
    SendFailed = 4,

    /// <summary>Reply arrived with matching correlation ID but an unexpected packet type.</summary>
    TypeMismatch = 5,

    /// <summary>Peer exceeded <c>MaxPendingRequestsPerPeer</c>.</summary>
    QueueFull = 6,
}
