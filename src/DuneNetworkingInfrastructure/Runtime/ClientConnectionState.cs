namespace DuneNetworkingInfrastructure;

/// <summary>Lifecycle state of a <see cref="DuneClient{TApp}"/> connection.</summary>
public enum ClientConnectionState : byte
{
    /// <summary>Not connected (initial state or after deliberate disconnect).</summary>
    Disconnected = 0,

    /// <summary>Initial connection attempt is in progress.</summary>
    Connecting = 1,

    /// <summary>Connected to the remote server.</summary>
    Connected = 2,

    /// <summary>Unexpectedly disconnected and executing automatic reconnect backoff.</summary>
    Reconnecting = 3,

    /// <summary>Initial connection attempt failed without automatic reconnect.</summary>
    FailedInitial = 4,

    /// <summary>All automatic reconnect attempts were exhausted.</summary>
    FailedRetriesExhausted = 5,

    /// <summary>Client has been disposed.</summary>
    Disposed = 6,
}
