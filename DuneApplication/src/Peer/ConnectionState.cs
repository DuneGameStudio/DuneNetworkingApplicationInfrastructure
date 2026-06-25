using System;

namespace DuneApplication.Peer
{
    /// <summary>States in the client connection lifecycle.</summary>
    public enum ConnectionState
    {
        /// <summary>No active or pending connection.</summary>
        Disconnected,
        /// <summary>Initial connection attempt in progress.</summary>
        Connecting,
        /// <summary>Connection established and active.</summary>
        Connected,
        /// <summary>Connection lost, retrying with backoff.</summary>
        Reconnecting,
        /// <summary>First connection attempt failed.</summary>
        FailedInitial,
        /// <summary>Reconnect attempts exhausted.</summary>
        FailedMaxRetries,
    }
}
