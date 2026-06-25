using System;

namespace DuneApplication.Session
{
    /// <summary>States in the session lifecycle.</summary>
    public enum SessionState
    {
        /// <summary>Session created but not yet active.</summary>
        Created,
        /// <summary>Session is active and accepting peers.</summary>
        Active,
        /// <summary>Session is shutting down, peers are being disconnected.</summary>
        Ending,
        /// <summary>Session has been fully destroyed and resources released.</summary>
        Destroyed
    }
}
