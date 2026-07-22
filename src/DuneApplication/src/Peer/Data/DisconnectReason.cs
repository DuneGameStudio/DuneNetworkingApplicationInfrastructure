using System;

namespace DuneApplication.Peer
{
    /// <summary>Reasons for connection termination.</summary>
    public enum DisconnectReason
    {
        /// <summary>No specific reason provided.</summary>
        None,
        /// <summary>Server is shutting down.</summary>
        ServerShutdown,
        /// <summary>Peer was explicitly kicked.</summary>
        Kick,
        /// <summary>Connection timed out.</summary>
        Timeout,
        /// <summary>Authentication was rejected.</summary>
        AuthenticationFailed,
        /// <summary>Protocol violation detected.</summary>
        ProtocolError,
        /// <summary>Server has reached capacity.</summary>
        ServerFull,
        /// <summary>Application-specific reason.</summary>
        Custom
    }
}
