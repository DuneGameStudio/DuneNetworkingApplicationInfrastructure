using System;

namespace DuneApplication.Peer
{
    public enum DisconnectReason
    {
        None,
        ServerShutdown,
        Kick,
        Timeout,
        AuthenticationFailed,
        ProtocolError,
        ServerFull,
        Custom
    }
}
