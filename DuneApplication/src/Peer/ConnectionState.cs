using System;

namespace DuneApplication.Peer
{
    public enum ConnectionState
    {
        Disconnected,
        Connecting,
        Connected,
        Reconnecting,
        FailedInitial,
        FailedMaxRetries,
    }
}
