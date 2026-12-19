namespace DuneApplication.Peer
{
    /// <summary>
    /// Why a connection ended, as the layer that noticed it said so.
    /// </summary>
    /// <remarks>
    /// The library only ever produces <see cref="RemoteDisconnect"/> and
    /// <see cref="ProtocolViolation"/> — those are the two deaths a socket can observe — and
    /// <see cref="None"/> when the caller did not name one. The rest of the vocabulary belongs to the
    /// application: <c>Disconnect(reason)</c> and <c>Stop(reason)</c> take it as an argument so that
    /// the announcement leaving the library is the application's own reason, carried to every handler
    /// unchanged. That is the whole reason this is an open enum rather than a list of things a
    /// transport could detect: the interesting reasons a connection ends are game reasons, and a
    /// library that invented its own names for them would be reporting decisions it never made.
    /// </remarks>
    public enum DisconnectReason
    {
        /// <summary>Nobody named a reason. Default for a local teardown that is not reporting a
        /// decision anyone cares to distinguish — and note it is NOT what an unexplained remote death
        /// looks like: that arrives as <see cref="RemoteDisconnect"/>.</summary>
        None,

        /// <summary>Application vocabulary: the server this peer was talking to is going away, and
        /// every connection is ending because of it. Produced only by a server calling
        /// <c>Stop(DisconnectReason.ServerShutdown)</c>.</summary>
        ServerShutdown,

        /// <summary>Application vocabulary: this peer was ended deliberately by the server, as
        /// opposed to the server as a whole going away. Nothing in the library chooses it.</summary>
        Kick,

        /// <summary>Application vocabulary: the peer was ended for taking too long — an inactivity
        /// or handshake deadline the application owns. The library has no timeouts of its own to
        /// report, so it never produces this.</summary>
        Timeout,

        /// <summary>Application vocabulary: credentials or a handshake check failed. Nothing in the
        /// library authenticates anything, so it never produces this.</summary>
        AuthenticationFailed,

        /// <summary>The connection went away and the local side did not choose it: a reset, a clean
        /// close by the peer, or a completion that settled against a transport already gone. The
        /// default answer for anything a socket can observe except a broken frame.</summary>
        RemoteDisconnect,
        /// <summary>The remote peer violated the framing protocol (a malformed
        /// frame header); the local transport stopped reading and the connection
        /// was torn down because the byte stream can no longer be trusted.</summary>
        ProtocolViolation
    }
}
