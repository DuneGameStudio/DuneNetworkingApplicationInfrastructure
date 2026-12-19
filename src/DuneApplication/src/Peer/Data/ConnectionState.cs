namespace DuneApplication.Peer
{
    /// <summary>
    /// Where a connection-managing client is in its one life cycle: idle, trying, holding a
    /// connection, trying again after losing one, or finished trying.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Three of these are endings — <see cref="Disconnected"/> (by request),
    /// <see cref="FailedInitial"/> and <see cref="FailedMaxRetries"/> (both by refusal, at
    /// different points in the attempt count) — and an ending keeps the reason it died with it: a
    /// teardown does not demote <see cref="FailedMaxRetries"/> to a generic
    /// <see cref="Disconnected"/>, because the reason an application is waiting for is the one it
    /// already has.
    /// </para>
    /// <para>
    /// The other three are in flight, and none of them is a promise about the next instant: the
    /// socket decides, on another thread, and reports where it landed. That is why every state here
    /// can change without the application doing anything, and why the events rather than a poll of
    /// this property are the thing to build on.
    /// </para>
    /// </remarks>
    public enum ConnectionState
    {
        /// <summary>No connection and no attempt in progress. The state to leave from, and the one
        /// a client that was asked to stop comes to rest in.</summary>
        Disconnected,

        /// <summary>A connection attempt is outstanding. Reached from <see cref="Disconnected"/>,
        /// from <see cref="FailedInitial"/> and from <see cref="FailedMaxRetries"/> — a manual
        /// <c>Connect</c> is allowed out of an ending, because trying again is exactly what an
        /// application that gave up on a server is entitled to do.</summary>
        Connecting,

        /// <summary>A connection is live and its peer is in the application's hands. The only state
        /// in which sending to this client means anything.</summary>
        Connected,

        /// <summary>A connection was lost and the retry cycle is running on the reconnect policy.
        /// Announced together with the timer that will act on it, so an application that sees this
        /// state can cancel a cycle that already exists rather than race one that does not.</summary>
        Reconnecting,

        /// <summary>The first attempt failed while the policy was not set to retry (or reconnecting
        /// was not possible at all). An ending: nothing is outstanding, and a manual
        /// <c>Connect</c> starts a fresh cycle.</summary>
        FailedInitial,

        /// <summary>The retry cycle used its allowance and every attempt failed. An ending, and the
        /// only place a reconnect policy's <c>MaxAttempts</c> becomes visible to the application.</summary>
        FailedMaxRetries,
    }
}
