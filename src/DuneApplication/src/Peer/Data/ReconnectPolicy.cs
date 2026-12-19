using System;

namespace DuneApplication.Peer
{
    /// <summary>
    /// Client retry configuration: whether a lost connection is retried, how many times, how long
    /// each wait is, and how much of that wait is scattered across a restarting client population.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The rules below are enforced by the constructor AND by whoever stores the policy (the client
    /// normalises on write), because an object initializer —
    /// <c>new ReconnectPolicy { Enabled = true }</c>, the obvious thing to write — never runs this
    /// constructor and would otherwise deliver a zero delay, a zero multiplier and no ceiling: a
    /// client that reconnects as fast as a socket allows, forever, and a hundred of them are the
    /// outage the retry was meant to wait out.
    /// </para>
    /// <para>
    /// Assigning this at any time is safe and takes effect at the next decision; one decision reads
    /// one snapshot, so a change mid-cycle cannot split a policy across a wait.
    /// </para>
    /// </remarks>
    public struct ReconnectPolicy
    {
        /// <summary>Whether a lost connection is retried at all. Off by default: a client that
        /// silently starts hammering a server the application meant to stop talking to is a worse
        /// surprise than a connection that stays down until it is asked for again.</summary>
        public bool Enabled { get; set; }

        /// <summary>How many attempts one cycle makes before
        /// <see cref="DuneApplication.Peer.ConnectionState.FailedMaxRetries"/>. Clamped to at least
        /// 1: a ceiling of 0 is not "retry never" (that is <see cref="Enabled"/> false) but a cycle
        /// that announces Reconnecting and then does nothing.</summary>
        public int MaxAttempts { get; set; }

        /// <summary>The wait before the first retry. Clamped to a positive value; the default is
        /// 1 second. Positive is not the same as arammable — a wait under a millisecond is rounded
        /// up to the timer's shortest possible due time rather than being armed as a wait of zero,
        /// because a zero wait runs its retry inline instead of later.</summary>
        public TimeSpan InitialDelay { get; set; }

        /// <summary>The ceiling on any single wait, however far the multiplier or the jitter has
        /// run. Clamped to a positive value; the default is 30 seconds.</summary>
        public TimeSpan MaxDelay { get; set; }

        /// <summary>
        /// What each attempt multiplies the previous wait by, clamped to [1.0, 10].
        /// </summary>
        /// <remarks>
        /// <para>
        /// The floor is 1.0 on purpose. Below it the waits get SHORTER with every attempt, which is
        /// not what "backoff" means anywhere else, and it never even delivered what it looked like:
        /// after enough attempts the product underflowed to a wait too small to arm a timer with, so
        /// the retries ran back to back — the hammering this whole type exists to prevent, arriving
        /// precisely at the end of a cycle instead of in the middle of it.
        /// </para>
        /// <para>
        /// Nobody loses a capability to that floor. A flat wait is <c>1.0</c>; a shorter wait is a
        /// smaller <see cref="InitialDelay"/>. Both are stated in the one number that means them,
        /// instead of one field being used to undo another. Above 1 is the usual reading — the
        /// default is 2.0 — and <see cref="MaxDelay"/> is what keeps that from running away.
        /// </para>
        /// </remarks>
        public double BackoffMultiplier { get; set; }

        /// <summary>
        /// How much of each wait is scattered, clamped to [0, 1]: 0 (the default) waits exactly the
        /// computed time, 0.3 waits somewhere in the 30% band centred on it.
        /// </summary>
        /// <remarks>
        /// <para>
        /// This is what keeps a restarted server from meeting its entire client population in the
        /// same instant. With 0 a fleet that dropped together retries together — same second, then
        /// the same longer second, in lockstep for the whole cycle — so a retry that one client
        /// would have handled politely becomes a thundering herd aimed at the machine that just came
        /// back up. For one client it is noise; for ten thousand it is the difference between a
        /// reconnect storm and a queue.
        /// </para>
        /// <para>
        /// The draw is symmetric around the computed wait and <see cref="MaxDelay"/> is applied
        /// after it, so jitter widens the spread without ever lifting a wait above the ceiling the
        /// application asked for.
        /// </para>
        /// </remarks>
        public double Jitter { get; set; }

        /// <summary>
        /// Builds a policy, applying the clamps the retry math relies on: <see cref="MaxAttempts"/>
        /// up to 1, both delays to a positive value (their defaults when nothing usable is given),
        /// <see cref="BackoffMultiplier"/> into [1.0, 10] and <see cref="Jitter"/> into [0, 1].
        /// A NaN in either double is read as "not given", not as a wait of no duration.
        /// </summary>
        /// <param name="enabled">Retry at all? Off unless asked.</param>
        /// <param name="maxAttempts">Attempts per cycle, at least 1.</param>
        /// <param name="initialDelay">First wait; null or non-positive means 1 second.</param>
        /// <param name="maxDelay">Ceiling on any wait; null or non-positive means 30 seconds.</param>
        /// <param name="backoffMultiplier">Growth per attempt, clamped to [1.0, 10].</param>
        /// <param name="jitter">Fraction of each wait to scatter, clamped to [0, 1].</param>
        public ReconnectPolicy(bool enabled = false, int maxAttempts = 5, TimeSpan? initialDelay = null, TimeSpan? maxDelay = null, double backoffMultiplier = 2.0, double jitter = 0.0)
        {
            Enabled = enabled;
            MaxAttempts = maxAttempts < 1 ? 1 : maxAttempts;
            InitialDelay = initialDelay ?? TimeSpan.FromSeconds(1);
            if (InitialDelay <= TimeSpan.Zero)
                InitialDelay = TimeSpan.FromSeconds(1);
            MaxDelay = maxDelay ?? TimeSpan.FromSeconds(30);
            if (MaxDelay <= TimeSpan.Zero)
                MaxDelay = TimeSpan.FromSeconds(30);
            // Math.Clamp hands a NaN straight back, and a NaN is not a small wait: it outruns every
            // comparison the delay math makes ("min" of NaN is NaN, a NaN is never <= 0) and shows up
            // as a retry with no wait at all. A number that cannot mean anything is treated as a
            // number that was not given. Infinities are not special-cased: Math.Clamp already lands
            // them on the ends of the range, which is what "as much as it takes" means here.
            BackoffMultiplier = double.IsNaN(backoffMultiplier) ? 2.0 : Math.Clamp(backoffMultiplier, 1.0, 10.0);
            Jitter = double.IsNaN(jitter) ? 0.0 : Math.Clamp(jitter, 0.0, 1.0);
        }
    }
}
