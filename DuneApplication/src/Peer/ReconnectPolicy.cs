using System;

namespace DuneApplication.Peer
{
    /// <summary>
    /// Configuration for automatic reconnection with exponential backoff.
    /// </summary>
    /// <remarks>
    /// <para>
    /// When <see cref="Enabled"/>, the client will attempt to reconnect after
    /// disconnection. Delays between attempts increase exponentially (multiplied
    /// by <see cref="BackoffMultiplier"/>) up to <see cref="MaxDelay"/>.
    /// </para>
    /// </remarks>
    public struct ReconnectPolicy
    {
        /// <summary>Gets or sets whether automatic reconnection is enabled.</summary>
        /// <value><c>true</c> to enable automatic reconnection; otherwise <c>false</c>.</value>
        public bool Enabled { get; set; }

        /// <summary>Gets or sets the maximum number of reconnect attempts.</summary>
        /// <value>An integer value representing the retry limit. Defaults to 5, minimum 1.</value>
        public int MaxAttempts { get; set; }

        /// <summary>Gets or sets the initial delay before the first reconnect attempt.</summary>
        /// <value>A <see cref="TimeSpan"/> representing the starting delay. Defaults to 1 second.</value>
        public TimeSpan InitialDelay { get; set; }

        /// <summary>Gets or sets the maximum delay between reconnect attempts.</summary>
        /// <value>A <see cref="TimeSpan"/> representing the delay ceiling. Defaults to 30 seconds.</value>
        public TimeSpan MaxDelay { get; set; }

        /// <summary>Gets or sets the multiplier applied to the delay after each failed attempt.</summary>
        /// <value>A positive double. Each failure multiplies the previous delay by this value (clamped to 0.1–10.0).</value>
        public double BackoffMultiplier { get; set; }

        /// <summary>
        /// Creates a reconnection policy with the specified settings.
        /// </summary>
        /// <param name="enabled">Whether reconnection is enabled.</param>
        /// <param name="maxAttempts">Maximum reconnect attempts (minimum 1).</param>
        /// <param name="initialDelay">Initial delay (defaults to 1 second).</param>
        /// <param name="maxDelay">Maximum delay (defaults to 30 seconds).</param>
        /// <param name="backoffMultiplier">Backoff multiplier (clamped to 0.1–10.0).</param>
        public ReconnectPolicy(bool enabled = false, int maxAttempts = 5, TimeSpan? initialDelay = null, TimeSpan? maxDelay = null, double backoffMultiplier = 2.0)
        {
            Enabled = enabled;
            MaxAttempts = maxAttempts < 1 ? 1 : maxAttempts;
            InitialDelay = initialDelay ?? TimeSpan.FromSeconds(1);
            if (InitialDelay <= TimeSpan.Zero)
                InitialDelay = TimeSpan.FromSeconds(1);
            MaxDelay = maxDelay ?? TimeSpan.FromSeconds(30);
            if (MaxDelay <= TimeSpan.Zero)
                MaxDelay = TimeSpan.FromSeconds(30);
            BackoffMultiplier = Math.Clamp(backoffMultiplier, 0.1, 10.0);
        }
    }
}
