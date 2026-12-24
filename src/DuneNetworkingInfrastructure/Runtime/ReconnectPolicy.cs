namespace DuneNetworkingInfrastructure;

/// <summary>
/// Hardened exponential-backoff reconnection policy with overflow-safe tick math and optional symmetric jitter.
/// </summary>
public sealed class ReconnectPolicy
{
    /// <summary>Gets or initializes whether automatic reconnect after unexpected disconnects is enabled. Defaults to <see langword="true"/>.</summary>
    public bool Enabled { get; init; } = true;

    /// <summary>Gets or initializes the maximum reconnect attempts (0 = unlimited). Defaults to 5.</summary>
    public int MaxAttempts { get; init; } = 5;

    /// <summary>Gets or initializes the initial reconnect delay. Defaults to 1 second.</summary>
    public TimeSpan InitialDelay { get; init; } = TimeSpan.FromSeconds(1);

    /// <summary>Gets or initializes the maximum backoff cap. Defaults to 30 seconds.</summary>
    public TimeSpan MaxDelay { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>Gets or initializes the backoff multiplier (floored at 1.0; NaN/Infinity normalized). Defaults to 2.0.</summary>
    public double BackoffMultiplier { get; init; } = 2.0;

    /// <summary>Gets or initializes symmetric jitter ratio in [0.0 .. 1.0] (default 0.0 = deterministic).</summary>
    public double Jitter { get; init; }

    /// <summary>
    /// Computes the sanitized delay for zero-based <paramref name="attemptIndex"/>.
    /// </summary>
    /// <param name="attemptIndex">Zero-based retry attempt index.</param>
    /// <param name="unitRandomSample">Optional sample in [0.0, 1.0) for deterministic testing (defaults to <see cref="Random.Shared"/>).</param>
    public TimeSpan ComputeDelay(int attemptIndex, double? unitRandomSample = null)
    {
        int clampedAttempt = attemptIndex < 0 ? 0 : attemptIndex;
        long initialTicks = InitialDelay < TimeSpan.Zero ? 0L : InitialDelay.Ticks;
        long maxTicks = MaxDelay < TimeSpan.Zero ? 0L : MaxDelay.Ticks;
        if (maxTicks < initialTicks)
        {
            maxTicks = initialTicks;
        }

        if (initialTicks == 0L || maxTicks == 0L)
        {
            return TimeSpan.Zero;
        }

        double multiplier = double.IsNaN(BackoffMultiplier) || double.IsInfinity(BackoffMultiplier) || BackoffMultiplier < 1.0
            ? 1.0
            : BackoffMultiplier;

        double scaledTicks;
        if (clampedAttempt == 0 || multiplier == 1.0)
        {
            scaledTicks = initialTicks;
        }
        else
        {
            double factor = Math.Pow(multiplier, clampedAttempt);
            scaledTicks = double.IsInfinity(factor) || double.IsNaN(factor)
                ? maxTicks
                : initialTicks * factor;
        }

        double baseTicks = double.IsInfinity(scaledTicks) || double.IsNaN(scaledTicks) || scaledTicks >= maxTicks
            ? maxTicks
            : scaledTicks;

        double jitter = double.IsNaN(Jitter) || double.IsInfinity(Jitter)
            ? 0.0
            : Math.Clamp(Jitter, 0.0, 1.0);

        if (jitter > 0.0)
        {
            double sample = unitRandomSample ?? Random.Shared.NextDouble();
            sample = double.IsNaN(sample) || double.IsInfinity(sample) ? 0.5 : Math.Clamp(sample, 0.0, 1.0);
            double jitterFactor = 1.0 + (((sample * 2.0) - 1.0) * jitter);
            baseTicks *= jitterFactor;
        }

        if (baseTicks <= 0.0)
        {
            return TimeSpan.Zero;
        }

        if (baseTicks >= maxTicks)
        {
            return TimeSpan.FromTicks(maxTicks);
        }

        return TimeSpan.FromTicks((long)baseTicks);
    }
}
