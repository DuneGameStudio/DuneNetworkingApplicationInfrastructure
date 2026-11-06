using System;

namespace DuneApplication.Peer
{
    public struct ReconnectPolicy
    {
        public bool Enabled { get; set; }

        public int MaxAttempts { get; set; }

        public TimeSpan InitialDelay { get; set; }

        public TimeSpan MaxDelay { get; set; }

        public double BackoffMultiplier { get; set; }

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
