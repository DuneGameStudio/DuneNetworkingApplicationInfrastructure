using System;
using DuneApplication.Peer;
using Xunit;

namespace DuneApplication.Tests.Peer
{
    public class ReconnectPolicyTests
    {
        [Fact]
        public void ParameterizedConstructor_DefaultArgs_SetsMeaningfulDefaults()
        {
            var policy = new ReconnectPolicy(
                enabled: false, maxAttempts: 5, initialDelay: null, maxDelay: null, backoffMultiplier: 2.0);

            Assert.False(policy.Enabled);
            Assert.Equal(5, policy.MaxAttempts);
            Assert.Equal(TimeSpan.FromSeconds(1), policy.InitialDelay);
            Assert.Equal(TimeSpan.FromSeconds(30), policy.MaxDelay);
            Assert.Equal(2.0, policy.BackoffMultiplier);
        }

        [Fact]
        public void Constructor_ClampsMaxAttemptsToMinimum()
        {
            var policy = new ReconnectPolicy(maxAttempts: 0);

            Assert.Equal(1, policy.MaxAttempts);
        }

        [Fact]
        public void Constructor_ClampsInitialDelayToDefault()
        {
            var policy = new ReconnectPolicy(initialDelay: TimeSpan.Zero);

            Assert.Equal(TimeSpan.FromSeconds(1), policy.InitialDelay);
        }

        [Fact]
        public void Constructor_ClampsMaxDelayToDefault()
        {
            var policy = new ReconnectPolicy(maxDelay: TimeSpan.Zero);

            Assert.Equal(TimeSpan.FromSeconds(30), policy.MaxDelay);
        }

        /// <summary>
        /// The floor on the multiplier is 1.0, not something below it: a multiplier under 1 makes the
        /// waits SHRINK with every attempt, which is not what the field's name means anywhere else,
        /// and it never delivered what it looked like either — after enough attempts the product fell
        /// below what a timer can be armed with and the retries ran back to back, which is the
        /// hammering the policy exists to stop. Flat is 1.0; shorter is a smaller InitialDelay.
        /// </summary>
        [Fact]
        public void Constructor_ClampsBackoffMultiplierLow()
        {
            var policy = new ReconnectPolicy(backoffMultiplier: 0.01);

            Assert.Equal(1.0, policy.BackoffMultiplier);
        }

        /// <summary>
        /// Math.Clamp hands a NaN straight back, and a NaN is the one value that survives every
        /// comparison the delay math makes: "min(NaN, ceiling)" is NaN, "NaN &lt;= 0" is false, and what
        /// reaches the timer is a retry with no wait at all. A number that cannot mean anything is
        /// treated as a number that was not given.
        /// </summary>
        [Fact]
        public void Constructor_NaNBackoffMultiplier_UsesTheDefault()
        {
            var policy = new ReconnectPolicy(backoffMultiplier: double.NaN);

            Assert.Equal(2.0, policy.BackoffMultiplier);
        }

        [Fact]
        public void Constructor_InfiniteBackoffMultiplier_LandsOnTheEndOfTheRange()
        {
            Assert.Equal(10.0, new ReconnectPolicy(backoffMultiplier: double.PositiveInfinity).BackoffMultiplier);
            Assert.Equal(1.0, new ReconnectPolicy(backoffMultiplier: double.NegativeInfinity).BackoffMultiplier);
        }

        [Fact]
        public void Constructor_JitterDefaultsToNoScatter()
        {
            Assert.Equal(0.0, new ReconnectPolicy().Jitter);
        }

        [Fact]
        public void Constructor_ClampsJitterToItsRange()
        {
            Assert.Equal(0.0, new ReconnectPolicy(jitter: -3.0).Jitter);
            Assert.Equal(1.0, new ReconnectPolicy(jitter: 4.0).Jitter);
            Assert.Equal(0.25, new ReconnectPolicy(jitter: 0.25).Jitter);
        }

        [Fact]
        public void Constructor_NaNJitter_ScattersNothing()
        {
            var policy = new ReconnectPolicy(jitter: double.NaN);

            Assert.Equal(0.0, policy.Jitter);
        }

        [Fact]
        public void Constructor_ClampsBackoffMultiplierHigh()
        {
            var policy = new ReconnectPolicy(backoffMultiplier: 100);

            Assert.Equal(10.0, policy.BackoffMultiplier);
        }

        [Fact]
        public void Constructor_ValidValuesPreserved()
        {
            bool enabled = true;
            int maxAttempts = 10;
            TimeSpan initialDelay = TimeSpan.FromSeconds(2);
            TimeSpan maxDelay = TimeSpan.FromSeconds(60);
            double backoffMultiplier = 3.0;
            double jitter = 0.4;

            var policy = new ReconnectPolicy(enabled, maxAttempts, initialDelay, maxDelay, backoffMultiplier, jitter);

            Assert.True(policy.Enabled);
            Assert.Equal(maxAttempts, policy.MaxAttempts);
            Assert.Equal(initialDelay, policy.InitialDelay);
            Assert.Equal(maxDelay, policy.MaxDelay);
            Assert.Equal(backoffMultiplier, policy.BackoffMultiplier);
            Assert.Equal(jitter, policy.Jitter);
        }
    }
}
