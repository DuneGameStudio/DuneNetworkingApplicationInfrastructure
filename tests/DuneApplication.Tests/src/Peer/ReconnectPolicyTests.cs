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

        [Fact]
        public void Constructor_ClampsBackoffMultiplierLow()
        {
            var policy = new ReconnectPolicy(backoffMultiplier: 0.01);

            Assert.Equal(0.1, policy.BackoffMultiplier);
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

            var policy = new ReconnectPolicy(enabled, maxAttempts, initialDelay, maxDelay, backoffMultiplier);

            Assert.True(policy.Enabled);
            Assert.Equal(maxAttempts, policy.MaxAttempts);
            Assert.Equal(initialDelay, policy.InitialDelay);
            Assert.Equal(maxDelay, policy.MaxDelay);
            Assert.Equal(backoffMultiplier, policy.BackoffMultiplier);
        }
    }
}
