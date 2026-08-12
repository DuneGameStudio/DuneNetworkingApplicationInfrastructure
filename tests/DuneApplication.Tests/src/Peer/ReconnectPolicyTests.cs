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
            // Act - use the parameterized constructor with all default parameter values
            var policy = new ReconnectPolicy(
                enabled: false, maxAttempts: 5, initialDelay: null, maxDelay: null, backoffMultiplier: 2.0);

            // Assert
            Assert.False(policy.Enabled);
            Assert.Equal(5, policy.MaxAttempts);
            Assert.Equal(TimeSpan.FromSeconds(1), policy.InitialDelay);
            Assert.Equal(TimeSpan.FromSeconds(30), policy.MaxDelay);
            Assert.Equal(2.0, policy.BackoffMultiplier);
        }

        [Fact]
        public void Constructor_ClampsMaxAttemptsToMinimum()
        {
            // Act
            var policy = new ReconnectPolicy(maxAttempts: 0);

            // Assert
            Assert.Equal(1, policy.MaxAttempts);
        }

        [Fact]
        public void Constructor_ClampsInitialDelayToDefault()
        {
            // Act
            var policy = new ReconnectPolicy(initialDelay: TimeSpan.Zero);

            // Assert
            Assert.Equal(TimeSpan.FromSeconds(1), policy.InitialDelay);
        }

        [Fact]
        public void Constructor_ClampsMaxDelayToDefault()
        {
            // Act
            var policy = new ReconnectPolicy(maxDelay: TimeSpan.Zero);

            // Assert
            Assert.Equal(TimeSpan.FromSeconds(30), policy.MaxDelay);
        }

        [Fact]
        public void Constructor_ClampsBackoffMultiplierLow()
        {
            // Act
            var policy = new ReconnectPolicy(backoffMultiplier: 0.01);

            // Assert
            Assert.Equal(0.1, policy.BackoffMultiplier);
        }

        [Fact]
        public void Constructor_ClampsBackoffMultiplierHigh()
        {
            // Act
            var policy = new ReconnectPolicy(backoffMultiplier: 100);

            // Assert
            Assert.Equal(10.0, policy.BackoffMultiplier);
        }

        [Fact]
        public void Constructor_ValidValuesPreserved()
        {
            // Arrange
            bool enabled = true;
            int maxAttempts = 10;
            TimeSpan initialDelay = TimeSpan.FromSeconds(2);
            TimeSpan maxDelay = TimeSpan.FromSeconds(60);
            double backoffMultiplier = 3.0;

            // Act
            var policy = new ReconnectPolicy(enabled, maxAttempts, initialDelay, maxDelay, backoffMultiplier);

            // Assert
            Assert.True(policy.Enabled);
            Assert.Equal(maxAttempts, policy.MaxAttempts);
            Assert.Equal(initialDelay, policy.InitialDelay);
            Assert.Equal(maxDelay, policy.MaxDelay);
            Assert.Equal(backoffMultiplier, policy.BackoffMultiplier);
        }
    }
}
