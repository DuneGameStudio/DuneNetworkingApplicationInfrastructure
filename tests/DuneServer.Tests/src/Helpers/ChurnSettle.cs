using System;
using System.Collections.Generic;
using System.Threading.Tasks;

namespace DuneTestingHelpers
{
    /// <summary>
    /// Ends a churn loop that has been told to stop, and gathers what it faulted with.
    /// </summary>
    public static class ChurnSettle
    {
        /// <summary>
        /// Waits for one loop to come down after its cancellation token was cancelled, adding every
        /// fault it produced to <paramref name="exceptions"/> except the cancellation it was asked
        /// for. A loop that never came down is added as a timeout, because that is the failure the
        /// test is looking for and a wait that silently gave up would let it pass.
        /// </summary>
        /// <remarks>
        /// Faults are read from the task rather than from the await on purpose: awaiting hands out
        /// only the first exception, while <see cref="Task.Exception"/> carries all of them — and
        /// they must be flattened, because an <see cref="AggregateException"/> with more than one
        /// fault reports <c>InnerException</c> as null, which is how the original one-liner added a
        /// null to the list and named nothing. Naming every fault is the difference between a
        /// failure and a failure with a cause.
        /// </remarks>
        public static async Task WithFaultsCollected(
            Task loop, List<Exception> exceptions, object gate, int seconds = 30)
        {
            try
            {
                await loop.WaitAsync(TimeSpan.FromSeconds(seconds)).ConfigureAwait(false);
            }
            catch
            {
                // Timeout, fault, or the cancellation that ends a churn loop: all three are read
                // back off the task below, which is the only place that can tell them apart.
            }

            if (!loop.IsCompleted)
            {
                lock (gate)
                    exceptions.Add(new TimeoutException(
                        $"the churn loop did not stop within {seconds} s of its cancellation"));
                return;
            }

            var all = loop.Exception;
            if (all == null) return;
            foreach (var inner in all.Flatten().InnerExceptions)
            {
                if (inner is not TaskCanceledException)
                    lock (gate) exceptions.Add(inner);
            }
        }
    }
}
