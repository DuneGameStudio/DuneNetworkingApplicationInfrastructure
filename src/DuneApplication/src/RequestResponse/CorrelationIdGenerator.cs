using System.Threading;

namespace DuneApplication.RequestResponse
{
    /// <summary>
    /// Thread-safe wrapping counter for generating sequential correlation IDs.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Counts from 1 to <see cref="int.MaxValue"/>, then wraps to 1. By the time the counter
    /// wraps (~25 days at 1M req/s), old entries are long-resolved or timed out, so reuse is safe.
    /// </para>
    /// <para>
    /// Skips 0 to reserve it as an invalid/unset sentinel value.
    /// </para>
    /// </remarks>
    public sealed class CorrelationIdGenerator
    {
        private int _current;

        /// <summary>
        /// Gets the next correlation ID. Thread-safe, zero-allocation.
        /// </summary>
        public int GetNext()
        {
            int next = Interlocked.Increment(ref _current);
            if (next <= 0)
            {
                // Overflow: reset counter to 1 so the next call returns 2
                Interlocked.Exchange(ref _current, 1);
                next = 1;
            }
            return next;
        }
    }
}