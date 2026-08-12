using System;
using DuneApplication.RequestResponse.Interfaces;

namespace DuneApplication.RequestResponse
{
    /// <summary>
    /// Default correlation strategy using sequential <see cref="int"/> values for request/response matching.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Generates a new sequential <see cref="int"/> for each request using a wrapping counter
    /// (1 to int.MaxValue, then wraps to 1). Compares correlation IDs for equality when matching responses.
    /// This is the strategy used by <see cref="RequestCorrelator"/> when no custom strategy is provided.
    /// </para>
    /// </remarks>
    public class CorrelationStrategy : ICorrelationStrategy
    {
        private readonly CorrelationIdGenerator _generator = new CorrelationIdGenerator();

        /// <inheritdoc />
        public int GenerateCorrelationId(ICorrelatedPacket request) => _generator.GetNext();
    }
}