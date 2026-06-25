using System;
using DuneApplication.RequestResponse.Interfaces;

namespace DuneApplication.RequestResponse
{
    /// <summary>
    /// Default correlation strategy using <see cref="Guid"/> for request/response matching.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Generates a new <see cref="Guid"/> for each request and compares correlation IDs
    /// for equality when matching responses. This is the strategy used by <see cref="RequestCorrelator"/>
    /// when no custom strategy is provided.
    /// </para>
    /// </remarks>
    public class CorrelationStrategy : ICorrelationStrategy
    {
        /// <inheritdoc />
        public Guid GenerateCorrelationId(ICorrelatedPacket request) => Guid.NewGuid();

        /// <inheritdoc />
        public bool Matches(ICorrelatedPacket request, ICorrelatedPacket response) =>
            request.CorrelationId == response.CorrelationId;
    }
}