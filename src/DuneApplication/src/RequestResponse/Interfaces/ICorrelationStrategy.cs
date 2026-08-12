using System;

namespace DuneApplication.RequestResponse.Interfaces
{
    /// <summary>
    /// Strategy for generating and matching correlation IDs.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Allows customization of how requests are correlated with responses.
    /// Default implementation uses sequential <see cref="int"/> values from a wrapping counter.
    /// </para>
    /// </remarks>
    public interface ICorrelationStrategy
    {
        /// <summary>Generates a correlation ID for the given request.</summary>
        /// <param name="request">The request packet.</param>
        /// <returns>A unique correlation identifier.</returns>
        int GenerateCorrelationId(ICorrelatedPacket request);
    }
}
