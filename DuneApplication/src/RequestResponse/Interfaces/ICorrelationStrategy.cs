using System;

namespace DuneApplication.RequestResponse.Interfaces
{
    /// <summary>
    /// Strategy for generating and matching correlation IDs.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Allows customization of how requests are correlated with responses.
    /// Default implementation uses <see cref="Guid"/>.
    /// </para>
    /// </remarks>
    public interface ICorrelationStrategy
    {
        /// <summary>Generates a correlation ID for the given request.</summary>
        /// <param name="request">The request packet.</param>
        /// <returns>A unique correlation identifier.</returns>
        Guid GenerateCorrelationId(ICorrelatedPacket request);

        /// <summary>Checks if a response matches a request by correlation ID.</summary>
        /// <param name="request">The original request.</param>
        /// <param name="response">The received response.</param>
        /// <returns>true if the correlation IDs match; otherwise false.</returns>
        bool Matches(ICorrelatedPacket request, ICorrelatedPacket response);
    }
}
