using System;

namespace DuneApplication.RequestResponse.Interfaces
{
    /// <summary>
    /// Marker interface for packets that participate in request/response correlation.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Implementations carry a <see cref="CorrelationId"/> to match requests
    /// with their corresponding responses. Typically combined with <see cref="IPacket"/>
    /// for wire serialization.
    /// </para>
    /// </remarks>
    public interface ICorrelatedPacket
    {
        /// <summary>Gets or sets the unique identifier correlating a request with its response.</summary>
        Guid CorrelationId { get; set; }
    }
}
