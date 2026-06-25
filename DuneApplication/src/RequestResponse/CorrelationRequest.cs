using System;
using DuneApplication.RequestResponse.Interfaces;

namespace DuneApplication.RequestResponse
{
    /// <summary>
    /// Snapshot of a correlated request/response state.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Immutable record tracking the lifecycle of a single correlated exchange.
    /// Used by event callbacks and the <see cref="IRequestCorrelator.PendingRequests"/> property.
    /// </para>
    /// </remarks>
    public struct CorrelationRequest
    {
        /// <summary>Gets the correlation ID for this request.</summary>
        public Guid CorrelationId { get; }

        /// <summary>Gets the original request packet.</summary>
        public ICorrelatedPacket Request { get; }

        /// <summary>Gets the response packet, or null if not yet received.</summary>
        public ICorrelatedPacket? Response { get; }

        /// <summary>Gets whether the correlation has completed (success or failure).</summary>
        public bool IsCompleted { get; }

        /// <summary>Gets the time at which the request was sent.</summary>
        public DateTime SentAt { get; }

        /// <summary>Gets the time the request has been pending.</summary>
        public TimeSpan PendingTime { get; }

        /// <summary>Creates a new correlation request snapshot.</summary>
        public CorrelationRequest(Guid correlationId, ICorrelatedPacket request, ICorrelatedPacket? response, bool isCompleted, DateTime sentAt, TimeSpan pendingTime)
        {
            CorrelationId = correlationId;
            Request = request;
            Response = response;
            IsCompleted = isCompleted;
            SentAt = sentAt;
            PendingTime = pendingTime;
        }
    }
}
