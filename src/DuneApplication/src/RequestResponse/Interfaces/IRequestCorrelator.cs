using System;
using System.Collections.Generic;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer.Interfaces;

namespace DuneApplication.RequestResponse.Interfaces
{
    /// <summary>
    /// Consumer-driven request/response correlator — no internal threading.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Matches outgoing requests with incoming responses using correlation IDs.
    /// The consumer drives timeout checking by calling <see cref="ProcessTimeouts"/> periodically.
    /// Call <see cref="OnResponse"/> when a response packet arrives,
    /// and <see cref="OnConnectionLost"/> when the peer disconnects.
    /// </para>
    /// </remarks>
    public interface IRequestCorrelator : IDisposable
    {
        /// <summary>Gets the peer this correlator sends through.</summary>
        IPeer Peer { get; }

        /// <summary>Gets the strategy used to generate and match correlation IDs.</summary>
        ICorrelationStrategy Strategy { get; }

        /// <summary>Gets the number of pending (unresolved) requests. Zero-allocation.</summary>
        int PendingCount { get; }

        /// <summary>Gets a lazy view of pending (unresolved) requests.</summary>
        /// <remarks>
        /// Enumerating materializes <see cref="CorrelationRequest"/> structs on demand.
        /// For count-only checks, prefer <see cref="PendingCount"/>.
        /// </remarks>
        IEnumerable<CorrelationRequest> PendingRequests { get; }

        /// <summary>Raised when a pending request times out.</summary>
        event Action<CorrelationRequest>? OnRequestTimeout;

        /// <summary>Raised when a response is received and matched to a request.</summary>
        event Action<CorrelationRequest>? OnResponseReceived;

        /// <summary>Registers a request/response type pair for correlation.</summary>
        /// <typeparam name="TRequest">The request packet type (must implement <see cref="ICorrelatedPacket"/> and <see cref="IPacket"/>).</typeparam>
        /// <typeparam name="TResponse">The expected response packet type.</typeparam>
        /// <exception cref="ObjectDisposedException">Thrown when the correlator has been disposed.</exception>
        void RegisterCorrelation<TRequest, TResponse>()
            where TRequest : class, ICorrelatedPacket, IPacket
            where TResponse : class, ICorrelatedPacket;

        /// <summary>
        /// Sends a request and registers a callback for the response.
        /// </summary>
        /// <remarks>
        /// <para>
        /// The correlation pair must be registered with <see cref="RegisterCorrelation{TRequest,TResponse}"/>
        /// before calling this method.
        /// </para>
        /// <para>
        /// When <c>ExternalSendCallback</c> is set, the request is routed through the callback
        /// (typically into a pipeline with an ordered, single-flight send queue).
        /// </para>
        /// <para>
        /// <b>Direct-path limitation:</b> When <c>ExternalSendCallback</c> is not set, the request
        /// is serialized and sent directly via <see cref="Peer"/>. Asynchronous send failures
        /// (socket errors, disconnect) are not observed by the correlator — the transport
        /// releases the segment on its own, but the pending request remains until it times out
        /// or <see cref="OnConnectionLost"/> is called. For production use, set
        /// <c>ExternalSendCallback</c> so send failures are handled by a pipeline that can
        /// fail the request promptly rather than waiting for the timeout.
        /// </para>
        /// </remarks>
        /// <typeparam name="TRequest">The request packet type.</typeparam>
        /// <typeparam name="TResponse">The expected response packet type.</typeparam>
        /// <param name="request">The request to send.</param>
        /// <param name="timeout">Maximum time to wait for a response.</param>
        /// <param name="onResponse">Callback invoked when the response arrives or the request fails.</param>
        /// <returns>A <see cref="CorrelationRequest"/> tracking the pending state.</returns>
        /// <exception cref="ObjectDisposedException">Thrown when the correlator has been disposed.</exception>
        /// <exception cref="ArgumentNullException">Thrown when <paramref name="request"/> or <paramref name="onResponse"/> is null.</exception>
        /// <exception cref="ArgumentOutOfRangeException">Thrown when <paramref name="timeout"/> is zero or negative.</exception>
        /// <exception cref="InvalidOperationException">Thrown when the correlation pair is not registered.</exception>
        CorrelationRequest SendRequest<TRequest, TResponse>(TRequest request, TimeSpan timeout, Action<CorrelationResult<TResponse>> onResponse)
            where TRequest : class, ICorrelatedPacket, IPacket
            where TResponse : class, ICorrelatedPacket;

        /// <summary>Cancels a specific pending request by correlation ID.</summary>
        /// <param name="correlationId">The ID of the request to cancel.</param>
        /// <returns>true if the request was found and cancelled; otherwise false.</returns>
        /// <exception cref="ObjectDisposedException">Thrown when the correlator has been disposed.</exception>
        bool CancelRequest(int correlationId);

        /// <summary>Cancels all pending requests, invoking each callback with <see cref="CorrelationFailureReason.Cancelled"/>.</summary>
        /// <exception cref="ObjectDisposedException">Thrown when the correlator has been disposed.</exception>
        void ClearPendingRequests();

        /// <summary>
        /// Call when a response packet arrives — matches and invokes the appropriate callback.
        /// </summary>
        /// <remarks>
        /// <para>
        /// If the response type doesn't match the expected type, the callback is invoked with
        /// <see cref="CorrelationFailureReason.Mismatch"/>. If no pending request matches the
        /// correlation ID, this method does nothing.
        /// </para>
        /// </remarks>
        /// <param name="response">The received response packet.</param>
        /// <exception cref="ObjectDisposedException">Thrown when the correlator has been disposed.</exception>
        /// <exception cref="ArgumentNullException">Thrown when <paramref name="response"/> is null.</exception>
        void OnResponse(ICorrelatedPacket response);

        /// <summary>Call when the peer connection is lost — fails all pending requests with <see cref="CorrelationFailureReason.ConnectionLost"/>.</summary>
        /// <exception cref="ObjectDisposedException">Thrown when the correlator has been disposed.</exception>
        void OnConnectionLost();

        /// <summary>
        /// Call periodically with the current time — checks and fires timeout callbacks.
        /// </summary>
        /// <remarks>
        /// <para>
        /// Requests whose deadline is at or before <paramref name="now"/> are removed and their
        /// callbacks invoked with <see cref="CorrelationFailureReason.Timeout"/>.
        /// </para>
        /// </remarks>
        /// <param name="now">The current timestamp to compare against deadlines.</param>
        /// <exception cref="ObjectDisposedException">Thrown when the correlator has been disposed.</exception>
        void ProcessTimeouts(DateTimeOffset now);
    }
}
