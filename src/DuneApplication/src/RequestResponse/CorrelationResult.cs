using System;

namespace DuneApplication.RequestResponse
{
    /// <summary>
    /// Result of a correlated request/response operation.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Immutable struct returned via the callback supplied to
    /// <see cref="IRequestCorrelator.SendRequest{TRequest,TResponse}"/>.
    /// Check <see cref="Success"/> first, then read either <see cref="Response"/>
    /// or <see cref="FailureReason"/> depending on the outcome.
    /// </para>
    /// </remarks>
    /// <typeparam name="T">The expected response packet type.</typeparam>
    public struct CorrelationResult<T> where T : class
    {
        /// <summary>Gets whether the correlation succeeded.</summary>
        /// <value><c>true</c> if a matching response was received; otherwise <c>false</c>.</value>
        public bool Success { get; }

        /// <summary>Gets the response packet, or null if the request failed.</summary>
        /// <value>The response packet on success; <c>null</c> on failure.</value>
        public T? Response { get; }

        /// <summary>Gets the correlation ID for this request.</summary>
        /// <value>The <see cref="Guid"/> used to correlate the request with its response.</value>
        public Guid CorrelationId { get; }

        /// <summary>Gets the time elapsed between sending the request and receiving the result.</summary>
        /// <value>A <see cref="TimeSpan"/> representing the round-trip duration.</value>
        public TimeSpan Elapsed { get; }

        /// <summary>Gets the failure reason, or null if successful.</summary>
        /// <value>A <see cref="CorrelationFailureReason"/> on failure; <c>null</c> on success.</value>
        public CorrelationFailureReason? FailureReason { get; }

        /// <summary>Creates a correlation result with the specified values.</summary>
        /// <param name="success">Whether the correlation succeeded.</param>
        /// <param name="response">The response packet, or null on failure.</param>
        /// <param name="correlationId">The correlation identifier.</param>
        /// <param name="elapsed">The elapsed time since the request was sent.</param>
        /// <param name="failureReason">The reason for failure, or null on success.</param>
        public CorrelationResult(bool success, T? response, Guid correlationId, TimeSpan elapsed, CorrelationFailureReason? failureReason)
        {
            Success = success;
            Response = response;
            CorrelationId = correlationId;
            Elapsed = elapsed;
            FailureReason = failureReason;
        }

        /// <summary>Creates a success result with the given response.</summary>
        /// <param name="response">The response packet.</param>
        /// <param name="correlationId">The correlation identifier.</param>
        /// <param name="elapsed">The elapsed time since the request was sent.</param>
        /// <returns>A <see cref="CorrelationResult{T}"/> indicating success.</returns>
        public static CorrelationResult<T> CreateSuccess(T response, Guid correlationId, TimeSpan elapsed) =>
            new CorrelationResult<T>(true, response, correlationId, elapsed, null);

        /// <summary>Creates a failure result with the given reason.</summary>
        /// <param name="correlationId">The correlation identifier.</param>
        /// <param name="elapsed">The elapsed time since the request was sent.</param>
        /// <param name="reason">The reason the correlation failed.</param>
        /// <returns>A <see cref="CorrelationResult{T}"/> indicating failure.</returns>
        public static CorrelationResult<T> CreateFailure(Guid correlationId, TimeSpan elapsed, CorrelationFailureReason reason) =>
            new CorrelationResult<T>(false, null, correlationId, elapsed, reason);
    }

    /// <summary>
    /// Non-generic factory methods for <see cref="CorrelationResult{Object}"/> used internally by <see cref="RequestCorrelator"/>.
    /// </summary>
    public static class CorrelationResult
    {
        /// <summary>Creates a success result with the given response (object type for internal use).</summary>
        public static CorrelationResult<object> CreateSuccess(object response, Guid correlationId, TimeSpan elapsed) =>
            new CorrelationResult<object>(true, response, correlationId, elapsed, null);

        /// <summary>Creates a failure result with the given reason (object type for internal use).</summary>
        public static CorrelationResult<object> CreateFailure(Guid correlationId, TimeSpan elapsed, CorrelationFailureReason reason) =>
            new CorrelationResult<object>(false, null, correlationId, elapsed, reason);
    }
}