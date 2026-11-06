using System;

namespace DuneApplication.RequestResponse
{
    public struct CorrelationResult<T> where T : class
    {
        public bool Success { get; }

        public T? Response { get; }

        public int CorrelationId { get; }

        public TimeSpan Elapsed { get; }

        public CorrelationFailureReason? FailureReason { get; }

        public CorrelationResult(bool success, T? response, int correlationId, TimeSpan elapsed, CorrelationFailureReason? failureReason)
        {
            Success = success;
            Response = response;
            CorrelationId = correlationId;
            Elapsed = elapsed;
            FailureReason = failureReason;
        }

        public static CorrelationResult<T> CreateSuccess(T response, int correlationId, TimeSpan elapsed) =>
            new CorrelationResult<T>(true, response, correlationId, elapsed, null);

        public static CorrelationResult<T> CreateFailure(int correlationId, TimeSpan elapsed, CorrelationFailureReason reason) =>
            new CorrelationResult<T>(false, null, correlationId, elapsed, reason);
    }
}