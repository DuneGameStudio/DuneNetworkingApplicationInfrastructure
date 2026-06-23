using System;

namespace DuneApplication.RequestResponse
{
    public struct CorrelationResult<T> where T : class
    {
        public bool Success { get; }
        public T? Response { get; }
        public Guid CorrelationId { get; }
        public TimeSpan Elapsed { get; }
        public string? FailureReason { get; }

        public CorrelationResult(bool success, T? response, Guid correlationId, TimeSpan elapsed, string? failureReason)
        {
            Success = success;
            Response = response;
            CorrelationId = correlationId;
            Elapsed = elapsed;
            FailureReason = failureReason;
        }

        public static CorrelationResult<T> CreateSuccess(T response, Guid correlationId, TimeSpan elapsed) =>
            new CorrelationResult<T>(true, response, correlationId, elapsed, null);

        public static CorrelationResult<T> CreateFailure(Guid correlationId, TimeSpan elapsed, string failureReason) =>
            new CorrelationResult<T>(false, null, correlationId, elapsed, failureReason);
    }
}
