using DuneNetworking;

namespace DuneNetworkingInfrastructure.Correlation;

/// <summary>Typed outcome of a correlated request.</summary>
/// <typeparam name="TResponse">Expected response packet type.</typeparam>
public readonly record struct CorrelationResult<TResponse>(
    bool IsSuccess,
    TResponse? Response,
    CorrelationFailure Failure,
    SendStatus SendStatus,
    TimeSpan Elapsed)
{
    internal static CorrelationResult<TResponse> Succeeded(in TResponse response, TimeSpan elapsed) =>
        new(true, response, CorrelationFailure.None, SendStatus.Queued, elapsed);

    internal static CorrelationResult<TResponse> Failed(
        CorrelationFailure failure,
        TimeSpan elapsed,
        SendStatus sendStatus = SendStatus.Queued) =>
        new(false, default, failure, sendStatus, elapsed);
}
