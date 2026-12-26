using System.Diagnostics;
using System.Threading.Tasks.Sources;
using DuneNetworkingUDP;

namespace DuneNetworkingInfrastructure.Correlation;

internal abstract class PendingRequestEntry
{
    private const int StatePending = 0;
    private const int StateClaimed = 1;

    private int _state;

    internal int RequestId { get; set; }

    internal long StartTicks { get; set; }

    internal long DeadlineTicks { get; set; }

    internal RequestCorrelator? Correlator { get; set; }

    internal bool IsPending => Volatile.Read(ref _state) == StatePending;

    protected void ResetState() => Volatile.Write(ref _state, StatePending);

    protected bool TryClaim() => Interlocked.CompareExchange(ref _state, StateClaimed, StatePending) == StatePending;

    internal abstract void Fail(CorrelationFailure failure, UdpSendStatus sendStatus = UdpSendStatus.Sent);

    protected TimeSpan ComputeElapsed()
    {
        long delta = Stopwatch.GetTimestamp() - StartTicks;
        return delta <= 0 ? TimeSpan.Zero : Stopwatch.GetElapsedTime(StartTicks);
    }
}

internal sealed class PendingRequestNode<TResponse> : PendingRequestEntry, IValueTaskSource<CorrelationResult<TResponse>>
{
    private const int MaxPooledNodes = 256;
    private static readonly Lock s_poolLock = new();
    private static readonly PendingRequestNode<TResponse>?[] s_pool = new PendingRequestNode<TResponse>?[MaxPooledNodes];
    private static int s_poolTop;

    private ManualResetValueTaskSourceCore<CorrelationResult<TResponse>> _core = new()
    {
        RunContinuationsAsynchronously = true,
    };

    private CancellationTokenRegistration _ctr;
    private bool _hasCancellation;

    private PendingRequestNode()
    {
    }

    internal static PendingRequestNode<TResponse> Rent(
        RequestCorrelator correlator,
        int requestId,
        long startTicks,
        long deadlineTicks)
    {
        PendingRequestNode<TResponse>? node = null;
        using (s_poolLock.EnterScope())
        {
            if (s_poolTop > 0)
            {
                node = s_pool[--s_poolTop];
                s_pool[s_poolTop] = null;
            }
        }

        node ??= new PendingRequestNode<TResponse>();
        node.Correlator = correlator;
        node.RequestId = requestId;
        node.StartTicks = startTicks;
        node.DeadlineTicks = deadlineTicks;
        node._hasCancellation = false;
        node._ctr = default;
        node.ResetState();
        return node;
    }

    internal short Version => _core.Version;

    internal void AttachCancellation(CancellationToken cancellationToken)
    {
        if (!cancellationToken.CanBeCanceled || !IsPending)
        {
            return;
        }

        _hasCancellation = true;
        _ctr = cancellationToken.Register(static state => ((PendingRequestNode<TResponse>)state!).OnCancelled(), this);
    }

    internal void CleanupCancellation()
    {
        if (_hasCancellation)
        {
            _ctr.Unregister();
            _ctr = default;
            _hasCancellation = false;
        }

        Correlator = null;
    }

    internal bool TryComplete(in TResponse response)
    {
        if (!TryClaim())
        {
            return false;
        }

        _core.SetResult(CorrelationResult<TResponse>.Succeeded(in response, ComputeElapsed()));
        return true;
    }

    internal override void Fail(CorrelationFailure failure, UdpSendStatus sendStatus = UdpSendStatus.Sent)
    {
        if (!TryClaim())
        {
            return;
        }

        _core.SetResult(CorrelationResult<TResponse>.Failed(failure, ComputeElapsed(), sendStatus));
    }

    public CorrelationResult<TResponse> GetResult(short token)
    {
        CorrelationResult<TResponse> result = _core.GetResult(token);

        bool canPool = !_hasCancellation || _ctr.Unregister();
        _ctr = default;
        _hasCancellation = false;
        Correlator = null;

        if (canPool)
        {
            _core.Reset();
            using (s_poolLock.EnterScope())
            {
                if (s_poolTop < MaxPooledNodes)
                {
                    s_pool[s_poolTop++] = this;
                }
            }
        }

        return result;
    }

    public ValueTaskSourceStatus GetStatus(short token) => _core.GetStatus(token);

    public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
        _core.OnCompleted(continuation, state, token, flags);

    private void OnCancelled()
    {
        RequestCorrelator? correlator = Correlator;
        int requestId = RequestId;
        if (TryClaim())
        {
            correlator?.RemoveEntry(requestId, this);
            _core.SetResult(CorrelationResult<TResponse>.Failed(CorrelationFailure.Cancelled, ComputeElapsed()));
        }
    }
}

internal sealed class CallbackPendingRequestNode<TResponse> : PendingRequestEntry
{
    private readonly Action<CorrelationResult<TResponse>> _callback;

    internal CallbackPendingRequestNode(
        RequestCorrelator correlator,
        int requestId,
        long startTicks,
        long deadlineTicks,
        Action<CorrelationResult<TResponse>> callback)
    {
        Correlator = correlator;
        RequestId = requestId;
        StartTicks = startTicks;
        DeadlineTicks = deadlineTicks;
        _callback = callback;
        ResetState();
    }

    internal bool TryComplete(in TResponse response)
    {
        if (!TryClaim())
        {
            return false;
        }

        Correlator = null;
        _callback(CorrelationResult<TResponse>.Succeeded(in response, ComputeElapsed()));
        return true;
    }

    internal override void Fail(CorrelationFailure failure, UdpSendStatus sendStatus = UdpSendStatus.Sent)
    {
        if (!TryClaim())
        {
            return;
        }

        Correlator = null;
        _callback(CorrelationResult<TResponse>.Failed(failure, ComputeElapsed(), sendStatus));
    }
}
