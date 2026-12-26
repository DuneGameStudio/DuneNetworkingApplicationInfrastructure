using System.Diagnostics;
using System.Numerics;
using DuneNetworking;

namespace DuneNetworkingInfrastructure.Correlation;

internal sealed class RequestCorrelator
{
    internal const int ReplyBit = int.MinValue;
    internal const int IdMask = 0x7FFF_FFFF;

    private readonly Lock _lock = new();
    private readonly PendingRequestEntry?[] _table;
    private readonly int _tableMask;
    private readonly int _maxPending;
    private int _pendingCount;
    private int _nextId;
    private bool _closed;

    internal RequestCorrelator(int maxPending)
    {
        _maxPending = Math.Clamp(maxPending, 1, 1_048_576);
        int capacity = (int)BitOperations.RoundUpToPowerOf2((uint)Math.Max(8L, (long)_maxPending * 2L));
        _table = new PendingRequestEntry?[capacity];
        _tableMask = capacity - 1;
    }

    internal int PendingCount => Volatile.Read(ref _pendingCount);

    internal bool TryRegisterValueTask<TResponse>(
        TimeSpan timeout,
        out int requestId,
        out PendingRequestNode<TResponse>? node,
        out CorrelationFailure failure)
    {
        long now = Stopwatch.GetTimestamp();
        long deadline = ComputeDeadlineTicks(now, timeout);

        using (_lock.EnterScope())
        {
            if (_closed)
            {
                requestId = 0;
                node = null;
                failure = CorrelationFailure.ConnectionLost;
                return false;
            }

            if (_pendingCount >= _maxPending)
            {
                requestId = 0;
                node = null;
                failure = CorrelationFailure.QueueFull;
                return false;
            }

            requestId = NextRequestIdLocked();
            node = PendingRequestNode<TResponse>.Rent(this, requestId, now, deadline);
            InsertLocked(node);
            failure = CorrelationFailure.None;
            return true;
        }
    }

    internal bool TryRegisterCallback<TResponse>(
        TimeSpan timeout,
        Action<CorrelationResult<TResponse>> callback,
        out int requestId,
        out CallbackPendingRequestNode<TResponse>? node,
        out CorrelationFailure failure)
    {
        long now = Stopwatch.GetTimestamp();
        long deadline = ComputeDeadlineTicks(now, timeout);

        using (_lock.EnterScope())
        {
            if (_closed)
            {
                requestId = 0;
                node = null;
                failure = CorrelationFailure.ConnectionLost;
                return false;
            }

            if (_pendingCount >= _maxPending)
            {
                requestId = 0;
                node = null;
                failure = CorrelationFailure.QueueFull;
                return false;
            }

            requestId = NextRequestIdLocked();
            node = new CallbackPendingRequestNode<TResponse>(this, requestId, now, deadline, callback);
            InsertLocked(node);
            failure = CorrelationFailure.None;
            return true;
        }
    }

    internal bool RemoveEntry(int requestId, PendingRequestEntry expectedEntry)
    {
        using (_lock.EnterScope())
        {
            int idx = FindIndexLocked(requestId);
            if (idx >= 0 && ReferenceEquals(_table[idx], expectedEntry))
            {
                DeleteAtIndexLocked(idx);
                return true;
            }

            return false;
        }
    }

    internal void FailRegistration(int requestId, PendingRequestEntry entry, CorrelationFailure failure, SendStatus sendStatus)
    {
        RemoveEntry(requestId, entry);
        entry.Fail(failure, sendStatus);
    }

    internal bool TryCompleteResponse<TResponse>(int requestId, in TResponse response)
    {
        PendingRequestEntry? entry;
        using (_lock.EnterScope())
        {
            int idx = FindIndexLocked(requestId);
            if (idx < 0)
            {
                return false;
            }

            entry = _table[idx];
            DeleteAtIndexLocked(idx);
        }

        if (entry is PendingRequestNode<TResponse> vtNode)
        {
            vtNode.TryComplete(in response);
        }
        else if (entry is CallbackPendingRequestNode<TResponse> cbNode)
        {
            cbNode.TryComplete(in response);
        }
        else
        {
            entry!.Fail(CorrelationFailure.TypeMismatch);
        }

        return true;
    }

    internal void SweepExpired(long nowTicks)
    {
        if (Volatile.Read(ref _pendingCount) == 0)
        {
            return;
        }

        // Collect expired entries outside _lock before firing callbacks/continuations.
        List<PendingRequestEntry>? expired = null;
        using (_lock.EnterScope())
        {
            if (_pendingCount == 0)
            {
                return;
            }

            int i = 0;
            while (i < _table.Length)
            {
                PendingRequestEntry? entry = _table[i];
                if (entry is not null && entry.DeadlineTicks != long.MaxValue && nowTicks - entry.DeadlineTicks >= 0)
                {
                    expired ??= [];
                    expired.Add(entry);
                    DeleteAtIndexLocked(i);
                    continue;
                }

                i++;
            }
        }

        if (expired is not null)
        {
            List<Exception>? exceptions = null;
            for (int i = 0; i < expired.Count; i++)
            {
                try
                {
                    expired[i].Fail(CorrelationFailure.TimedOut);
                }
                catch (Exception ex)
                {
                    exceptions ??= [];
                    exceptions.Add(ex);
                }
            }

            ThrowIfAny(exceptions);
        }
    }

    internal void FailAll(CorrelationFailure failure)
    {
        List<PendingRequestEntry>? toFail = null;
        using (_lock.EnterScope())
        {
            _closed = true;
            if (_pendingCount > 0)
            {
                toFail = new List<PendingRequestEntry>(_pendingCount);
                for (int i = 0; i < _table.Length; i++)
                {
                    PendingRequestEntry? entry = _table[i];
                    if (entry is not null)
                    {
                        toFail.Add(entry);
                        _table[i] = null;
                    }
                }

                Volatile.Write(ref _pendingCount, 0);
            }
        }

        if (toFail is not null)
        {
            List<Exception>? exceptions = null;
            for (int i = 0; i < toFail.Count; i++)
            {
                try
                {
                    toFail[i].Fail(failure);
                }
                catch (Exception ex)
                {
                    exceptions ??= [];
                    exceptions.Add(ex);
                }
            }

            ThrowIfAny(exceptions);
        }
    }

    private int NextRequestIdLocked()
    {
        while (true)
        {
            int id = ++_nextId & IdMask;
            if (id != 0 && FindIndexLocked(id) < 0)
            {
                return id;
            }
        }
    }

    private void InsertLocked(PendingRequestEntry entry)
    {
        int idx = entry.RequestId & _tableMask;
        while (_table[idx] is not null)
        {
            idx = (idx + 1) & _tableMask;
        }

        _table[idx] = entry;
        Volatile.Write(ref _pendingCount, _pendingCount + 1);
    }

    private int FindIndexLocked(int requestId)
    {
        int idx = requestId & _tableMask;
        while (true)
        {
            PendingRequestEntry? current = _table[idx];
            if (current is null)
            {
                return -1;
            }

            if (current.RequestId == requestId)
            {
                return idx;
            }

            idx = (idx + 1) & _tableMask;
        }
    }

    private void DeleteAtIndexLocked(int hole)
    {
        _table[hole] = null;
        Volatile.Write(ref _pendingCount, _pendingCount - 1);

        // Backward-shift deletion preserves open-addressing probe chains with zero tombstones.
        int curr = (hole + 1) & _tableMask;
        while (_table[curr] is PendingRequestEntry entry)
        {
            int ideal = entry.RequestId & _tableMask;
            if (((curr - ideal) & _tableMask) >= ((curr - hole) & _tableMask))
            {
                _table[hole] = entry;
                _table[curr] = null;
                hole = curr;
            }

            curr = (curr + 1) & _tableMask;
        }
    }

    private static void ThrowIfAny(List<Exception>? exceptions)
    {
        if (exceptions is null)
        {
            return;
        }

        if (exceptions.Count == 1)
        {
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(exceptions[0]);
        }

        throw new AggregateException(exceptions);
    }

    private static long ComputeDeadlineTicks(long nowTicks, TimeSpan timeout)
    {
        if (timeout == Timeout.InfiniteTimeSpan)
        {
            return long.MaxValue;
        }

        if (timeout < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(timeout), timeout, "Timeout must be non-negative or Timeout.InfiniteTimeSpan.");
        }

        if (timeout == TimeSpan.Zero)
        {
            return nowTicks;
        }

        double ticks = timeout.TotalSeconds * Stopwatch.Frequency;
        long delta = ticks >= long.MaxValue / 2.0 ? long.MaxValue / 2 : (long)ticks;
        return delta >= long.MaxValue - nowTicks ? long.MaxValue - 1 : nowTicks + delta;
    }
}
