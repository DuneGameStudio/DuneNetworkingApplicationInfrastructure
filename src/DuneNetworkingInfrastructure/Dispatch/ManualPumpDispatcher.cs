namespace DuneNetworkingInfrastructure.Dispatch;

/// <summary>
/// Pull-based zero-allocation dispatcher for game loops and tick-driven applications.
/// I/O threads enqueue work items; the application drains and executes them on its own thread via <see cref="Pump"/>.
/// Synchronized against <see cref="Dispose"/> so rejected items always return <see langword="false"/> cleanly.
/// </summary>
/// <typeparam name="TApp">Application state/context type.</typeparam>
public sealed class ManualPumpDispatcher<TApp> : IPacketDispatcher<TApp>, IDisposable
{
    private const int DefaultInitialCapacity = 256;

    private readonly Lock _lock = new();
    private readonly int _maxQueuedItems;
    private NetworkWorkItem<TApp>[] _buffer;
    private int _head;
    private int _tail;
    private int _count;
    private bool _disposed;

    /// <summary>Initializes a new <see cref="ManualPumpDispatcher{TApp}"/>.</summary>
    /// <param name="maxQueuedItems">Optional upper cap on queued items (0 = unbounded).</param>
    public ManualPumpDispatcher(int maxQueuedItems = 0)
    {
        if (maxQueuedItems < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(maxQueuedItems), maxQueuedItems, "maxQueuedItems cannot be negative.");
        }

        _maxQueuedItems = maxQueuedItems;
        int initialCapacity = maxQueuedItems > 0 ? Math.Min(maxQueuedItems, DefaultInitialCapacity) : DefaultInitialCapacity;
        _buffer = new NetworkWorkItem<TApp>[initialCapacity];
    }

    /// <summary>Gets the number of items waiting in the queue.</summary>
    public int PendingCount => Volatile.Read(ref _count);

    /// <inheritdoc />
    public bool TryEnqueue(NetworkWorkItem<TApp> item)
    {
        using (_lock.EnterScope())
        {
            if (_disposed)
            {
                return false;
            }

            if (_count == _buffer.Length)
            {
                if (_maxQueuedItems > 0 && _buffer.Length >= _maxQueuedItems)
                {
                    return false;
                }

                GrowLocked();
            }

            _buffer[_tail] = item;
            _tail = (_tail + 1) == _buffer.Length ? 0 : _tail + 1;
            Volatile.Write(ref _count, _count + 1);
            return true;
        }
    }

    /// <summary>
    /// Drains and executes up to <paramref name="maxItems"/> queued work items on the calling thread.
    /// Exceptions thrown by user packet handlers propagate directly to the caller while still releasing leases.
    /// </summary>
    public int Pump(int maxItems = int.MaxValue)
    {
        if (maxItems <= 0)
        {
            return 0;
        }

        int processed = 0;
        while (processed < maxItems)
        {
            NetworkWorkItem<TApp> item;
            using (_lock.EnterScope())
            {
                if (_count == 0)
                {
                    break;
                }

                item = _buffer[_head];
                _buffer[_head] = default;
                _head = (_head + 1) == _buffer.Length ? 0 : _head + 1;
                Volatile.Write(ref _count, _count - 1);
            }

            processed++;
            item.Execute();
        }

        return processed;
    }

    /// <summary>Discards all remaining queued items and releases their underlying leases.</summary>
    public void Dispose()
    {
        NetworkWorkItem<TApp>[]? toDiscard = null;
        int discardCount = 0;

        using (_lock.EnterScope())
        {
            _disposed = true;
            if (_count > 0)
            {
                toDiscard = new NetworkWorkItem<TApp>[_count];
                for (int i = 0; i < _count; i++)
                {
                    int idx = (_head + i) % _buffer.Length;
                    toDiscard[i] = _buffer[idx];
                    _buffer[idx] = default;
                }

                discardCount = _count;
                _head = 0;
                _tail = 0;
                Volatile.Write(ref _count, 0);
            }
        }

        if (toDiscard is not null)
        {
            for (int i = 0; i < discardCount; i++)
            {
                toDiscard[i].Discard();
            }
        }
    }

    private void GrowLocked()
    {
        int newCapacity = _buffer.Length >= (int.MaxValue / 2) ? int.MaxValue : _buffer.Length * 2;
        if (_maxQueuedItems > 0 && newCapacity > _maxQueuedItems)
        {
            newCapacity = _maxQueuedItems;
        }

        var grown = new NetworkWorkItem<TApp>[newCapacity];
        if (_head < _tail)
        {
            Array.Copy(_buffer, _head, grown, 0, _count);
        }
        else
        {
            int firstSegment = _buffer.Length - _head;
            Array.Copy(_buffer, _head, grown, 0, firstSegment);
            Array.Copy(_buffer, 0, grown, firstSegment, _tail);
        }

        _buffer = grown;
        _head = 0;
        _tail = _count;
    }
}
