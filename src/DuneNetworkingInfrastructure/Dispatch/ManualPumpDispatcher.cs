using System.Collections.Concurrent;

namespace DuneNetworkingInfrastructure.Dispatch;

/// <summary>
/// Lock-free pull-based dispatcher for game loops and tick-driven applications.
/// I/O threads enqueue work items; the application drains and executes them on its own thread via <see cref="Pump"/>.
/// </summary>
/// <typeparam name="TApp">Application state/context type.</typeparam>
public sealed class ManualPumpDispatcher<TApp> : IPacketDispatcher<TApp>, IDisposable
{
    private readonly ConcurrentQueue<NetworkWorkItem<TApp>> _queue = new();
    private readonly int _maxQueuedItems;
    private int _queuedCount;
    private int _disposed;

    /// <summary>Initializes a new <see cref="ManualPumpDispatcher{TApp}"/>.</summary>
    /// <param name="maxQueuedItems">Optional upper cap on queued items (0 = unbounded).</param>
    public ManualPumpDispatcher(int maxQueuedItems = 0)
    {
        if (maxQueuedItems < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(maxQueuedItems), maxQueuedItems, "maxQueuedItems cannot be negative.");
        }

        _maxQueuedItems = maxQueuedItems;
    }

    /// <summary>Gets the approximate number of items waiting in the queue.</summary>
    public int PendingCount => Volatile.Read(ref _queuedCount);

    /// <inheritdoc />
    public bool TryEnqueue(NetworkWorkItem<TApp> item)
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            return false;
        }

        if (_maxQueuedItems > 0)
        {
            int count = Interlocked.Increment(ref _queuedCount);
            if (count > _maxQueuedItems)
            {
                Interlocked.Decrement(ref _queuedCount);
                return false;
            }
        }
        else
        {
            Interlocked.Increment(ref _queuedCount);
        }

        _queue.Enqueue(item);

        if (Volatile.Read(ref _disposed) != 0)
        {
            DiscardAll();
        }

        return true;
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
        while (processed < maxItems && _queue.TryDequeue(out NetworkWorkItem<TApp> item))
        {
            Interlocked.Decrement(ref _queuedCount);
            processed++;
            item.Execute();
        }

        return processed;
    }

    /// <summary>Discards all remaining queued items and releases their underlying leases.</summary>
    public void Dispose()
    {
        Interlocked.Exchange(ref _disposed, 1);
        DiscardAll();
    }

    private void DiscardAll()
    {
        while (_queue.TryDequeue(out NetworkWorkItem<TApp> item))
        {
            Interlocked.Decrement(ref _queuedCount);
            item.Discard();
        }
    }
}
