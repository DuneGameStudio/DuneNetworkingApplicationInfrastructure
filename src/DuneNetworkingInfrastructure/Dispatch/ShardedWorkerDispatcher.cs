using DuneNetworking;
using DuneNetworkingInfrastructure.Peers;

namespace DuneNetworkingInfrastructure.Dispatch;

/// <summary>
/// Multi-core sharded worker dispatcher that pins each peer's <c>Connected -&gt; Packet* -&gt; Disconnected</c>
/// events sequentially to a dedicated worker thread (<c>SlotIndex % workerCount</c>) off the I/O ThreadPool.
/// Backed by per-shard circular queues and <see cref="AutoResetEvent"/> for zero steady-state heap allocations.
/// </summary>
/// <typeparam name="TApp">Application state/context type.</typeparam>
public sealed class ShardedWorkerDispatcher<TApp> : IPacketDispatcher<TApp>, IAsyncDisposable, IDisposable
{
    private readonly WorkerShard[] _shards;
    private readonly Action<DunePeer<TApp>, ushort, Exception>? _onHandlerException;
    private readonly HandlerExceptionPolicy _exceptionPolicy;
    private readonly bool _drainOnDispose;
    private int _disposed;

    /// <summary>
    /// Initializes and starts <paramref name="workerCount"/> sharded worker threads.
    /// </summary>
    /// <param name="workerCount">Number of worker shards (defaults to <see cref="Environment.ProcessorCount"/>).</param>
    /// <param name="capacityPerWorker">Optional bounded queue capacity per shard (0 = auto-growing unbounded).</param>
    /// <param name="onHandlerException">Optional callback invoked when a packet handler throws an unhandled exception.</param>
    /// <param name="exceptionPolicy">Policy applied after reporting an unhandled handler exception.</param>
    /// <param name="drainOnDispose">If <see langword="true"/>, executes queued items during disposal; otherwise discards them.</param>
    /// <param name="spinIterations">
    /// Optional number of lightweight spin-wait iterations before parking a worker thread on <see cref="AutoResetEvent"/>
    /// (defaults to <c>0</c> = immediate park). Raising this (e.g. <c>256–2048</c>) reduces idle-to-active wake latency on LAN/loopback
    /// at the cost of higher idle CPU usage while preserving strict per-peer FIFO order.
    /// </param>
    public ShardedWorkerDispatcher(
        int? workerCount = null,
        int capacityPerWorker = 0,
        Action<DunePeer<TApp>, ushort, Exception>? onHandlerException = null,
        HandlerExceptionPolicy exceptionPolicy = HandlerExceptionPolicy.Continue,
        bool drainOnDispose = false,
        int spinIterations = 0)
    {
        int count = workerCount ?? Environment.ProcessorCount;
        if (count < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(workerCount), count, "workerCount must be at least 1.");
        }

        if (capacityPerWorker < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(capacityPerWorker), capacityPerWorker, "capacityPerWorker cannot be negative.");
        }

        if (spinIterations < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(spinIterations), spinIterations, "spinIterations cannot be negative.");
        }

        _onHandlerException = onHandlerException;
        _exceptionPolicy = exceptionPolicy;
        _drainOnDispose = drainOnDispose;

        _shards = new WorkerShard[count];
        for (int i = 0; i < count; i++)
        {
            var shard = new WorkerShard(this, i, capacityPerWorker, spinIterations);
            _shards[i] = shard;
            shard.Start();
        }
    }

    /// <summary>Gets the number of worker shards.</summary>
    public int WorkerCount => _shards.Length;

    /// <summary>Returns <see langword="true"/> if the current thread is one of this dispatcher's worker threads.</summary>
    public bool IsCurrentThreadWorker
    {
        get
        {
            int currentId = Environment.CurrentManagedThreadId;
            for (int i = 0; i < _shards.Length; i++)
            {
                if (_shards[i].ThreadId == currentId)
                {
                    return true;
                }
            }

            return false;
        }
    }

    /// <inheritdoc />
    public bool TryEnqueue(NetworkWorkItem<TApp> item)
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            return false;
        }

        int shardIndex = (int)((uint)item.Peer.Handle.SlotIndex % (uint)_shards.Length);
        return _shards[shardIndex].TryEnqueue(item);
    }

    /// <inheritdoc />
    public ValueTask DisposeAsync()
    {
        Dispose();
        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        for (int i = 0; i < _shards.Length; i++)
        {
            _shards[i].Complete();
        }

        int currentId = Environment.CurrentManagedThreadId;
        for (int i = 0; i < _shards.Length; i++)
        {
            _shards[i].JoinAndDispose(currentId);
        }
    }

    private void ExecuteWithContainment(ref NetworkWorkItem<TApp> item)
    {
        DunePeer<TApp> peer = item.Peer;
        ushort failedPacketId = item.PacketId;

        try
        {
            item.ExecuteCore(out failedPacketId);
        }
        catch (Exception ex)
        {
            _onHandlerException?.Invoke(peer, failedPacketId, ex);
            if (_exceptionPolicy == HandlerExceptionPolicy.DisconnectPeer)
            {
                peer.Disconnect(DisconnectReason.ProtocolError);
            }
        }
    }

    private sealed class WorkerShard : IDisposable
    {
        private const int DefaultInitialCapacity = 256;

        private readonly ShardedWorkerDispatcher<TApp> _owner;
        private readonly Lock _lock = new();
        private readonly AutoResetEvent _signal = new(false);
        private readonly Thread _thread;
        private readonly int _maxCapacity;
        private readonly int _spinIterations;

        private NetworkWorkItem<TApp>[] _buffer;
        private int _head;
        private int _tail;
        private int _count;
        private bool _waiting;
        private int _completed;

        internal WorkerShard(ShardedWorkerDispatcher<TApp> owner, int shardIndex, int maxCapacity, int spinIterations)
        {
            _owner = owner;
            _maxCapacity = maxCapacity;
            _spinIterations = spinIterations;
            int initialCapacity = maxCapacity > 0 ? Math.Min(maxCapacity, DefaultInitialCapacity) : DefaultInitialCapacity;
            _buffer = new NetworkWorkItem<TApp>[initialCapacity];
            _thread = new Thread(RunLoop)
            {
                Name = $"DuneWorker-{shardIndex}",
                IsBackground = true,
            };
        }

        internal int ThreadId => _thread.ManagedThreadId;

        internal void Start() => _thread.Start();

        internal bool TryEnqueue(NetworkWorkItem<TApp> item)
        {
            using (_lock.EnterScope())
            {
                if (_completed != 0)
                {
                    return false;
                }

                if (_count == _buffer.Length)
                {
                    if (_maxCapacity > 0 && _buffer.Length >= _maxCapacity)
                    {
                        return false;
                    }

                    GrowLocked();
                }

                _buffer[_tail] = item;
                _tail = (_tail + 1) == _buffer.Length ? 0 : _tail + 1;
                Volatile.Write(ref _count, _count + 1);

                if (_waiting)
                {
                    _waiting = false;
                    _signal.Set();
                }
            }

            return true;
        }

        internal void Complete()
        {
            using (_lock.EnterScope())
            {
                Volatile.Write(ref _completed, 1);
                _waiting = false;
                _signal.Set();
            }
        }

        internal void JoinAndDispose(int callerThreadId)
        {
            if (_thread.ManagedThreadId != callerThreadId)
            {
                _thread.Join();
            }

            using (_lock.EnterScope())
            {
                _signal.Dispose();
            }
        }

        public void Dispose()
        {
            _signal.Dispose();
        }

        private void RunLoop()
        {
            while (true)
            {
                NetworkWorkItem<TApp> item;
                bool hasItem;

                using (_lock.EnterScope())
                {
                    if (_count > 0)
                    {
                        item = _buffer[_head];
                        _buffer[_head] = default;
                        _head = (_head + 1) == _buffer.Length ? 0 : _head + 1;
                        Volatile.Write(ref _count, _count - 1);
                        hasItem = true;
                    }
                    else
                    {
                        if (_completed != 0)
                        {
                            return;
                        }

                        if (_spinIterations == 0)
                        {
                            _waiting = true;
                        }

                        item = default;
                        hasItem = false;
                    }
                }

                if (hasItem)
                {
                    if (!_owner._drainOnDispose && Volatile.Read(ref _owner._disposed) != 0)
                    {
                        item.Discard();
                    }
                    else
                    {
                        _owner.ExecuteWithContainment(ref item);
                    }
                }
                else if (_spinIterations > 0)
                {
                    bool found = false;
                    for (int s = 0; s < _spinIterations; s++)
                    {
                        if (Volatile.Read(ref _count) > 0 || Volatile.Read(ref _completed) != 0)
                        {
                            found = true;
                            break;
                        }

                        Thread.SpinWait(1);
                    }

                    if (!found)
                    {
                        bool shouldWait = false;
                        using (_lock.EnterScope())
                        {
                            if (_count == 0 && _completed == 0)
                            {
                                _waiting = true;
                                shouldWait = true;
                            }
                        }

                        if (shouldWait)
                        {
                            _signal.WaitOne();
                        }
                    }
                }
                else
                {
                    _signal.WaitOne();
                }
            }
        }

        private void GrowLocked()
        {
            int newCapacity = _buffer.Length >= (int.MaxValue / 2) ? int.MaxValue : _buffer.Length * 2;
            if (_maxCapacity > 0 && newCapacity > _maxCapacity)
            {
                newCapacity = _maxCapacity;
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
}
