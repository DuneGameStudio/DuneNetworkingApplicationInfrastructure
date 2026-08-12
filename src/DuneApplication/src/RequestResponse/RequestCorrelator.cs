using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using DuneApplication.RequestResponse.Interfaces;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer.Interfaces;


namespace DuneApplication.RequestResponse
{
    /// <summary>
    /// Consumer-driven request correlator — no internal threading.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Tracks outbound requests and correlates inbound responses by sequential <see cref="int"/> correlation IDs.
    /// The consumer is responsible for calling <see cref="OnResponse"/>, <see cref="OnConnectionLost"/>,
    /// and <see cref="ProcessTimeouts"/> at appropriate times.
    /// </para>
    /// <para>
    /// Callbacks are invoked synchronously from the consumer's calls — the consumer thread is the
    /// callback thread. Uses <see cref="ConcurrentDictionary{TKey,TValue}"/> for O(pending requests,
    /// ensuring thread-safe access from multiple consumer threads.
    /// </para>
    /// <para>
    /// Supports optional external send callback for integration with pipeline architectures
    /// (e.g., 5-thread server pipeline). When set, <see cref="SendRequest"/> will use this callback
    /// instead of directly serializing and sending via the peer.
    /// </para>
    /// </remarks>
    public class RequestCorrelator : IRequestCorrelator
    {
        private readonly IPeer _peer;
        private readonly ICorrelationStrategy _strategy;
        private readonly ConcurrentDictionary<int, PendingEntry> _pending;
        private readonly PendingRequestsView _pendingView;
        private int _disposed;

        /// <summary>
        /// Optional callback for sending packets through a pipeline instead of direct peer.Send.
        /// When set, SendRequest will invoke this callback instead of calling _peer.SerializeAndEncrypt/Send directly.
        /// Signature: (packet) => void
        /// </summary>
        public Action<IPacket>? ExternalSendCallback { get; set; }

        /// <summary>Reusable lazy enumerable view over pending requests. One instance, reused forever.</summary>
        private sealed class PendingRequestsView : IEnumerable<CorrelationRequest>
        {
            private readonly ConcurrentDictionary<int, PendingEntry> _pending;

            public PendingRequestsView(ConcurrentDictionary<int, PendingEntry> pending) => _pending = pending;

            public IEnumerator<CorrelationRequest> GetEnumerator()
            {
                var now = DateTime.UtcNow;
                foreach (var entry in _pending.Values)
                    yield return new CorrelationRequest(
                        entry.Request.CorrelationId,
                        entry.Request,
                        null,
                        false,
                        entry.SentAt,
                        now - entry.SentAt);
            }

            System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() => GetEnumerator();
        }

        /// <summary>Holds all state needed to track a pending request until completion, timeout, or cancellation.</summary>
        private sealed class PendingEntry
        {
            /// <summary>Stores callback as Action<object> where object is CorrelationResult{T}.</summary>
            public Action<object> Callback { get; }

            /// <summary>The deadline after which the request is considered timed out.</summary>
            public DateTimeOffset Deadline { get; }

            /// <summary>The request packet that was sent.</summary>
            public ICorrelatedPacket Request { get; }

            /// <summary>The expected response type for validation.</summary>
            public Type ResponseType { get; }

            /// <summary>The time at which the request was sent.</summary>
            public DateTime SentAt { get; }

            /// <summary>Creates a pending request entry.</summary>
            /// <param name="callback">The callback to invoke on completion or failure.</param>
            /// <param name="deadline">The absolute deadline for the response.</param>
            /// <param name="request">The request packet.</param>
            /// <param name="responseType">The expected response type.</param>
            /// <param name="sentAt">The time the request was sent.</param>
            public PendingEntry(Action<CorrelationResult<object>> callback, DateTimeOffset deadline, ICorrelatedPacket request, Type responseType, DateTime sentAt)
            {
                // Wrap the strongly-typed callback to accept object (boxed CorrelationResult{T})
                Callback = obj => callback((CorrelationResult<object>)obj);
                Deadline = deadline;
                Request = request;
                ResponseType = responseType;
                SentAt = sentAt;
            }
        }

        /// <summary>
        /// Creates a new correlator for the specified peer.
        /// </summary>
        /// <param name="peer">The peer used to serialize and send request packets.</param>
        /// <param name="strategy">Optional correlation strategy; defaults to <see cref="CorrelationStrategy"/>.</param>
        /// <exception cref="ArgumentNullException">Thrown when <paramref name="peer"/> is null.</exception>
        public RequestCorrelator(IPeer peer, ICorrelationStrategy? strategy = null)
        {
            _peer = peer ?? throw new ArgumentNullException(nameof(peer));
            _strategy = strategy ?? new CorrelationStrategy();
            _pending = new ConcurrentDictionary<int, PendingEntry>();
            _pendingView = new PendingRequestsView(_pending);
        }

        /// <inheritdoc />
        public IPeer Peer => _peer;

        /// <inheritdoc />
        public ICorrelationStrategy Strategy => _strategy;

        /// <inheritdoc />
        public int PendingCount => _pending.Count;

        /// <inheritdoc />
        public IEnumerable<CorrelationRequest> PendingRequests => _pendingView;

        /// <inheritdoc />
        public event Action<CorrelationRequest>? OnRequestTimeout;

        /// <inheritdoc />
        public event Action<CorrelationRequest>? OnResponseReceived;

        /// <inheritdoc />
        public void RegisterCorrelation<TRequest, TResponse>()
            where TRequest : class, ICorrelatedPacket, IPacket
            where TResponse : class, ICorrelatedPacket
        {
            if (Volatile.Read(ref _disposed) == 1) throw new ObjectDisposedException(nameof(RequestCorrelator));
            // No-op: registration not needed at runtime. Kept for API compatibility and documentation.
            // Validation happens at SendRequest via generic constraints.
        }

        /// <inheritdoc />
        public CorrelationRequest SendRequest<TRequest, TResponse>(TRequest request, TimeSpan timeout, Action<CorrelationResult<TResponse>> onResponse)
            where TRequest : class, ICorrelatedPacket, IPacket
            where TResponse : class, ICorrelatedPacket
        {
            if (Volatile.Read(ref _disposed) == 1) throw new ObjectDisposedException(nameof(RequestCorrelator));
            if (request == null) throw new ArgumentNullException(nameof(request));
            if (onResponse == null) throw new ArgumentNullException(nameof(onResponse));
            if (timeout.TotalMilliseconds <= 0) throw new ArgumentOutOfRangeException(nameof(timeout), "Timeout must be positive.");

            var correlationId = _strategy.GenerateCorrelationId(request);
            request.CorrelationId = correlationId;

            // Wrap the strongly-typed callback to accept object (boxed CorrelationResult{T})
            Action<CorrelationResult<object>> wrappedCallback = r => onResponse(new CorrelationResult<TResponse>(
                r.Success,
                r.Response as TResponse,
                r.CorrelationId,
                r.Elapsed,
                r.FailureReason));

            var now = DateTime.UtcNow;
            var deadline = new DateTimeOffset(now) + timeout;
            var entry = new PendingEntry(wrappedCallback, deadline, request, typeof(TResponse), now);

            _pending[correlationId] = entry;

            try
            {
                // Check connection state before attempting to serialize/send
                if (!_peer.IsConnected)
                {
                    _pending.TryRemove(correlationId, out _);
                    wrappedCallback(CorrelationResult<object>.CreateFailure(correlationId, TimeSpan.Zero, CorrelationFailureReason.ConnectionLost));
                    return new CorrelationRequest(correlationId, request, null, false, now, TimeSpan.Zero);
                }

                // If an external send callback is set (e.g., for pipeline integration), use it
                if (ExternalSendCallback != null)
                {
                    ExternalSendCallback(request);
                    return new CorrelationRequest(correlationId, request, null, false, now, TimeSpan.Zero);
                }

                var segment = _peer.SerializeAndEncrypt(request);
                if (segment.SegmentIndex == 0)
                {
                    // Serialization failed — peer already fired OnSerializeFailed.
                    // Cancel this request so the caller isn't left hanging.
                    _pending.TryRemove(correlationId, out _);
                    wrappedCallback(CorrelationResult<object>.CreateFailure(correlationId, TimeSpan.Zero, CorrelationFailureReason.SerializationError));
                    return new CorrelationRequest(correlationId, request, null, false, now, TimeSpan.Zero);
                }
                _peer.Send(segment, ((IPacket)request).PacketSize);
            }
            catch
            {
                _pending.TryRemove(correlationId, out _);
                wrappedCallback(CorrelationResult<object>.CreateFailure(correlationId, TimeSpan.Zero, CorrelationFailureReason.SerializationError));
                return new CorrelationRequest(correlationId, request, null, false, now, TimeSpan.Zero);
            }

            return new CorrelationRequest(correlationId, request, null, false, now, TimeSpan.Zero);
        }

        /// <inheritdoc />
        public bool CancelRequest(int correlationId)
        {
            if (Volatile.Read(ref _disposed) == 1) throw new ObjectDisposedException(nameof(RequestCorrelator));
            if (!_pending.TryRemove(correlationId, out var entry))
                return false;

            entry.Callback(CorrelationResult<object>.CreateFailure(entry.Request.CorrelationId, DateTime.UtcNow - entry.SentAt, CorrelationFailureReason.Cancelled));
            return true;
        }

        /// <inheritdoc />
        public void ClearPendingRequests()
        {
            CancelAllPending(CorrelationFailureReason.Cancelled);
        }

        /// <summary>
        /// Cancels all pending requests with the specified failure reason.
        /// </summary>
        /// <param name="reason">The failure reason to use for all pending requests.</param>
        /// <param name="checkDisposed">Whether to check the disposed flag. Set to false when called from Dispose.</param>
        private void CancelAllPending(CorrelationFailureReason reason, bool checkDisposed = true)
        {
            if (checkDisposed && Volatile.Read(ref _disposed) == 1) throw new ObjectDisposedException(nameof(RequestCorrelator));
            var now = DateTime.UtcNow;

            foreach (var entry in _pending.Values)
                entry.Callback(CorrelationResult<object>.CreateFailure(entry.Request.CorrelationId, now - entry.SentAt, reason));

            _pending.Clear();
        }

        /// <inheritdoc />
        public void OnResponse(ICorrelatedPacket response)
        {
            if (Volatile.Read(ref _disposed) == 1) throw new ObjectDisposedException(nameof(RequestCorrelator));
            if (response == null) throw new ArgumentNullException(nameof(response));

            if (!_pending.TryRemove(response.CorrelationId, out var entry))
                return;

            if (entry.ResponseType.IsInstanceOfType(response))
            {
                var elapsed = DateTime.UtcNow - entry.SentAt;
                entry.Callback(CorrelationResult<object>.CreateSuccess(response, response.CorrelationId, elapsed));
                OnResponseReceived?.Invoke(new CorrelationRequest(response.CorrelationId, entry.Request, response, true, entry.SentAt, elapsed));
            }
            else
            {
                var elapsed = DateTime.UtcNow - entry.SentAt;
                entry.Callback(CorrelationResult<object>.CreateFailure(response.CorrelationId, elapsed, CorrelationFailureReason.Mismatch));
            }
        }

        /// <inheritdoc />
        public void OnConnectionLost()
        {
            if (Volatile.Read(ref _disposed) == 1) throw new ObjectDisposedException(nameof(RequestCorrelator));
            var now = DateTime.UtcNow;

            foreach (var entry in _pending.Values)
                entry.Callback(CorrelationResult<object>.CreateFailure(entry.Request.CorrelationId, now - entry.SentAt, CorrelationFailureReason.ConnectionLost));

            _pending.Clear();
        }

        /// <inheritdoc />
        public void ProcessTimeouts(DateTimeOffset now)
        {
            if (Volatile.Read(ref _disposed) == 1) throw new ObjectDisposedException(nameof(RequestCorrelator));

            var expired = new List<int>();
            foreach (var kvp in _pending)
                if (now >= kvp.Value.Deadline)
                    expired.Add(kvp.Key);

            foreach (var id in expired)
            {
                if (_pending.TryRemove(id, out var entry))
                {
                    var nowDt = now.DateTime;
                    var elapsed = nowDt - entry.SentAt;
                    OnRequestTimeout?.Invoke(new CorrelationRequest(entry.Request.CorrelationId, entry.Request, null, true, entry.SentAt, elapsed));
                    entry.Callback(CorrelationResult<object>.CreateFailure(entry.Request.CorrelationId, elapsed, CorrelationFailureReason.Timeout));
                }
            }
        }

        /// <summary>
        /// Cancels all pending requests and marks the correlator as disposed. Idempotent.
        /// </summary>
        public void Dispose()
        {
            // Exchange first to prevent double-dispose, but ClearPendingRequests
            // must be allowed to run even after the flag is set
            if (Interlocked.Exchange(ref _disposed, 1) == 1) return;
            // Use the shared logic with checkDisposed = false to bypass the disposed check
            CancelAllPending(CorrelationFailureReason.Cancelled, checkDisposed: false);
        }
    }
}