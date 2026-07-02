using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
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
    /// Tracks outbound requests and correlates inbound responses by <see cref="Guid"/> correlation IDs.
    /// The consumer is responsible for calling <see cref="OnResponse"/>, <see cref="OnConnectionLost"/>,
    /// and <see cref="ProcessTimeouts"/> at appropriate times.
    /// </para>
    /// <para>
    /// Correlation pairs must be registered with <see cref="RegisterCorrelation{TRequest,TResponse}"/>
    /// before sending requests. Internally uses a <see cref="ConcurrentDictionary{TKey,TValue}"/> for
    /// O(1) lookup by correlation ID.
    /// </para>
    /// <para>
    /// Callbacks are invoked synchronously from the consumer's calls — the consumer thread is the
    /// callback thread. Use <see cref="CallbackTarget"/> to preserve type safety across generic boundaries.
    /// </para>
    /// </remarks>
    public class RequestCorrelator : IRequestCorrelator
    {
        private readonly IPeer _peer;
        private readonly ICorrelationStrategy _strategy;
        private readonly ConcurrentDictionary<Guid, PendingEntry> _pending;
        private readonly Dictionary<Type, Type> _typePairs;
        private int _disposed;

        /// <summary>Non-generic callback wrapper — stores typed callback for later invocation.</summary>
        private abstract class CallbackTarget
        {
            /// <summary>Invokes the callback with a success result.</summary>
            /// <param name="response">The response packet.</param>
            /// <param name="correlationId">The correlation ID.</param>
            /// <param name="elapsed">Time elapsed since the request was sent.</param>
            public abstract void InvokeSuccess(object response, Guid correlationId, TimeSpan elapsed);

            /// <summary>Invokes the callback with a failure result.</summary>
            /// <param name="correlationId">The correlation ID.</param>
            /// <param name="elapsed">Time elapsed since the request was sent.</param>
            /// <param name="reason">The reason for failure.</param>
            public abstract void InvokeFailure(Guid correlationId, TimeSpan elapsed, CorrelationFailureReason reason);
        }

        /// <summary>Typed callback wrapper that produces strongly-typed <see cref="CorrelationResult{T}"/>.</summary>
        /// <typeparam name="T">The response packet type.</typeparam>
        private sealed class CallbackTarget<T> : CallbackTarget where T : class, ICorrelatedPacket
        {
            private readonly Action<CorrelationResult<T>> _callback;

            /// <summary>Creates a typed callback wrapper.</summary>
            /// <param name="callback">The callback to invoke.</param>
            public CallbackTarget(Action<CorrelationResult<T>> callback) => _callback = callback;

            public override void InvokeSuccess(object response, Guid correlationId, TimeSpan elapsed) =>
                _callback(CorrelationResult<T>.CreateSuccess((T)response, correlationId, elapsed));

            public override void InvokeFailure(Guid correlationId, TimeSpan elapsed, CorrelationFailureReason reason) =>
                _callback(CorrelationResult<T>.CreateFailure(correlationId, elapsed, reason));
        }

        /// <summary>Holds all state needed to track a pending request until completion, timeout, or cancellation.</summary>
        private sealed class PendingEntry
        {
            /// <summary>The callback to invoke when the request completes or fails.</summary>
            public CallbackTarget Callback { get; }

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
            public PendingEntry(CallbackTarget callback, DateTimeOffset deadline, ICorrelatedPacket request, Type responseType, DateTime sentAt)
            {
                Callback = callback;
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
            _pending = new ConcurrentDictionary<Guid, PendingEntry>();
            _typePairs = new Dictionary<Type, Type>();
        }

        /// <inheritdoc />
        public IPeer Peer => _peer;

        /// <inheritdoc />
        public ICorrelationStrategy Strategy => _strategy;

        /// <inheritdoc />
        public IReadOnlyCollection<CorrelationRequest> PendingRequests
        {
            get
            {
                var now = DateTime.UtcNow;
                var list = new List<CorrelationRequest>(_pending.Count);
                foreach (var entry in _pending.Values)
                    list.Add(new CorrelationRequest(entry.Request.CorrelationId, entry.Request, null, false, entry.SentAt, now - entry.SentAt));
                return list;
            }
        }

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
            _typePairs[typeof(TRequest)] = typeof(TResponse);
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

            if (!_typePairs.TryGetValue(typeof(TRequest), out var expectedType) || expectedType != typeof(TResponse))
                throw new InvalidOperationException("Correlation pair not registered. Call RegisterCorrelation<TRequest, TResponse> first.");

            var correlationId = _strategy.GenerateCorrelationId(request);
            request.CorrelationId = correlationId;

            var callback = new CallbackTarget<TResponse>(onResponse);
            var now = DateTime.UtcNow;
            var deadline = new DateTimeOffset(now) + timeout;
            var entry = new PendingEntry(callback, deadline, request, typeof(TResponse), now);

            _pending[correlationId] = entry;

            // Check connection state before attempting to serialize/send
            if (!_peer.IsConnected)
            {
                _pending.TryRemove(correlationId, out _);
                callback.InvokeFailure(correlationId, TimeSpan.Zero, CorrelationFailureReason.ConnectionLost);
                return new CorrelationRequest(correlationId, request, null, false, now, TimeSpan.Zero);
            }

            var segment = _peer.SerializeAndEncrypt(request);
            if (segment.SegmentIndex == 0)
            {
                // Serialization failed — peer already fired OnSerializeFailed.
                // Cancel this request so the caller isn't left hanging.
                _pending.TryRemove(correlationId, out _);
                callback.InvokeFailure(correlationId, TimeSpan.Zero, CorrelationFailureReason.SerializationError);
                return new CorrelationRequest(correlationId, request, null, false, now, TimeSpan.Zero);
            }
            _peer.Send(segment, ((IPacket)request).PacketSize);

            return new CorrelationRequest(correlationId, request, null, false, now, TimeSpan.Zero);
        }

        /// <inheritdoc />
        public bool CancelRequest(Guid correlationId)
        {
            if (Volatile.Read(ref _disposed) == 1) throw new ObjectDisposedException(nameof(RequestCorrelator));
            if (!_pending.TryRemove(correlationId, out var entry))
                return false;

            entry.Callback.InvokeFailure(entry.Request.CorrelationId, DateTime.UtcNow - entry.SentAt, CorrelationFailureReason.Cancelled);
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
                entry.Callback.InvokeFailure(entry.Request.CorrelationId, now - entry.SentAt, reason);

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
                entry.Callback.InvokeSuccess(response, response.CorrelationId, elapsed);
                OnResponseReceived?.Invoke(new CorrelationRequest(response.CorrelationId, entry.Request, response, true, entry.SentAt, elapsed));
            }
            else
            {
                var elapsed = DateTime.UtcNow - entry.SentAt;
                entry.Callback.InvokeFailure(response.CorrelationId, elapsed, CorrelationFailureReason.Mismatch);
            }
        }

        /// <inheritdoc />
        public void OnConnectionLost()
        {
            if (Volatile.Read(ref _disposed) == 1) throw new ObjectDisposedException(nameof(RequestCorrelator));
            var now = DateTime.UtcNow;

            foreach (var entry in _pending.Values)
                entry.Callback.InvokeFailure(entry.Request.CorrelationId, now - entry.SentAt, CorrelationFailureReason.ConnectionLost);

            _pending.Clear();
        }

        /// <inheritdoc />
        public void ProcessTimeouts(DateTimeOffset now)
        {
            if (Volatile.Read(ref _disposed) == 1) throw new ObjectDisposedException(nameof(RequestCorrelator));

            var expired = new List<Guid>();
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
                    entry.Callback.InvokeFailure(entry.Request.CorrelationId, elapsed, CorrelationFailureReason.Timeout);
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