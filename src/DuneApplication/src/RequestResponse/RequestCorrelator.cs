using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using DuneApplication.RequestResponse.Interfaces;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer.Interfaces;


namespace DuneApplication.RequestResponse
{
    public class RequestCorrelator : IRequestCorrelator
    {
        private readonly IPeer _peer;
        private readonly ICorrelationStrategy _strategy;
        private readonly ConcurrentDictionary<int, PendingEntry> _pending;
        private readonly PendingRequestsView _pendingView;
        private int _disposed;

        public Func<IPacket, CorrelationFailureReason?>? ExternalSendCallback { get; set; }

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

        private sealed class PendingEntry
        {
            public Action<object> Callback { get; }

            public DateTimeOffset Deadline { get; }

            public ICorrelatedPacket Request { get; }

            public Type ResponseType { get; }

            public DateTime SentAt { get; }

            public PendingEntry(Action<CorrelationResult<object>> callback, DateTimeOffset deadline, ICorrelatedPacket request, Type responseType, DateTime sentAt)
            {
                Callback = obj => callback((CorrelationResult<object>)obj);
                Deadline = deadline;
                Request = request;
                ResponseType = responseType;
                SentAt = sentAt;
            }
        }

        public RequestCorrelator(IPeer peer, ICorrelationStrategy? strategy = null)
        {
            _peer = peer ?? throw new ArgumentNullException(nameof(peer));
            _strategy = strategy ?? new CorrelationStrategy();
            _pending = new ConcurrentDictionary<int, PendingEntry>();
            _pendingView = new PendingRequestsView(_pending);
        }

        public IPeer Peer => _peer;

        public ICorrelationStrategy Strategy => _strategy;

        public int PendingCount => _pending.Count;

        public IEnumerable<CorrelationRequest> PendingRequests => _pendingView;

        public event Action<CorrelationRequest>? OnRequestTimeout;

        public event Action<CorrelationRequest>? OnResponseReceived;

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
                if (!_peer.IsConnected)
                {
                    _pending.TryRemove(correlationId, out _);
                    wrappedCallback(CorrelationResult<object>.CreateFailure(correlationId, TimeSpan.Zero, CorrelationFailureReason.ConnectionLost));
                    return new CorrelationRequest(correlationId, request, null, false, now, TimeSpan.Zero);
                }

                if (ExternalSendCallback != null)
                {
                    var failure = ExternalSendCallback(request);
                    if (failure != null)
                    {
                        _pending.TryRemove(correlationId, out _);
                        wrappedCallback(CorrelationResult<object>.CreateFailure(correlationId, TimeSpan.Zero, failure.Value));
                        return new CorrelationRequest(correlationId, request, null, false, now, TimeSpan.Zero);
                    }
                    return new CorrelationRequest(correlationId, request, null, false, now, TimeSpan.Zero);
                }

                var (segment, _) = _peer.SerializeAndEncrypt(request);
                if (segment == null)
                {
                    _pending.TryRemove(correlationId, out _);
                    wrappedCallback(CorrelationResult<object>.CreateFailure(correlationId, TimeSpan.Zero, CorrelationFailureReason.SerializationError));
                    return new CorrelationRequest(correlationId, request, null, false, now, TimeSpan.Zero);
                }
                _peer.Send(segment.Value, request.PacketSize);
            }
            catch
            {
                _pending.TryRemove(correlationId, out _);
                wrappedCallback(CorrelationResult<object>.CreateFailure(correlationId, TimeSpan.Zero, CorrelationFailureReason.SerializationError));
                return new CorrelationRequest(correlationId, request, null, false, now, TimeSpan.Zero);
            }

            return new CorrelationRequest(correlationId, request, null, false, now, TimeSpan.Zero);
        }

        public bool CancelRequest(int correlationId)
        {
            if (Volatile.Read(ref _disposed) == 1) throw new ObjectDisposedException(nameof(RequestCorrelator));
            if (!_pending.TryRemove(correlationId, out var entry))
                return false;

            entry.Callback(CorrelationResult<object>.CreateFailure(entry.Request.CorrelationId, DateTime.UtcNow - entry.SentAt, CorrelationFailureReason.Cancelled));
            return true;
        }

        public void ClearPendingRequests()
        {
            CancelAllPending(CorrelationFailureReason.Cancelled);
        }

        private void CancelAllPending(CorrelationFailureReason reason, bool checkDisposed = true)
        {
            if (checkDisposed && Volatile.Read(ref _disposed) == 1) throw new ObjectDisposedException(nameof(RequestCorrelator));
            var now = DateTime.UtcNow;

            foreach (var entry in _pending.Values)
                entry.Callback(CorrelationResult<object>.CreateFailure(entry.Request.CorrelationId, now - entry.SentAt, reason));

            _pending.Clear();
        }

        public bool FailPending(int correlationId, CorrelationFailureReason reason)
        {
            if (Volatile.Read(ref _disposed) == 1) throw new ObjectDisposedException(nameof(RequestCorrelator));
            if (!_pending.TryRemove(correlationId, out var entry))
                return false;

            entry.Callback(CorrelationResult<object>.CreateFailure(entry.Request.CorrelationId, DateTime.UtcNow - entry.SentAt, reason));
            return true;
        }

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

        public void OnConnectionLost()
        {
            if (Volatile.Read(ref _disposed) == 1) throw new ObjectDisposedException(nameof(RequestCorrelator));
            var now = DateTime.UtcNow;

            foreach (var entry in _pending.Values)
                entry.Callback(CorrelationResult<object>.CreateFailure(entry.Request.CorrelationId, now - entry.SentAt, CorrelationFailureReason.ConnectionLost));

            _pending.Clear();
        }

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

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 1) return;
            CancelAllPending(CorrelationFailureReason.Cancelled, checkDisposed: false);
        }
    }
}