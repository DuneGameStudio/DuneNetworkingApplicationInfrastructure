using System;
using System.Collections.Generic;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer.Interfaces;

namespace DuneApplication.RequestResponse.Interfaces
{
    public interface IRequestCorrelator : IDisposable
    {
        IPeer Peer { get; }

        ICorrelationStrategy Strategy { get; }

        int PendingCount { get; }

        IEnumerable<CorrelationRequest> PendingRequests { get; }

        event Action<CorrelationRequest>? OnRequestTimeout;

        event Action<CorrelationRequest>? OnResponseReceived;

        CorrelationRequest SendRequest<TRequest, TResponse>(TRequest request, TimeSpan timeout, Action<CorrelationResult<TResponse>> onResponse)
            where TRequest : class, ICorrelatedPacket, IPacket
            where TResponse : class, ICorrelatedPacket;

        bool CancelRequest(int correlationId);

        void ClearPendingRequests();

        bool FailPending(int correlationId, CorrelationFailureReason reason);

        void OnResponse(ICorrelatedPacket response);

        void OnConnectionLost();

        void ProcessTimeouts(DateTimeOffset now);
    }
}
