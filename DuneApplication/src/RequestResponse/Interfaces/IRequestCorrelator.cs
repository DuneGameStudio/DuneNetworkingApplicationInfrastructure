using System;
using System.Collections.Generic;
using DunePresentation.Peer.Interfaces;

namespace DuneApplication.RequestResponse.Interfaces
{
    public interface IRequestCorrelator : IDisposable
    {
        IPeer Peer { get; }
        ICorrelationStrategy Strategy { get; }
        IReadOnlyCollection<CorrelationRequest> PendingRequests { get; }
        event Action<CorrelationRequest>? OnRequestTimeout;
        event Action<CorrelationRequest>? OnResponseReceived;
        void RegisterCorrelation<TRequest, TResponse>() where TRequest : class, ICorrelatedPacket where TResponse : class, ICorrelatedPacket;
        CorrelationRequest SendRequest<TRequest, TResponse>(TRequest request, TimeSpan timeout, Action<CorrelationResult<TResponse>> onResponse) where TRequest : class, ICorrelatedPacket where TResponse : class, ICorrelatedPacket;
        bool CancelRequest(Guid correlationId);
        void ClearPendingRequests();
    }
}
