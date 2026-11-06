using System;
using DuneApplication.RequestResponse.Interfaces;

namespace DuneApplication.RequestResponse
{
    public struct CorrelationRequest
    {
        public int CorrelationId { get; }

        public ICorrelatedPacket Request { get; }

        public ICorrelatedPacket? Response { get; }

        public bool IsCompleted { get; }

        public DateTime SentAt { get; }

        public TimeSpan PendingTime { get; }

        public CorrelationRequest(int correlationId, ICorrelatedPacket request, ICorrelatedPacket? response, bool isCompleted, DateTime sentAt, TimeSpan pendingTime)
        {
            CorrelationId = correlationId;
            Request = request;
            Response = response;
            IsCompleted = isCompleted;
            SentAt = sentAt;
            PendingTime = pendingTime;
        }
    }
}
