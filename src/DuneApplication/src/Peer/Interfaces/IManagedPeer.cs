using System;
using System.Collections.Generic;
using System.Threading;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer.Interfaces;
using DuneTransport.BufferManager;

namespace DuneApplication.Peer.Interfaces
{
    public interface IManagedPeer : IDisposable
    {
        Guid PeerId { get; }

        IPeer Peer { get; }

        bool IsConnected { get; }

        DateTime ConnectedAt { get; }

        TimeSpan Uptime { get; }

        DisconnectReason DisconnectReason { get; }

        void DisconnectAsync(DisconnectReason reason);

        bool EnqueueSend(IPacket packet, Segment segment, int packetSize)
        {
            segment.Release();
            return false;
        }

        void ArmReceive()
        {
        }

        void ConfigurePipeline(CancellationToken pipelineToken)
        {
        }
    }
}