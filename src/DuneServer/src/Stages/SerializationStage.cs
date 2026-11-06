using System;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Pipeline;
using DuneApplication.RequestResponse;
using DuneApplication.RequestResponse.Interfaces;
using DunePresentation.Packet.Interfaces;
using DuneTransport.BufferManager;

namespace DuneServer
{
    public partial class DuneServerPipeline
    {
        internal static class SerializationStage
        {
            public static async Task InboundLoop(DuneServerPipeline owner, CancellationToken token)
            {
                var reader = owner._deserializeChannel.Reader;
                try
                {
                    while (true)
                    {
                        try
                        {
                            if (!await reader.WaitToReadAsync(token).ConfigureAwait(false))
                                break;
                            while (reader.TryRead(out var item))
                            {
                                ProcessInbound(owner, item.Item1, item.Item2);
                            }
                        }
                        catch (OperationCanceledException)
                        {
                            break;
                        }
                    }
                }
                finally
                {
                    // Runs on every exit path, including an unexpected fault: each queued
                    // segment owns pooled memory released here.
                    DrainInbound(owner);
                }
            }

            public static async Task OutboundLoop(DuneServerPipeline owner, CancellationToken token)
            {
                var reader = owner._serializeChannel.Reader;
                try
                {
                    while (true)
                    {
                        try
                        {
                            if (!await reader.WaitToReadAsync(token).ConfigureAwait(false))
                                break;
                            while (reader.TryRead(out var item))
                            {
                                ProcessOutbound(owner, item.Item1, item.Item2);
                            }
                        }
                        catch (OperationCanceledException)
                        {
                            break;
                        }
                    }
                }
                finally
                {
                    // Runs on every exit path, including an unexpected fault. (Outbound
                    // items are packets, not segments — nothing to release, but the
                    // symmetry keeps the drain contract explicit.)
                    DrainOutbound(owner);
                }
            }

            internal static void ProcessInbound(DuneServerPipeline owner, Guid peerId, Segment segment)
            {
                var peer = owner._peerManager.GetPeer(peerId);
                if (peer == null || !peer.IsConnected)
                {
                    segment.Release();
                    owner.RaisePacketDropped(new PacketDropInfo(peerId, null, PacketDropDirection.Inbound, PacketDropReason.PeerUnavailable));
                    return;
                }

                try
                {
                    var (result, _) = peer.Peer.DecryptAndDeserialize(segment);
                    if (result.HasValue)
                    {
                        var packet = result.Value.Packet;
                        var handler = result.Value.Handler;
                        if (owner._processChannel.Writer.TryWrite(new ValueTuple<Guid, IPacket, Action<IPacket>>(peerId, packet, handler)))
                        {
                        }
                        else
                        {
                            if (packet is ICorrelatedPacket correlated)
                                owner._correlatorManager.TryGetCorrelator(peerId)?.FailPending(correlated.CorrelationId, CorrelationFailureReason.ReceiveDropped);
                            owner.RaisePacketDropped(new PacketDropInfo(peerId, packet, PacketDropDirection.Inbound, PacketDropReason.QueueFull));
                        }
                    }
                }
                catch (Exception ex)
                {
                    segment.Release();
                    owner.LogPipelineError("ProcessInbound", peerId, ex);
                    owner.RaisePacketDropped(new PacketDropInfo(peerId, null, PacketDropDirection.Inbound, PacketDropReason.DecryptFailed));
                }
            }

            internal static void ProcessOutbound(DuneServerPipeline owner, Guid peerId, IPacket packet)
            {
                var peer = owner._peerManager.GetPeer(peerId);
                if (peer == null || !peer.IsConnected)
                {
                    owner.RaisePacketDropped(new PacketDropInfo(peerId, packet, PacketDropDirection.Outbound, PacketDropReason.PeerUnavailable));
                    return;
                }

                try
                {
                    var (segment, _) = peer.Peer.SerializeAndEncrypt(packet);
                    if (segment == null)
                    {
                        if (packet is ICorrelatedPacket correlated)
                            owner._correlatorManager.TryGetCorrelator(peerId)?.FailPending(correlated.CorrelationId, CorrelationFailureReason.SerializationError);
                        owner.RaisePacketDropped(new PacketDropInfo(peerId, packet, PacketDropDirection.Outbound, PacketDropReason.SerializeFailed));
                        return;
                    }
                    if (!peer.EnqueueSend(packet, segment.Value, packet.PacketSize))
                    {
                        if (packet is ICorrelatedPacket correlated)
                            owner._correlatorManager.TryGetCorrelator(peerId)?.FailPending(correlated.CorrelationId, CorrelationFailureReason.SendDropped);
                        owner.RaisePacketDropped(new PacketDropInfo(peerId, packet, PacketDropDirection.Outbound,
                        peer.IsConnected ? PacketDropReason.QueueFull : PacketDropReason.PeerUnavailable));
                        return;
                    }
                }
                catch (Exception ex)
                {
                    owner.LogPipelineError("ProcessOutbound", peerId, ex);
                    owner.RaisePacketDropped(new PacketDropInfo(peerId, packet, PacketDropDirection.Outbound, PacketDropReason.SerializeFailed));
                }
            }

            private static void DrainInbound(DuneServerPipeline owner)
            {
                while (owner._deserializeChannel.Reader.TryRead(out var item))
                {
                    item.Item2.Release();
                }
            }

            private static void DrainOutbound(DuneServerPipeline owner)
            {
                while (owner._serializeChannel.Reader.TryRead(out var _)) { }
            }
        }
    }
}
