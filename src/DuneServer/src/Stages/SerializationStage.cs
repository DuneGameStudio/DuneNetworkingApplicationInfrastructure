using System;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Pipeline;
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
                        bool more;
                        try
                        {
                            more = await reader.WaitToReadAsync(token).ConfigureAwait(false);
                        }
                        catch (OperationCanceledException)
                        {
                            break;
                        }
                        catch (ChannelClosedException)
                        {
                            break;
                        }

                        if (!more) break;

                        while (reader.TryRead(out var item))
                        {
                            try
                            {
                                ProcessInbound(owner, item.PeerId, item.Segment);
                            }
                            catch (Exception ex)
                            {
                                owner.LogPipelineError("InboundLoop", item.PeerId, ex);
                            }
                        }
                    }
                }
                finally
                {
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
                        bool more;
                        try
                        {
                            more = await reader.WaitToReadAsync(token).ConfigureAwait(false);
                        }
                        catch (OperationCanceledException)
                        {
                            break;
                        }
                        catch (ChannelClosedException)
                        {
                            break;
                        }

                        if (!more) break;

                        while (reader.TryRead(out var item))
                        {
                            try
                            {
                                ProcessOutbound(owner, item.PeerId, item.Packet);
                            }
                            catch (Exception ex)
                            {
                                owner.LogPipelineError("OutboundLoop", item.PeerId, ex);
                            }
                        }
                    }
                }
                finally
                {
                    DrainOutbound(owner);
                }
            }

            internal static void ProcessInbound(DuneServerPipeline owner, Guid peerId, Segment segment)
            {
                var peer = owner._peerManager.GetPeer(peerId);
                if (peer == null || !peer.IsConnected)
                {
                    segment.Release();
                    owner.RaisePacketDropped(new PacketDropInfo(peerId, null, PacketDropDirection.Inbound,
                        PacketDropReason.PeerUnavailable));
                    return;
                }

                try
                {
                    var (result, error) = peer.Peer.DecryptAndDeserialize(segment);
                    if (result.HasValue)
                    {
                        var packet = result.Value.Packet;
                        if (!owner._processChannel.Writer.TryWrite((peerId, packet, result.Value.Handler)))
                        {
                            owner.RaisePacketDropped(new PacketDropInfo(peerId, packet, PacketDropDirection.Inbound,
                                PacketDropReason.QueueFull));
                        }
                    }
                    else
                    {
                        owner.RaisePacketDropped(new PacketDropInfo(peerId, null, PacketDropDirection.Inbound,
                            PacketDropReason.Rejected, error));
                    }
                }
                catch (Exception ex)
                {
                    segment.Release();
                    owner.LogPipelineError("ProcessInbound", peerId, ex);
                    owner.RaisePacketDropped(new PacketDropInfo(peerId, null, PacketDropDirection.Inbound,
                        PacketDropReason.DeserializeFailed));
                }
            }

            internal static void ProcessOutbound(DuneServerPipeline owner, Guid peerId, IPacket packet)
            {
                var peer = owner._peerManager.GetPeer(peerId);
                if (peer == null || !peer.IsConnected)
                {
                    owner.RaisePacketDropped(new PacketDropInfo(peerId, packet, PacketDropDirection.Outbound,
                        PacketDropReason.PeerUnavailable));
                    return;
                }

                try
                {
                    var (segment, error) = peer.Peer.SerializeAndEncrypt(packet);
                    if (segment == null)
                    {
                        owner.RaisePacketDropped(new PacketDropInfo(peerId, packet, PacketDropDirection.Outbound,
                            PacketDropReason.SerializeFailed, error));
                        return;
                    }
                    if (!peer.EnqueueSend(packet, segment.Value, packet.PacketSize))
                    {
                        owner.RaisePacketDropped(new PacketDropInfo(peerId, packet, PacketDropDirection.Outbound,
                            peer.IsConnected ? PacketDropReason.QueueFull : PacketDropReason.PeerUnavailable));
                        return;
                    }
                }
                catch (Exception ex)
                {
                    owner.LogPipelineError("ProcessOutbound", peerId, ex);
                    owner.RaisePacketDropped(new PacketDropInfo(peerId, packet, PacketDropDirection.Outbound,
                        PacketDropReason.SerializeFailed));
                }
            }

            private static void DrainInbound(DuneServerPipeline owner)
            {
                while (owner._deserializeChannel.Reader.TryRead(out var item))
                    item.Segment.Release();
            }

            private static void DrainOutbound(DuneServerPipeline owner)
            {
                while (owner._serializeChannel.Reader.TryRead(out _)) { }
            }
        }
    }
}
