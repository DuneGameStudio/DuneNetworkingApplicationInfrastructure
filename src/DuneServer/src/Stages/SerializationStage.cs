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
                        // The wait and the work are guarded separately, on purpose. An ended wait
                        // (cancelled, or the queue closed by Stop) is how this loop is meant to
                        // finish, so it leaves without a report; any other fault while waiting is
                        // reported once through the funnel that started this loop, after this loop's
                        // drain has run. What must NOT end the loop is one packet's unexpected
                        // fault: the peer behind it is reported, and every peer still in the queue
                        // gets its turn. Treating the two alike either spins a closed queue hot or
                        // silences a real fault.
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
                        // Same split as the inbound loop: an ended wait finishes the loop quietly,
                        // any other fault while waiting finishes it and is reported once by the
                        // funnel, and one packet's unexpected fault is reported with the queue
                        // carrying on.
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
                        // Library rejected: too short to frame, undecryptable, an unregistered
                        // type, a field reader that said no. The library released the segment
                        // before handing back this outcome, so this branch reports only —
                        // releasing again would hand the pool the same slot twice.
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
                        // Three different refusals share this reason — no slot, a field writer that
                        // said no, an encryptor that said no — and which one it was changes what the
                        // application does next (wait, or stop sending that packet type, or replace
                        // its key), so the library's own code travels with it.
                        owner.RaisePacketDropped(new PacketDropInfo(peerId, packet, PacketDropDirection.Outbound,
                            PacketDropReason.SerializeFailed, error));
                        return;
                    }
                    if (!peer.EnqueueSend(packet, segment.Value, packet.PacketSize))
                    {
                        // The peer was there a moment ago, so the refusal is either its send
                        // queue or the socket underneath it; ask which, and say that.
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
