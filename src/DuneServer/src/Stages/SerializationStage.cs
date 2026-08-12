using System;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DunePresentation.Packet.Interfaces;
using DuneTransport.BufferManager;

namespace DuneServer
{
    public partial class DuneServerPipeline
    {
        /// <summary>
        /// Serialization thread: handles both inbound (decrypt/deserialize) and outbound
        /// (serialize/encrypt). Inbound → ProcessChannel. Outbound → per-peer send queue via
        /// <see cref="DuneManagedPeer.EnqueueSend"/>, which wakes the supervisor to start the
        /// peer's send loop.
        /// </summary>
        internal static class SerializationStage
        {
            public static async Task RunLoop(DuneServerPipeline owner, CancellationToken token)
            {
                var deserializeReader = owner._deserializeChannel.Reader;
                var serializeReader = owner._serializeChannel.Reader;

                while (!token.IsCancellationRequested)
                {
                    try
                    {
                        // Wait for data on either channel
                        var inboundTask = deserializeReader.WaitToReadAsync(token).AsTask();
                        var outboundTask = serializeReader.WaitToReadAsync(token).AsTask();

                        await Task.WhenAny(inboundTask, outboundTask).ConfigureAwait(false);

                        // Drain both channels — TryRead is non-blocking and returns false if empty.
                        bool gotInbound = false;
                        bool gotOutbound = false;

                        while (deserializeReader.TryRead(out var inItem))
                        {
                            gotInbound = true;
                            ProcessInbound(owner, inItem.Item1, inItem.Item2);
                        }

                        while (serializeReader.TryRead(out var outItem))
                        {
                            gotOutbound = true;
                            ProcessOutbound(owner, outItem.Item1, outItem.Item2);
                        }

                        // If both returned nothing, channels are likely completed — avoid a tight spin.
                        if (!gotInbound && !gotOutbound)
                            break;
                    }
                    catch (OperationCanceledException)
                    {
                        break;
                    }
                    catch (Exception ex)
                    {
                        owner.LogPipelineError("SerializationLoop", Guid.Empty, ex);
                    }
                }

                // Drain remaining items
                DrainInbound(owner);
                DrainOutbound(owner);
            }

            internal static void ProcessInbound(DuneServerPipeline owner, Guid peerId, Segment segment)
            {
                var peer = owner._peerManager.GetPeer(peerId);
                if (peer == null || !peer.IsConnected)
                {
                    segment.Release();
                    return;
                }

                try
                {
                    var result = peer.Peer.DecryptAndDeserialize(segment);
                    if (result.HasValue)
                    {
                        var packet = result.Value.Packet;
                        var handler = result.Value.Handler;
                        owner._processChannel.Writer.TryWrite(new ValueTuple<Guid, IPacket, Action<IPacket>>(peerId, packet, handler));
                    }
                }
                catch (Exception ex)
                {
                    segment.Release();
                    owner.LogPipelineError("ProcessInbound", peerId, ex);
                }
            }

            internal static void ProcessOutbound(DuneServerPipeline owner, Guid peerId, IPacket packet)
            {
                var peer = owner._peerManager.GetPeer(peerId);
                if (peer == null || !peer.IsConnected)
                    return;

                try
                {
                    var segment = peer.Peer.SerializeAndEncrypt(packet);
                    if (segment.SegmentIndex != 0)
                    {
                        // Route into the peer's per-peer send queue. EnqueueSend wakes the supervisor
                        // (via the injected notify callback) to start the send loop if it's idle.
                        peer.EnqueueSend(packet, segment, packet.PacketSize);
                    }
                    // On serialize failure, Peer.OnSerializeFailed fires; segment already released.
                }
                catch (Exception ex)
                {
                    owner.LogPipelineError("ProcessOutbound", peerId, ex);
                }
            }

            private static void DrainInbound(DuneServerPipeline owner)
            {
                while (owner._deserializeChannel.Reader.TryRead(out var item))
                    item.Item2.Release();
            }

            private static void DrainOutbound(DuneServerPipeline owner)
            {
                // Outbound packets have no segment yet (serialization was never attempted); nothing to release.
                while (owner._serializeChannel.Reader.TryRead(out var _)) { }
            }
        }
    }
}