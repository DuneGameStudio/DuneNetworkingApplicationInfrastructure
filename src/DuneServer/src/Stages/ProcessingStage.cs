using System;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using DuneApplication.Pipeline;
using DunePresentation.Packet.Interfaces;

namespace DuneServer
{
    public partial class DuneServerPipeline
    {
        internal static class ProcessingStage
        {
            public static async Task RunLoop(DuneServerPipeline owner, CancellationToken token)
            {
                var reader = owner._processChannel.Reader;

                try
                {
                    while (!token.IsCancellationRequested)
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
                                ProcessPacket(owner, item.PeerId, item.Packet, item.Handler);
                            }
                            catch (Exception ex)
                            {
                                owner.LogPipelineError("ProcessingLoop", item.PeerId, ex);
                            }
                        }
                    }
                }
                finally
                {
                    while (reader.TryRead(out _)) { }
                }
            }

            internal static void ProcessPacket(DuneServerPipeline owner, Guid peerId, IPacket packet, Action<IPacket> handler)
            {
                var hook = owner._packetHandler;
                if (hook != null && hook(peerId, packet))
                    return;

                try
                {
                    handler(packet);
                }
                catch (Exception ex)
                {
                    owner.LogPipelineError("ProcessPacket", peerId, ex);
                }
            }
        }
    }
}