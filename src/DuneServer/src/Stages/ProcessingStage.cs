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
                        // The wait is guarded apart from the work, which closes two holes at once.
                        // The shape this replaced had a single catch-all around the wait that logged
                        // and continued: a queue completed WITH an error throws on every wait from
                        // then on, for the life of the process, so that loop reported hot forever.
                        // So an ordinary close (which returns false) and a cancel leave quietly, and
                        // anything else unwinds out of here to the funnel that started this loop
                        // (see StartLoop): this loop's drain runs as it unwinds, the fault is
                        // reported once, and no loop task ends faulted. Where the distinction is
                        // worth having, reader.Completion still says whether the queue was closed
                        // with a reason — an ending — or this was a genuine fault.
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
                    // Runs on every exit path, including an unexpected fault. (Items are
                    // packets, not segments — nothing to release, but the drain keeps the
                    // channel empty for whatever reads it next.)
                    while (reader.TryRead(out _)) { }
                }
            }

            internal static void ProcessPacket(DuneServerPipeline owner, Guid peerId, IPacket packet, Action<IPacket> handler)
            {
                // Read the field once. A null-test on the field followed by a call through it
                // re-reads it, and a caller that cleared it in between — an application taking
                // its hook away while packets are in flight — is then a null reference on the
                // processing loop, which is not the loop's fault to take.
                var hook = owner._packetHandler;
                if (hook != null && hook(peerId, packet))
                    return;

                try
                {
                    // The handler comes from the packet registry, which never hands out a null
                    // one: calling through it directly says so, where `?.` would have quietly
                    // swallowed a registry bug as a packet nobody handled.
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