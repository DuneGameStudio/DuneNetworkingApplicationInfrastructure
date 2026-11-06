using System;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using DuneApplication.RequestResponse.Interfaces;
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
                var sweepInterval = TimeSpan.FromMilliseconds(100);
                var lastSweep = DateTime.UtcNow;

                try
                {
                    while (!token.IsCancellationRequested)
                    {
                        try
                        {
                            var readTask = reader.WaitToReadAsync(token).AsTask();
                            var delayTask = Task.Delay(sweepInterval, token);
                            var winner = await Task.WhenAny(readTask, delayTask).ConfigureAwait(false);

                            while (reader.TryRead(out var item))
                            {
                                var peerId = item.Item1;
                                var packet = item.Item2;
                                var handler = item.Item3;
                                ProcessPacket(owner, peerId, packet, handler);
                            }

                            var now = DateTime.UtcNow;
                            if (now - lastSweep >= sweepInterval)
                            {
                                lastSweep = now;
                                owner._correlatorManager.SweepTimeouts(new DateTimeOffset(now));
                            }

                            if (winner == readTask && readTask.IsCompletedSuccessfully && !readTask.Result)
                                break;
                        }
                        catch (OperationCanceledException)
                        {
                            break;
                        }
                        catch (Exception ex)
                        {
                            owner.LogPipelineError("ProcessingLoop", Guid.Empty, ex);
                        }
                    }
                }
                finally
                {
                    // Runs on every exit path, including an unexpected fault. (Items are
                    // packets, not segments — nothing to release, but the drain keeps the
                    // channel empty for whatever reads it next.)
                    while (reader.TryRead(out var item)) { }
                }
            }

            internal static void ProcessPacket(DuneServerPipeline owner, Guid peerId, IPacket packet, Action<IPacket> handler)
            {
                if (owner._packetHandler != null && owner._packetHandler(peerId, packet))
                    return;

                if (packet is ICorrelatedPacket correlatedPacket)
                {
                    var correlator = owner._correlatorManager.TryGetCorrelator(peerId);
                    if (correlator != null)
                    {
                        correlator.OnResponse(correlatedPacket);
                        return; 
                    }
                }

                try
                {
                    handler?.Invoke(packet);
                }
                catch (Exception ex)
                {
                    owner.LogPipelineError("ProcessPacket", peerId, ex);
                }
            }
        }
    }
}