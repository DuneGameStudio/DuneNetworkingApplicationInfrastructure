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
        /// <summary>
        /// Processing thread: dequeues deserialized packets, executes business logic, enqueues
        /// responses to the serialize channel. Also sweeps correlator timeouts periodically.
        /// </summary>
        internal static class ProcessingStage
        {
            public static async Task RunLoop(DuneServerPipeline owner, CancellationToken token)
            {
                var reader = owner._processChannel.Reader;
                var timeoutCheckInterval = TimeSpan.FromMilliseconds(100);
                var lastTimeoutCheck = DateTime.UtcNow;

                while (!token.IsCancellationRequested)
                {
                    try
                    {
                        if (await reader.WaitToReadAsync(token).ConfigureAwait(false))
                        {
                            while (reader.TryRead(out var item))
                            {
                                var peerId = item.Item1;
                                var packet = item.Item2;
                                var handler = item.Item3;
                                ProcessPacket(owner, peerId, packet, handler);
                            }
                        }

                        // Periodic timeout processing for all correlators
                        var now = DateTime.UtcNow;
                        if (now - lastTimeoutCheck >= timeoutCheckInterval)
                        {
                            lastTimeoutCheck = now;
                            var nowOffset = new DateTimeOffset(now);
                            owner._correlatorManager.SweepTimeouts(nowOffset);
                        }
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

                // Drain remaining
                while (reader.TryRead(out var item)) { /* packet dropped */ }
            }

            /// <summary>
            /// Routes a deserialized packet: extension point, correlator lookup, then registered handler.
            /// Correlated packets with no correlator fall through to the handler (instead of being swallowed).
            /// </summary>
            internal static void ProcessPacket(DuneServerPipeline owner, Guid peerId, IPacket packet, Action<IPacket> handler)
            {
                // Extension point: derived server classes can intercept packets before
                // correlator lookup and handler invocation
                if (owner._packetHandler != null && owner._packetHandler(peerId, packet))
                    return;

                if (packet is ICorrelatedPacket correlatedPacket)
                {
                    var correlator = owner._correlatorManager.TryGetCorrelator(peerId);
                    if (correlator != null)
                    {
                        correlator.OnResponse(correlatedPacket);
                        return; // consumed by correlator — skip the normal handler
                    }
                    // No correlator available (e.g., peer disconnecting) — fall through to handler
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