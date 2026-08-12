using System;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using DuneApplication.Peer;

namespace DuneServer
{
    public partial class DuneServerPipeline
    {
        /// <summary>
        /// Supervisor loop: waits on the supervisor channel and, when signaled, arms a peer's
        /// receive or starts its send loop. Never polls — only acts on demand.
        /// </summary>
        private static class SupervisorStage
        {
            public static async Task RunLoop(DuneServerPipeline owner, CancellationToken token)
            {
                var reader = owner._supervisorChannel.Reader;
                try
                {
                    while (await reader.WaitToReadAsync(token).ConfigureAwait(false))
                    {
                        while (reader.TryRead(out var work))
                        {
                            try
                            {
                                var peer = owner._peerManager.GetPeer(work.PeerId);
                                if (!(peer is DuneManagedPeer managed) || !managed.IsConnected)
                                    continue;

                                switch (work.Kind)
                                {
                                    case SupervisorWorkKind.ReArmReceive:
                                        managed.ArmReceive();
                                        break;
                                }
                            }
                            catch (Exception ex)
                            {
                                owner.LogPipelineError("Supervisor", work.PeerId, ex);
                            }
                        }
                    }
                }
                catch (OperationCanceledException) { }
                catch (ChannelClosedException) { }
            }
        }
    }
}