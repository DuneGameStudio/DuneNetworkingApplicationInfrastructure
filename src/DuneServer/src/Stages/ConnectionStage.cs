using System;
using System.Threading;
using System.Threading.Tasks;
using DunePresentation.Peer;

namespace DuneServer
{
    public partial class DuneServerPipeline
    {
        private static class ConnectionStage
        {
            public static async Task RunLoop(DuneServerPipeline owner, PeerServer peerServer, CancellationToken token)
            {
                int backoffMs = 10;

                try
                {
                    while (!token.IsCancellationRequested)
                    {
                        await owner._acceptSemaphore.WaitAsync(token).ConfigureAwait(false);

                        try
                        {
                            peerServer.AcceptConnection();
                            backoffMs = 10;
                        }
                        catch
                        {
                            owner._acceptSemaphore.Release();
                            await Task.Delay(backoffMs, token).ConfigureAwait(false);
                            backoffMs = Math.Min(backoffMs * 2, 1000);
                        }
                    }
                }
                catch (OperationCanceledException) { }
            }

            public static void OnPeerServerConnected(DuneServerPipeline owner) => owner._acceptSemaphore.Release();

            public static void OnPeerServerAcceptFailed(DuneServerPipeline owner) => owner._acceptSemaphore.Release();
        }
    }
}
