using System;
using System.Threading;
using System.Threading.Tasks;
using DunePresentation.Peer;

namespace DuneServer
{
    public partial class DuneServerPipeline
    {
        /// <summary>
        /// Connection thread: semaphore-gated active accept loop.
        /// The thread owns the accept lifecycle — callbacks only signal via semaphore.
        /// </summary>
        private static class ConnectionStage
        {
            public static async Task RunLoop(DuneServerPipeline owner, PeerServer peerServer, CancellationToken token)
            {
                try
                {
                    while (!token.IsCancellationRequested)
                    {
                        // Wait for signal that it's safe to accept (initial prime or post-accept)
                        await owner._acceptSemaphore.WaitAsync(token).ConfigureAwait(false);

                        try
                        {
                            peerServer.AcceptConnection();
                        }
                        catch
                        {
                            // Accept threw — release semaphore so we retry after a brief delay
                            owner._acceptSemaphore.Release();
                            await Task.Delay(10, token).ConfigureAwait(false);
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