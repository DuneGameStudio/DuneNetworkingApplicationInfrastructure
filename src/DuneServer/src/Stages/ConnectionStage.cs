using System;
using System.Threading;
using System.Threading.Tasks;
using DunePresentation.Peer;

namespace DuneServer
{
    public partial class DuneServerPipeline
    {
        // Keeps exactly one accept armed. The token for it is handed out by the pipeline
        // (ArmAccept) and returned here by whichever event ends an accept — a connection, or a
        // refused one — so there is never a second accept in flight, and never a moment where no
        // accept is waiting either.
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
                            // Whatever it was, this thread cannot fix it by trying again at
                            // once: give the token back so the next event can ask for an accept,
                            // and wait, doubling the wait up to a second, so a listener that is
                            // refusing every accept costs a loop rather than the machine.
                            owner._acceptSemaphore.Release();
                            await Task.Delay(backoffMs, token).ConfigureAwait(false);
                            backoffMs = Math.Min(backoffMs * 2, 1000);
                        }
                    }
                }
                catch (OperationCanceledException) { }
            }

            // Both events mean "that accept is finished, you may arm another": one connection
            // taken, or one refusal. Nothing is skipped and nothing is doubled — the semaphore
            // holds at most one token, so a release nobody waited for is the permission the next
            // turn of the loop was owed anyway.
            public static void OnPeerServerConnected(DuneServerPipeline owner) => owner._acceptSemaphore.Release();

            public static void OnPeerServerAcceptFailed(DuneServerPipeline owner) => owner._acceptSemaphore.Release();
        }
    }
}
