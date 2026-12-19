using System;

namespace DuneApplication.Pipeline
{
    /// <summary>
    /// The two ways a pipeline tells the application that traffic went wrong — a lost packet and
    /// a caught exception — written once so the client's pipeline and the server's mean exactly
    /// the same thing by a report.
    /// </summary>
    /// <remarks>
    /// Both are built to be called from anywhere, including a socket-completion thread or a stage
    /// loop that has nowhere to put an exception. An application's own observer that throws is
    /// contained here: the component reporting lost traffic must not be the component taken down
    /// by the report, and a first observer that throws must not stop the later ones from hearing
    /// about it.
    /// </remarks>
    public static class PipelineReports
    {
        /// <summary>Announces a lost packet, if anyone is listening.</summary>
        public static void Raise(Action<PacketDropInfo>? dropped, PacketDropInfo info)
        {
            if (dropped == null) return;
            try
            {
                dropped(info);
            }
            catch
            {
            }
        }

        /// <summary>
        /// Announces an exception a pipeline caught, if anyone is listening. Named for the stage
        /// that caught it, which is what makes the report findable in a server with four loops.
        /// </summary>
        public static void Log(Action<string, Guid, Exception>? sink, string stage, Guid peerId, Exception exception)
        {
            if (sink == null) return;
            try
            {
                sink(stage, peerId, exception);
            }
            catch
            {
            }
        }

        /// <summary>
        /// Why a queue refused a packet: the pipeline is coming down, or the queue is under
        /// pressure. Worth telling apart — the first is the application's own doing, the second
        /// is load it has to react to.
        /// </summary>
        public static PacketDropReason ReasonForRefusal(bool pipelineIsStopping) =>
            pipelineIsStopping ? PacketDropReason.PipelineStopped : PacketDropReason.QueueFull;
    }
}
