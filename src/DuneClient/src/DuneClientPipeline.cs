using System;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Pipeline;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer.Interfaces;
using DuneTransport.BufferManager;
using DuneTransport.Transport;
using DuneTransport.Transport.Interface;

namespace DuneClient
{
    /// <summary>
    /// The client's inbound path: a queue per connection generation, one loop that decrypts,
    /// deserializes and hands the packet to the application, and the reports that say when
    /// traffic did not arrive.
    /// </summary>
    /// <remarks>
    /// <para>
    /// One instance serves several generations in sequence (every reconnect is a generation),
    /// which is why everything the receive path touches is a per-generation snapshot rather than
    /// a field of this pipeline: a callback from a socket that has already been replaced has to
    /// land on its own retired queue and report its own peer, never the next connection's.
    /// </para>
    /// <para>
    /// Nothing here is tied to a particular thread — the transport's callbacks run on whatever
    /// thread a delivery happens on, the application's handler runs on this pipeline's loop. A
    /// handler that throws is reported to <see cref="ErrorSink"/> and the loop carries on: one
    /// broken packet does not end the connection's inbound traffic.
    /// </para>
    /// </remarks>
    public sealed class DuneClientPipeline : IDisposable
    {
        private CancellationTokenSource _cts = new CancellationTokenSource();
        private Task? _processTask;
        private ReceiveGeneration? _generation;
        private int _stopped;
        private int _disposed;

        private readonly object _lifecycleLock = new object();

        /// <summary>
        /// Where a decoded packet goes.
        /// </summary>
        /// <remarks>
        /// Runs on this pipeline's loop, so a slow handler holds up everything this connection
        /// has not decoded yet; a handler that throws is reported to <see cref="ErrorSink"/>, and
        /// the packet is not retried.
        /// </remarks>
        public Action<IPacket>? PacketHandler { get; set; }

        /// <summary>
        /// Raised for every packet that was lost on its way through this pipeline, with the
        /// reason. A consumer watching only this sees the whole picture, because losses noticed
        /// elsewhere reach the same event through <see cref="ReportDrop"/>.
        /// </summary>
        public event Action<PacketDropInfo>? PacketDropped;

        /// <summary>
        /// Where exceptions this pipeline caught are announced: the stage that caught it, the
        /// peer it belonged to, and the exception. An observer that throws is contained.
        /// </summary>
        public Action<string, Guid, Exception>? ErrorSink { get; set; }

        /// <summary>
        /// Entry point for a drop this pipeline did not observe itself — a packet the send engine
        /// discarded, or anything else that lost traffic belonging to this pipeline's connections.
        /// Every drop reaches the application through one event, whichever component noticed it, so
        /// a consumer counting or alerting on <see cref="PacketDropped"/> sees the whole picture
        /// rather than the part that happened to flow through these loops.
        /// </summary>
        public void ReportDrop(PacketDropInfo info) => RaisePacketDropped(info);

        private void RaisePacketDropped(PacketDropInfo info) => PipelineReports.Raise(PacketDropped, info);

        private void LogPipelineError(string stage, Guid peerId, Exception ex) => PipelineReports.Log(ErrorSink, stage, peerId, ex);

        private sealed class ReceiveGeneration
        {
            public ReceiveGeneration(DuneClientPipeline owner, DuneManagedPeer managed, ITransport transport,
                Channel<Segment> channel, CancellationToken token)
            {
                Managed = managed;
                Peer = managed.Peer;
                Transport = transport;
                Channel = channel;
                Token = token;
                OnPacketReceived = (t, segment) => owner.Deliver(this, segment);
                OnReceiveFailed = (t, error) => owner.DeliverFailure(this, error);
            }

            public DuneManagedPeer Managed { get; }
            public IPeer Peer { get; }
            public ITransport Transport { get; }
            public Channel<Segment> Channel { get; }
            public CancellationToken Token { get; }
            public Action<ITransport, Segment> OnPacketReceived { get; }
            public Action<ITransport, TransportError> OnReceiveFailed { get; }

            internal int Completed;
        }

        /// <summary>
        /// Takes over the inbound path of a newly connected peer: retires the generation this
        /// pipeline was serving, wires this one's callbacks, arms its first read and starts its
        /// processing loop.
        /// </summary>
        /// <remarks>
        /// Called once per connection, by the client that owns this pipeline, while that client
        /// holds its own lock — so a peer that closes immediately after the accept is fully
        /// settled before this returns, and the generation retired here is one the disconnect
        /// path has already given up on.
        /// </remarks>
        public void Start(DuneManagedPeer managedPeer)
        {
            if (Volatile.Read(ref _disposed) != 0) return;

            lock (_lifecycleLock)
            {
                _stopped = 0;

                var previous = _generation;
                if (previous != null)
                {
                    Detach(previous);
                    CompleteChannel(previous);
                }

                _cts.Cancel();
                _cts = new CancellationTokenSource();

                var token = _cts.Token;
                managedPeer.ConfigurePipeline(token);

                var channel = Channel.CreateBounded<Segment>(new BoundedChannelOptions(1024)
                    { SingleReader = true, SingleWriter = false, FullMode = BoundedChannelFullMode.Wait });
                var generation = new ReceiveGeneration(this, managedPeer,
                    managedPeer.Peer.Connection.Transport, channel, token);
                _generation = generation;

                generation.Transport.OnPacketReceived += generation.OnPacketReceived;
                generation.Transport.OnPacketReceiveFailed += generation.OnReceiveFailed;

                managedPeer.ArmReceive();

                _processTask = StartProcessLoop(generation);
            }
        }

        private void Deliver(ReceiveGeneration generation, Segment segment)
        {
            if (generation.Managed.IsConnected)
                generation.Managed.ArmReceive();

            if (!generation.Channel.Writer.TryWrite(segment))
            {
                segment.Release();

                var stopping = Volatile.Read(ref generation.Completed) != 0
                    || Volatile.Read(ref _stopped) != 0
                    || Volatile.Read(ref _disposed) != 0;
                RaisePacketDropped(new PacketDropInfo(generation.Managed.PeerId, null,
                    PacketDropDirection.Inbound,
                    PipelineReports.ReasonForRefusal(stopping)));
            }
        }

        private void DeliverFailure(ReceiveGeneration generation, TransportError error)
        {
            if (!DuneManagedPeer.IsRecoverableReceiveError(error)) return;
            if (generation.Managed.IsConnected)
                generation.Managed.ArmReceive();
        }

        /// <summary>
        /// Runs one generation's process loop under the same guard the server's pipeline uses:
        /// whatever escapes the loop is reported once through <see cref="ErrorSink"/> and the task
        /// ends COMPLETED rather than faulted. A retired generation's loop task is not waited on by
        /// anything once a reconnect has replaced it, so a fault left on it would surface in the
        /// host process as an unobserved task exception. Same reasoning as
        /// DuneServerPipeline.StartLoop.
        /// </summary>
        private Task StartProcessLoop(ReceiveGeneration generation)
        {
            return Task.Run(async () =>
            {
                try
                {
                    await ProcessLoop(generation).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                }
                catch (Exception ex)
                {
                    LogPipelineError("ProcessLoop", generation.Managed.PeerId, ex);
                }
            });
        }

        private async Task ProcessLoop(ReceiveGeneration generation)
        {
            var reader = generation.Channel.Reader;
            var token = generation.Token;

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

                    while (reader.TryRead(out var segment))
                    {
                        try
                        {
                            ProcessInbound(generation, segment);
                        }
                        catch (Exception ex)
                        {
                            LogPipelineError("ProcessLoop", generation.Managed.PeerId, ex);
                        }
                    }
                }
            }
            catch (OperationCanceledException) { }
            catch (ChannelClosedException) { }
            finally
            {
                while (reader.TryRead(out var segment))
                {
                    segment.Release();
                }
            }
        }

        private void ProcessInbound(ReceiveGeneration generation, Segment segment)
        {
            var peerId = generation.Managed.PeerId;

            try
            {
                var (result, error) = generation.Peer.DecryptAndDeserialize(segment);
                if (!result.HasValue)
                {
                    RaisePacketDropped(new PacketDropInfo(peerId, null, PacketDropDirection.Inbound,
                        PacketDropReason.Rejected, error));
                    return;
                }

                try
                {
                    PacketHandler?.Invoke(result.Value.Packet);
                }
                catch (Exception ex)
                {
                    LogPipelineError("PacketHandler", peerId, ex);
                }
            }
            catch (Exception ex)
            {
                segment.Release();
                LogPipelineError("ProcessInbound", peerId, ex);
                RaisePacketDropped(new PacketDropInfo(peerId, null, PacketDropDirection.Inbound,
                    PacketDropReason.DeserializeFailed));
            }
        }

        private static void Detach(ReceiveGeneration generation)
        {
            generation.Transport.OnPacketReceived -= generation.OnPacketReceived;
            generation.Transport.OnPacketReceiveFailed -= generation.OnReceiveFailed;
        }

        private static void CompleteChannel(ReceiveGeneration generation)
        {
            if (Volatile.Read(ref generation.Completed) != 0) return;
            Volatile.Write(ref generation.Completed, 1);
            generation.Channel.Writer.Complete();
        }

        /// <summary>
        /// Stops the live generation: its callbacks are detached, its queue is closed so its loop
        /// drains and exits, and its token is cancelled. Idempotent, until a further
        /// <see cref="Start"/>.
        /// </summary>
        /// <remarks>
        /// Only requests the stop — <see cref="StopAsync"/> is what waits for the loop. Buffers
        /// already queued are released by the loop's own drain rather than here, so a caller that
        /// does not wait still cannot strand pooled memory.
        /// </remarks>
        public void Stop()
        {
            lock (_lifecycleLock)
            {
                if (_stopped == 1)
                    return;
                _stopped = 1;

                var generation = _generation;
                if (generation != null)
                {
                    Detach(generation);
                    CompleteChannel(generation);
                }

                _cts.Cancel();
            }
        }

        /// <summary>
        /// <see cref="Stop"/>, then waits for the processing loop to come out of it, so that on
        /// return nothing of this pipeline is still running and its buffers are back in the pool.
        /// </summary>
        public async Task StopAsync()
        {
            Stop();
            var pending = Volatile.Read(ref _processTask);
            if (pending != null)
                await pending.ConfigureAwait(false);
        }

        /// <summary>
        /// Stops the pipeline and marks it dead: a later <see cref="Start"/> does nothing.
        /// </summary>
        /// <remarks>
        /// The shutdown source is cancelled, never disposed. The loop and this peer's deferred
        /// receive re-arms may still be observing its token, and a disposed source under a live
        /// consumer throws where a cancelled one only stops them; nothing here ever forces the
        /// source's wait handle into existence, so leaving it undisposed costs its own memory and
        /// nothing else.
        /// </remarks>
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
            Stop();
        }
    }
}
