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

        // Serializes Start against Stop and against a reconnect Start: both swap the
        // generation and the CTS, and they may run on different pool threads (connect
        // vs disconnect). The receive-side code paths — the transport event handlers
        // and the processing loop — read NO fields of this class: they run entirely
        // against the ReceiveGeneration snapshot handed to them at attach time. That
        // is the structural fix for the torn-read races the mutable fields used to
        // allow (Stop nulling the current peer between a handler's null-check and its
        // use, throwing a null-reference exception onto the socket-completion thread
        // and into the loop's drain).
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

        // Reporting is the server pipeline's shape too — both live in PipelineReports so a
        // dropped packet means the same thing whichever half of the application it came from.
        private void RaisePacketDropped(PacketDropInfo info) => PipelineReports.Raise(PacketDropped, info);

        private void LogPipelineError(string stage, Guid peerId, Exception ex) => PipelineReports.Log(ErrorSink, stage, peerId, ex);

        // The immutable per-generation snapshot every receive-path decision runs on.
        // Created in Start with its own event delegates (which capture the generation
        // itself, never a field of the pipeline) and never mutated afterwards, except
        // the Completed flag — written once, under the lifecycle lock, before the
        // channel closes.
        //
        // This is what makes the two structural guarantees hold by construction:
        //   1. A late callback from an old connection invokes the OLD generation's
        //      delegate, so it lands on the old generation's completed channel: the
        //      segment is released and reported as PipelineStopped against the correct
        //      peer id. A stale generation can never deliver into a newer connection's
        //      queue.
        //   2. No receive-path code can observe null or half-swapped state during a
        //      Stop or a reconnect Start: everything it touches was fixed at attach.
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

            // Start/Stop only (under the lifecycle lock): a channel's Complete() is
            // not idempotent, so the retire path tracks whether it already ran.
            // Written (1) BEFORE Complete() so any refusal caused by completion is
            // already labelled; read volatile by Deliver to pick the honest reason.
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
                // Start/Stop is a re-entrant pair: clear the one-shot stop flag so a restarted
                // pipeline (reconnect) can be stopped again. Without this, the second Stop was
                // a no-op and the restarted loop could never be stopped.
                _stopped = 0;

                // Retire the previous generation, if any (a reconnect Start, or a Start
                // whose Stop already detached — unsubscribing a detached delegate is a
                // no-op): unsubscribe its own delegates from its own transport and close
                // its channel so its loop drains and exits. Detaching from the stored
                // transport reference cannot throw — the old code re-resolved the
                // transport through the current peer inside a try/catch and could still
                // miss a generation whose transport had been swapped.
                var previous = _generation;
                if (previous != null)
                {
                    Detach(previous);
                    CompleteChannel(previous);
                }

                // Cancel, never Dispose, the previous CTS: its loop (and the previous
                // managed peer's ArmReceive/ArmSend tasks) may still be observing the
                // token. A disposed CTS under a live consumer risks ObjectDisposedException
                // on registration; a cancelled one never does. The retired CTS is plain
                // garbage — no WaitHandle is ever created, so it costs nothing to GC.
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

                // The loop is bound to this generation by value (the snapshot is the
                // parameter): a slow-starting old loop can never wake up and read the new
                // generation's channel, and two readers on a SingleReader channel is a
                // contract violation. No token at the Run level: if the CTS is cancelled
                // before the task even starts, Task.Run(..., token) returns an already-
                // Canceled task that never runs — and the drain in ProcessLoop must
                // always run, because every queued segment owns pooled memory.
                _processTask = StartProcessLoop(generation);
            }
        }

        private void Deliver(ReceiveGeneration generation, Segment segment)
        {
            if (generation.Managed.IsConnected)
                generation.Managed.ArmReceive();

            if (!generation.Channel.Writer.TryWrite(segment))
            {
                // The segment could not be queued: return it to the pool and report the
                // drop with the reason the queue itself shows — an open but full channel
                // is QueueFull, a completed (stopped or retired) channel or a stopped or
                // disposed pipeline is PipelineStopped. The generation carries its peer
                // id, so a late callback racing a Stop still reports honestly.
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
                    // This generation was retired: an ending, not a fault.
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
                    // The wait and the work are guarded separately, as in the server's stages: an
                    // ended wait (this generation cancelled, its queue closed on a Stop or a
                    // reconnect) finishes the loop quietly, anything else unwinds through this
                    // loop's drain to the funnel in StartProcessLoop and is reported once there,
                    // and one packet's unexpected fault is reported with the rest of the queue
                    // still getting read. A client that stops decoding one packet must not become
                    // a connection that receives nothing.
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
                // The drain runs on every exit path — completion, cancellation, or an
                // unexpected fault: each queued segment owns pooled memory released here.
                while (reader.TryRead(out var segment))
                {
                    segment.Release();
                }
            }
        }

        // The inbound counterpart of the server pipeline's ProcessInbound: one method
        // owns every outcome for one received segment, so each failure mode has both a
        // named drop report and a defined segment ownership.
        private void ProcessInbound(ReceiveGeneration generation, Segment segment)
        {
            var peerId = generation.Managed.PeerId;

            try
            {
                var (result, error) = generation.Peer.DecryptAndDeserialize(segment);
                if (!result.HasValue)
                {
                    // Library rejected: too short to frame, undecryptable, an
                    // unregistered type, a field reader that said no. The library
                    // released the segment to the pool before handing back this
                    // outcome (its contract) — this branch must NOT release it
                    // again, only report it.
                    RaisePacketDropped(new PacketDropInfo(peerId, null, PacketDropDirection.Inbound,
                        PacketDropReason.Rejected, error));
                    return;
                }

                // User handler: catch and log, matching the server's policy (don't swallow).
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
                // User codec code (encryptor, factory, field reader) threw mid-decode,
                // breaking the library's never-throw contract. Hand the segment back to
                // the pool — release is idempotent, so this is correct whether the throw
                // happened before or after the library's own release — log the exception
                // and report the drop. The loop stays alive: one peer's broken codec
                // must not tear down the client's receiving.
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
            // Guard and action are one critical section (see _lifecycleLock); the CTS
            // and generation touched here are the ones a racing Start may be swapping.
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
                // The generation snapshot is deliberately NOT cleared: an invocation
                // already in flight carries this generation's delegate and must still
                // report its segment honestly against this peer (as PipelineStopped).
                // Nulling shared state under a live handler is exactly what the old
                // mutable-field design raced on.
            }
        }

        /// <summary>
        /// <see cref="Stop"/>, then waits for the processing loop to come out of it, so that on
        /// return nothing of this pipeline is still running and its buffers are back in the pool.
        /// </summary>
        public async Task StopAsync()
        {
            Stop();
            // Read once, and read it as Start wrote it: the field belongs to the generation a
            // racing Start may be replacing, and a stale null here would quietly skip the wait
            // the caller asked for.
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
