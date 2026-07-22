using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using DuneApplication.Peer.Interfaces;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer.Interfaces;
using DuneTransport.BufferManager;
using DuneTransport.Transport.Interface;

namespace DuneApplication.Peer
{
    /// <summary>
    /// Managed peer implementation that wraps an <see cref="IPeer"/> with identity, metadata,
    /// and the callback-chained send/receive loops.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The send loop drains a per-peer bounded outbound queue and transmits packets one at a
    /// time, awaiting <c>Transport.OnPacketSent</c> between sends. This preserves per-peer
    /// send ordering and respects the transport's single-flight contract
    /// (<c>TransportError.SendAlreadyPending</c>). The loop self-terminates when the queue
    /// drains and is restarted by the owning pipeline's supervisor on demand — so no Task
    /// lingers while the peer is idle.
    /// </para>
    /// <para>
    /// <see cref="ArmReceive"/> arms the initial receive offloaded to a Task so SAEA cannot
    /// complete synchronously on the arming thread. While data flows, the receive is re-armed
    /// inside the <c>OnPacketReceived</c> callback (self-chaining); the supervisor only calls
    /// <see cref="ArmReceive"/> again when a recoverable failure stops the loop.
    /// </para>
    /// </remarks>
    public class DuneManagedPeer : IManagedPeer
    {
        private readonly IPeer _peer;
        private readonly Guid _peerId;
        private int _disposed;

        /// <summary>Outbound send queue item: the packet (diagnostics/ownership), its segment, and size.</summary>
        private readonly struct OutboundSendItem
        {
            public OutboundSendItem(IPacket packet, Segment segment, int packetSize)
            {
                Packet = packet;
                Segment = segment;
                PacketSize = packetSize;
            }

            public IPacket Packet { get; }
            public Segment Segment { get; }
            public int PacketSize { get; }
        }

        /// <summary>
        /// Per-peer bounded outbound queue. Backpressured via <c>Wait</c> so a slow client
        /// naturally throttles the serialize stage. Single reader (the send loop); multiple
        /// writers (serialize stage, correlator).
        /// </summary>
        private readonly Channel<OutboundSendItem> _outboundQueue =
            Channel.CreateBounded<OutboundSendItem>(new BoundedChannelOptions(capacity: 64)
            {
                SingleReader = true,
                SingleWriter = false,
                FullMode = BoundedChannelFullMode.Wait
            });

        /// <summary>0/1 guard ensuring at most one send-loop Task is active per peer.</summary>
        private int _sendLoopRunning;
        /// <summary>Maximum consecutive transient retries before releasing the packet and stopping.</summary>
        private const int MaxTransientRetries = 8;
        /// <summary>Brief backoff between transient send retries to avoid a tight loop on a persistently exhausted pool.</summary>
        private static readonly TimeSpan TransientBackoff = TimeSpan.FromMilliseconds(2);

        /// <summary>
        /// Cancellation token supplied by the owning pipeline so shutdown can stop the send
        /// loop and pending <c>WaitToReadAsync</c>.
        /// </summary>
        private CancellationToken _pipelineToken = CancellationToken.None;

        /// <summary>
        /// Callback invoked when new send work is enqueued on an idle peer. The owning pipeline's
        /// supervisor uses it to (re)start the send loop. May be null in test contexts.
        /// </summary>
        private Action<DuneManagedPeer>? _notifySendWork;

        /// <inheritdoc />
        public Guid PeerId => _peerId;

        /// <inheritdoc />
        public IPeer Peer => _peer;

        /// <inheritdoc />
        public bool IsConnected => _peer.IsConnected;

        /// <inheritdoc />
        public DateTime ConnectedAt { get; }

        /// <inheritdoc />
        public TimeSpan Uptime => IsConnected ? DateTime.UtcNow - ConnectedAt : TimeSpan.Zero;

        /// <inheritdoc />
        public IDictionary<string, object?> Metadata { get; } = new System.Collections.Concurrent.ConcurrentDictionary<string, object?>();

        /// <summary>
        /// Creates a new managed peer wrapping the given peer.
        /// </summary>
        /// <param name="peer">The peer to wrap.</param>
        /// <exception cref="ArgumentNullException">Thrown when <paramref name="peer"/> is null.</exception>
        public DuneManagedPeer(IPeer peer)
        {
            _peer = peer ?? throw new ArgumentNullException(nameof(peer));
            _peerId = Guid.NewGuid();
            ConnectedAt = DateTime.UtcNow;
        }

        /// <summary>
        /// Configures the peer's send loop with the owning pipeline's cancellation token and
        /// the supervisor work-available callback. Call once when the peer is wired into a
        /// pipeline, before any <see cref="EnqueueSend"/>/<see cref="ArmReceive"/>.
        /// </summary>
        /// <param name="pipelineToken">Token cancelled on pipeline shutdown.</param>
        /// <param name="notifySendWork">Callback the peer invokes to signal the supervisor that send work is queued.</param>
        public void ConfigurePipeline(CancellationToken pipelineToken, Action<DuneManagedPeer>? notifySendWork)
        {
            _pipelineToken = pipelineToken;
            _notifySendWork = notifySendWork;
        }

        /// <inheritdoc />
        public void EnqueueSend(IPacket packet, Segment segment, int packetSize)
        {
            if (Volatile.Read(ref _disposed) == 1)
            {
                segment.Release();
                return;
            }
            if (!IsConnected)
            {
                segment.Release();
                return;
            }

            var item = new OutboundSendItem(packet, segment, packetSize);
            if (!_outboundQueue.Writer.TryWrite(item))
            {
                // Channel completed (shutdown) — release the segment.
                segment.Release();
                return;
            }

            // Wake the supervisor to (re)start the send loop if it's not already running.
            _notifySendWork?.Invoke(this);
        }

        /// <inheritdoc />
        public void ArmReceive()
        {
            if (Volatile.Read(ref _disposed) == 1) return;
            if (!_peer.IsConnected) return;

            var transport = _peer.Connection.Transport;
            // Offload so the initial ReceiveAsync cannot complete synchronously on the arming
            // thread (avoids reentering inward through the OnPacketReceived callback).
            Task.Run(() =>
            {
                try
                {
                    transport.ReceiveAsync();
                }
                catch (Exception ex)
                {
                    Debug.WriteLine($"ArmReceive | {ex.Message}", "error");
                }
            }, _pipelineToken);
        }

        /// <summary>
        /// Starts the peer's send loop. Called (offloaded) by the supervisor. No-op if a send
        /// loop is already running. The loop self-terminates when the queue drains.
        /// </summary>
        public void StartSendLoop()
        {
            if (Volatile.Read(ref _disposed) == 1) return;
            if (Interlocked.CompareExchange(ref _sendLoopRunning, 1, 0) != 0) return;
            if (!_peer.IsConnected) { _sendLoopRunning = 0; return; }

            // Run the loop on the thread pool; the supervisor invoked us already offloaded, but
            // we detach so the supervisor is never blocked waiting on send completion.
            _ = Task.Run(SendLoopCoreAsync, _pipelineToken);
        }

        /// <summary>
        /// Core send loop: read outstanding items one at a time, send, await completion, repeat.
        /// Self-terminates when the queue drains — sets <see cref="_sendLoopRunning"/> back to 0 and
        /// returns so no Task lingers while the peer is idle. The supervisor / direct caller restarts
        /// the loop when new work arrives.
        /// </summary>
        /// <remarks>
        /// <para>
        /// Race safety for the drain/idle boundary: after draining, the loop clears the flag and
        /// then does one last non-blocking <c>TryRead</c>. If an enqueue landed in the window
        /// between the last read and clearing the flag (where the enqueue's start request would have
        /// been a no-op since the flag was still 1), this trailing read reclaims the flag and keeps
        /// going — no item is stranded. A enqueue that lands after the flag is clear is handled by a
        /// fresh <see cref="StartSendLoop"/> via the same flag's <c>CompareExchange</c>.
        /// </para>
        /// </remarks>
        private async Task SendLoopCoreAsync()
        {
            var reader = _outboundQueue.Reader;
            var transport = _peer.Connection.Transport;

            try
            {
                while (!Volatile.Read(ref _disposed).Equals(1) && _peer.IsConnected)
                {
                    // Wait for the first item of a burst (parked, no spinning, while idle).
                    if (!await reader.WaitToReadAsync(_pipelineToken).ConfigureAwait(false))
                        break; // channel completed (shutdown) or cancelled

                    // Drain the burst non-blockingly. When TryRead returns false the queue is empty.
                    while (reader.TryRead(out var item))
                    {
                        if (!_peer.IsConnected)
                        {
                            item.Segment.Release();
                            continue;
                        }

                        bool keep = await SendOnceAsync(transport, item).ConfigureAwait(false);
                        if (!keep)
                        {
                            // Terminal failure or session ended — stop the loop.
                            Volatile.Write(ref _sendLoopRunning, 0);
                            return;
                        }
                    }

                    // Queue drained. Release the flag, then do one final non-blocking read to close
                    // the drain/idle race: an enqueue that arrived just before this point had its
                    // start-request suppressed (flag was still 1), so we must pick it up ourselves.
                    Volatile.Write(ref _sendLoopRunning, 0);
                    if (!reader.TryRead(out var trailing))
                        return; // genuinely idle — exit, no Task lingers

                    // Reclaim the flag for the trailing item. If someone else already started a fresh
                    // loop (race with their StartSendLoop), put the item back and let them drain it.
                    if (Interlocked.CompareExchange(ref _sendLoopRunning, 1, 0) != 0)
                    {
                        _outboundQueue.Writer.TryWrite(trailing);
                        return;
                    }

                    if (!_peer.IsConnected)
                    {
                        trailing.Segment.Release();
                        Volatile.Write(ref _sendLoopRunning, 0);
                        return;
                    }

                    bool trailingKeep = await SendOnceAsync(transport, trailing).ConfigureAwait(false);
                    if (!trailingKeep)
                    {
                        Volatile.Write(ref _sendLoopRunning, 0);
                        return;
                    }
                    // Loop back: the outer while re-checks the queue for a continued burst.
                }
            }
            catch (OperationCanceledException)
            {
                // Shutdown — remaining queued segments are drained/released in Dispose.
            }
            catch (Exception ex)
            {
                Debug.WriteLine($"SendLoopCore | {ex.Message}", "error");
            }
            finally
            {
                Volatile.Write(ref _sendLoopRunning, 0);
            }
        }

        /// <summary>
        /// Sends a single item, awaiting the transport's completion callback. Returns
        /// <c>true</c> to continue the loop, <c>false</c> to stop (terminal failure).
        /// </summary>
        private async Task<bool> SendOnceAsync(ITransport transport, OutboundSendItem item)
        {
            int transientRetries = 0;
            while (true)
            {
                if (!_peer.IsConnected)
                {
                    item.Segment.Release();
                    return true; // continue draining other queued items
                }

                // The transport fires OnPacketSent / OnPacketSendFailed on a completion thread.
                // Capture the failure code into a slot so the loop thread (here) owns the
                // retry-vs-terminal decision and the retry count — single-threaded counting.
                var failure = new TransportFailureSlot();
                var tcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                Action<ITransport> sentHandler = _ => tcs.TrySetResult(true);
                Action<ITransport, Segment, DuneTransport.Transport.TransportError> failedHandler = (t, seg, err) =>
                {
                    failure.Error = err;
                    tcs.TrySetResult(false);
                };

                transport.OnPacketSent += sentHandler;
                transport.OnPacketSendFailed += failedHandler;

                bool transportAccepted = false;
                try
                {
                    _peer.Send(item.Segment, item.PacketSize);
                    transportAccepted = true;
                }
                catch (Exception ex)
                {
                    Debug.WriteLine($"SendOnce.Send | {ex.Message}", "error");
                    item.Segment.Release();
                    transport.OnPacketSent -= sentHandler;
                    transport.OnPacketSendFailed -= failedHandler;
                    return false; // stop the loop
                }

                bool succeeded;
                if (transportAccepted)
                {
                    succeeded = await tcs.Task.ConfigureAwait(false);
                }
                else
                {
                    succeeded = false;
                }

                transport.OnPacketSent -= sentHandler;
                transport.OnPacketSendFailed -= failedHandler;

                if (succeeded)
                {
                    // Transport released the segment on success — continue the loop.
                    return true;
                }

                // Failed. Terminal errors release + stop; transient errors retry (capped).
                var error = failure.Error;
                if (!IsTransient(error) || !_peer.IsConnected)
                {
                    item.Segment.Release();
                    return false; // stop the loop
                }

                transientRetries++;
                if (transientRetries > MaxTransientRetries)
                {
                    item.Segment.Release();
                    return false; // give up after too many transient retries
                }

                try
                {
                    await Task.Delay(TransientBackoff, _pipelineToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    item.Segment.Release();
                    return false;
                }
                // loop back to retry the same item
            }
        }

        /// <summary>Holds the transport error captured by the send-completion callback.</summary>
        private sealed class TransportFailureSlot
        {
            public DuneTransport.Transport.TransportError Error;
        }

        /// <summary>Determines whether a send error is transient and worth retrying.</summary>
        private static bool IsTransient(DuneTransport.Transport.TransportError error) =>
            error == DuneTransport.Transport.TransportError.SendAlreadyPending ||
            error == DuneTransport.Transport.TransportError.PoolExhausted;

        /// <inheritdoc />
        public void DisconnectAsync(DisconnectReason reason)
        {
            // Store reason in metadata for upper layers that might need it
            Metadata["DisconnectReason"] = reason;
            _peer.DisconnectAsync();
        }

        /// <summary>Releases the underlying peer and drains the outbound queue. Idempotent.</summary>
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;

            // Stop accepting new sends; drain+release any queued segments.
            _outboundQueue.Writer.TryComplete();
            while (_outboundQueue.Reader.TryRead(out var item))
            {
                item.Segment.Release();
            }

            _peer.Dispose();
        }
    }
}