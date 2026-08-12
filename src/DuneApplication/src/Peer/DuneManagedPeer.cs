using System;
using System.Collections.Generic;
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
    /// Managed peer implementation that wraps an <see cref="IPeer"/> with identity
    /// and the callback-chained send/receive loops.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Both send and receive are SAEA callback-chained. <see cref="ArmReceive"/> is called by
    /// the supervisor (or on connect) to start the receive loop; while data flows, the
    /// <c>OnPacketReceived</c> callback re-arms immediately. A recoverable failure stops the
    /// loop and the supervisor re-arms on demand.
    /// </para>
    /// <para>
    /// The send loop drains a per-peer bounded outbound queue and transmits one at a time.
    /// <see cref="EnqueueSend"/> attempts to arm directly. <c>OnPacketSent</c> re-arms the
    /// next item. <c>OnPacketSendFailed</c> retries transient errors with backoff or releases
    /// and re-arms on terminal failure. No dedicated thread or TCS — the loop self-terminates
    /// when the queue drains.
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

        /// <summary>Send state machine: Idle, InFlight, or Retrying.</summary>
        private const int SendStateIdle = 0;
        private const int SendStateInFlight = 1;
        private const int SendStateRetrying = 2;
        private int _sendState; // 0 = Idle

        /// <summary>Item currently being sent — held for retry without re-queuing.</summary>
        private OutboundSendItem _currentItem;
        /// <summary>Transient retry counter for <see cref="_currentItem"/>.</summary>
        private int _retryCount;
        /// <summary>Maximum consecutive transient retries before releasing the packet and moving on.</summary>
        private const int MaxTransientRetries = 8;
        /// <summary>Brief backoff between transient send retries to avoid a tight loop on a persistently exhausted pool.</summary>
        private static readonly TimeSpan TransientBackoff = TimeSpan.FromMilliseconds(2);

        /// <summary>
        /// Cancellation token supplied by the owning pipeline so shutdown can stop background
        /// tasks (ArmSend offload, retry backoff).
        /// </summary>
        private CancellationToken _pipelineToken = CancellationToken.None;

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
        public DisconnectReason DisconnectReason { get; private set; }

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
        /// Configures the peer with the owning pipeline's cancellation token and wires
        /// persistent transport send handlers for the callback-chained send loop. Call once
        /// when the peer is wired into a pipeline, before any <see cref="EnqueueSend"/>/<see cref="ArmReceive"/>.
        /// </summary>
        /// <param name="pipelineToken">Token cancelled on pipeline shutdown.</param>
        /// <inheritdoc cref="IManagedPeer.ConfigurePipeline"/>
        public void ConfigurePipeline(CancellationToken pipelineToken)
        {
            _pipelineToken = pipelineToken;
            _peer.Connection.Transport.OnPacketSent += OnPacketSent;
            _peer.Connection.Transport.OnPacketSendFailed += OnPacketSendFailed;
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

            // Attempt to arm directly — no supervisor round-trip.
            // The state machine serializes concurrent invocations.
            ArmSend();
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
                catch
                {
                    // Ignore - receive arm failure handled by disconnect path
                }
            }, _pipelineToken);
        }

        /// <summary>
        /// Arms the next send from the outbound queue. Safe to call from any thread — the
        /// state machine and transport's single-flight guard serialize concurrent invocations.
        /// Offloads the actual <c>Send</c> to a pool thread so SAEA cannot complete
        /// synchronously on the calling thread.
        /// </summary>
        private void ArmSend()
        {
            if (Interlocked.CompareExchange(ref _sendState, SendStateInFlight, SendStateIdle) != SendStateIdle)
                return; // Send already in flight or retrying

            if (Volatile.Read(ref _disposed) == 1 || !_peer.IsConnected)
            {
                Interlocked.Exchange(ref _sendState, SendStateIdle);
                return;
            }

            // If retrying, _currentItem is already set. Otherwise read from queue.
            if (_currentItem.Segment.SegmentIndex == 0 && !_outboundQueue.Reader.TryRead(out _currentItem))
            {
                Interlocked.Exchange(ref _sendState, SendStateIdle);
                return; // Queue empty — stay idle
            }
            else if (_currentItem.Segment.SegmentIndex == 0)
            {
                // Fresh item from queue — reset retry count.
                // (When retrying, SegmentIndex != 0 — do NOT reset.)
                _retryCount = 0;
            }

            // Offload to prevent SAEA sync completion stack overflow.
            Task.Run(() =>
            {
                try
                {
                    _peer.Send(_currentItem.Segment, _currentItem.PacketSize);
                }
                catch
                {
                    // Safety net: if Send somehow throws, release and reset.
                    _currentItem.Segment.Release();
                    _currentItem = default;
                    Interlocked.Exchange(ref _sendState, SendStateIdle);
                }
            }, _pipelineToken);
        }

        /// <summary>
        /// <c>OnPacketSent</c> SAEA handler — transport already released the segment.
        /// Resets state and re-arms the next item from the queue.
        /// </summary>
        private void OnPacketSent(ITransport t)
        {
            _currentItem = default;
            _retryCount = 0;
            Interlocked.Exchange(ref _sendState, SendStateIdle);
            ArmSend();
        }

        /// <summary>
        /// <c>OnPacketSendFailed</c> SAEA handler — retries transient errors with backoff,
        /// releases and moves on for terminal errors.
        /// </summary>
        private void OnPacketSendFailed(ITransport t, Segment seg, DuneTransport.Transport.TransportError error)
        {
            if (IsTransient(error) && _retryCount < MaxTransientRetries && _peer.IsConnected)
            {
                _retryCount++;
                Interlocked.Exchange(ref _sendState, SendStateRetrying);

                // Schedule retry with backoff. If state changes (disconnect/dispose),
                // release the segment.
                _ = Task.Delay(TransientBackoff).ContinueWith(_ =>
                {
                    if (Interlocked.CompareExchange(ref _sendState, SendStateIdle, SendStateRetrying) == SendStateRetrying)
                        ArmSend(); // Retry the same _currentItem
                    else
                    {
                        seg.Release();
                        _currentItem = default;
                    }
                }, CancellationToken.None, TaskContinuationOptions.None, TaskScheduler.Default);
                return;
            }

            // Terminal failure: release segment, move to next item
            seg.Release();
            _currentItem = default;
            _retryCount = 0;
            Interlocked.Exchange(ref _sendState, SendStateIdle);
            ArmSend();
        }

        /// <summary>Determines whether a send error is transient and worth retrying.</summary>
        private static bool IsTransient(DuneTransport.Transport.TransportError error) =>
            error == DuneTransport.Transport.TransportError.SendAlreadyPending ||
            error == DuneTransport.Transport.TransportError.PoolExhausted;

        /// <inheritdoc />
        public void DisconnectAsync(DisconnectReason reason)
        {
            DisconnectReason = reason;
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

            // Release any item held for send/retry.
            if (_currentItem.Segment.SegmentIndex != 0)
            {
                _currentItem.Segment.Release();
                _currentItem = default;
            }

            // Unwire transport handlers.
            _peer.Connection.Transport.OnPacketSent -= OnPacketSent;
            _peer.Connection.Transport.OnPacketSendFailed -= OnPacketSendFailed;

            _peer.Dispose();
        }
    }
}