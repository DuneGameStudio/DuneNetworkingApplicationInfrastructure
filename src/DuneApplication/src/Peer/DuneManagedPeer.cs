using System;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using DuneApplication.Peer.Interfaces;
using DuneApplication.Pipeline;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer.Interfaces;
using DuneTransport.BufferManager;
using DuneTransport.Transport;
using DuneTransport.Transport.Interface;

namespace DuneApplication.Peer
{
    /// <summary>
    /// One connection's outbound queue and its single send slot, wrapped around a live
    /// <see cref="IManagedPeer.Peer"/>, with a report for every packet that never reached the wire.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>One per connection generation.</b> The queue, the send slot and the peer id all describe one
    /// socket: when that socket dies, this object retires with it, and the next connection is a new
    /// instance with a new id. Nothing here is reusable across generations, which is why a peer that
    /// reconnects is a different peer to the application as well.
    /// </para>
    /// <para>
    /// <b>What it owns.</b> Each queued item's <see cref="DuneTransport.BufferManager.Segment"/>, and
    /// the one item currently in flight. Ownership is by CLAIM, never by guessing: the send slot moves
    /// <c>Idle → Loading → InFlight</c> under <see cref="Interlocked"/>, and whoever holds the claim
    /// releases the buffer — the completion, the decline, the queue drain or the teardown, never two
    /// of them. That is the whole defence against the one bug in this shape worth having: a buffer
    /// released twice, or handed to a second packet while the socket is still writing the first.
    /// </para>
    /// <para>
    /// <b>Who disposes it.</b> Whoever owns the connection — the peer manager on a removal, the server
    /// when wiring fails, the client on a disconnect — and disposal is idempotent, because two owners
    /// can legitimately believe they are the one (a fatal read racing a disconnect). A disposed peer
    /// refuses sends and returns the caller's buffer; it never accepts work it cannot report on.
    /// </para>
    /// </remarks>
    public class DuneManagedPeer : IManagedPeer
    {
        private readonly IPeer _peer;
        private readonly Guid _peerId;

        private readonly Action<PacketDropInfo>? _onDrop;
        private int _disposed;

        private readonly struct OutboundSendItem
        {
            /// <summary>
        /// One queued send: the packet, the bytes it was written into, and how much of them is the
        /// packet. The three travel together because the buffer's owner has to be able to release it
        /// and to know where the packet ends without asking anyone else.
        /// </summary>
        /// <param name="packet">The packet the application handed over — kept so a drop report can
        /// name it.</param>
        /// <param name="segment">The buffer holding the serialized (and encrypted) bytes. Owned by
        /// this item from here until whoever holds the send claim releases it.</param>
        /// <param name="packetSize">How many bytes of that buffer belong to this packet: a segment
        /// from a pool is bigger than any one packet.</param>
        public OutboundSendItem(IPacket packet, Segment segment, int packetSize)
            {
                Packet = packet;
                Segment = segment;
                PacketSize = packetSize;
            }

            /// <summary>The packet being sent.</summary>
        public IPacket Packet { get; }
            /// <summary>The buffer holding its bytes.</summary>
        public Segment Segment { get; }
            /// <summary>Bytes of <see cref="Segment"/> that are this packet.</summary>
        public int PacketSize { get; }
        }

        private readonly Channel<OutboundSendItem> _outboundQueue =
            Channel.CreateBounded<OutboundSendItem>(new BoundedChannelOptions(capacity: 64)
            {
                SingleReader = true,
                SingleWriter = false,
                FullMode = BoundedChannelFullMode.Wait
            });

        private const int SendStateIdle = 0;
        private const int SendStateLoading = 1;
        private const int SendStateInFlight = 2;
        private const int SendStateDead = 3;
        private int _sendState;

        private OutboundSendItem _currentItem;
        private int _receiveRearmScheduled;

        private CancellationToken _pipelineToken = CancellationToken.None;
        private int _pipelineWired;

        /// <inheritdoc/>
        public Guid PeerId => _peerId;

        /// <inheritdoc/>
        public IPeer Peer => _peer;

        /// <inheritdoc/>
        public bool IsConnected => _peer.IsConnected;

        /// <inheritdoc/>
        public DateTime ConnectedAt { get; }

        /// <summary>
        /// Whether this peer's send completions are attached to a pipeline. It reads the claim that
        /// attached them, not the token: a peer wired with <see cref="CancellationToken.None"/> —
        /// which is what a pipeline that has no shutdown signal hands out — is wired just as much,
        /// and reported itself unwired while its queue was being pumped.
        /// </summary>
        internal bool IsPipelineWired => Volatile.Read(ref _pipelineWired) == 1;

        /// <inheritdoc/>
        public TimeSpan Uptime => IsConnected ? DateTime.UtcNow - ConnectedAt : TimeSpan.Zero;

        /// <inheritdoc/>
        public DisconnectReason DisconnectReason { get; private set; }

        /// <summary>
        /// Wraps a live connection in the send queue and the drop reporting this library's
        /// stages need. One instance per connection: the queue, the send slot and the
        /// identity all belong to a single generation of a socket.
        /// </summary>
        /// <param name="peer">The connection to drive.</param>
        /// <param name="onDrop">
        /// Where to announce packets this engine released without the socket carrying them;
        /// <c>null</c> for a peer nobody watches. Called on socket-completion and send-pump
        /// threads, and an exception from it is contained: the observer reporting a lost
        /// packet must not take down the engine that lost it.
        /// </param>
        public DuneManagedPeer(IPeer peer, Action<PacketDropInfo>? onDrop = null)
        {
            _peer = peer ?? throw new ArgumentNullException(nameof(peer));
            _onDrop = onDrop;
            _peerId = Guid.NewGuid();
            ConnectedAt = DateTime.UtcNow;
        }

        /// <inheritdoc/>
        public void ConfigurePipeline(CancellationToken pipelineToken)
        {
            _pipelineToken = pipelineToken;

            if (Volatile.Read(ref _disposed) != 0) return;

            if (Interlocked.Exchange(ref _pipelineWired, 1) == 1) return;

            _peer.Connection.Transport.OnPacketSent += OnPacketSent;
            _peer.Connection.Transport.OnPacketSendFailed += OnPacketSendFailed;
        }

        /// <inheritdoc/>
        public bool EnqueueSend(IPacket packet, Segment segment, int packetSize)
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                segment.Release();
                return false;
            }
            if (!IsConnected)
            {
                segment.Release();
                return false;
            }

            var item = new OutboundSendItem(packet, segment, packetSize);
            if (!_outboundQueue.Writer.TryWrite(item))
            {
                segment.Release();
                return false;
            }

            ArmSend();
            return true;
        }

        /// <summary>
        /// Arms the next receive and reports the answer to the caller that asked.
        /// </summary>
        /// <remarks>
        /// <para>
        /// <see cref="ITransport.ReceiveAsync"/> answers a decline by returning it, so the
        /// decision stays on the thread that has to act on it. A decline means nothing was
        /// armed and therefore nobody is coming to re-arm this peer — a stalled receive
        /// pump is a silently dead connection — so the recoverable reasons are retried
        /// here, deferred by a backoff (an immediate retry against a slot another arm
        /// holds would spin). Any other decline means the peer is gone, and the disconnect
        /// path owns that teardown; re-arming against it would only decline again.
        /// </para>
        /// <para>
        /// The call is issued inline, including from inside a receive delivery, and there is
        /// no catch because there is nothing to contain: the transport declines instead of
        /// throwing, and it releases the buffer it reserved when it does.
        /// </para>
        /// <para>
        /// Inline is safe here, and it is worth being exact about why, because the obvious
        /// reason is false. It is not safe because the completion runs somewhere else — when
        /// the peer has data queued the read completes on the delivering frame itself, and an
        /// arm that issued from inside a delivery used to re-enter that delivery once per
        /// packet, so a fast peer walked the stack down and aborted the process after roughly
        /// 8,000 back-to-back packets. It is safe because the transport now carries the
        /// issue on the frame that is already delivering, while still answering the arm
        /// synchronously: a refusal returns to this method, which is what decides whether to
        /// retry with backoff. See InlineCompletionSoakTests in DuneTransport.Tests.
        /// </para>
        /// </remarks>
        public TransportError ArmReceive()
        {
            if (Volatile.Read(ref _disposed) != 0) return TransportError.ObjectDisposed;
            if (!_peer.IsConnected) return TransportError.SocketDisconnected;

            var decline = _peer.Connection.Transport.ReceiveAsync();
            if (decline != TransportError.None && IsRecoverableReceiveError(decline))
                ScheduleReceiveRearm();

            return decline;
        }

        /// <summary>
        /// One deferred re-arm at a time: many callers can discover the same "no buffer
        /// right now" and a queue of retries would only delay the one that matters.
        /// </summary>
        private void ScheduleReceiveRearm()
        {
            if (Interlocked.Exchange(ref _receiveRearmScheduled, 1) == 1) return;

            _ = Task.Delay(ReceiveRearmBackoff).ContinueWith(_ =>
            {
                Interlocked.Exchange(ref _receiveRearmScheduled, 0);
                ArmReceive();
            }, CancellationToken.None, TaskContinuationOptions.None, TaskScheduler.Default);
        }

        /// <summary>Backoff for a deferred receive re-arm (pool exhausted / slot held).</summary>
        private static readonly TimeSpan ReceiveRearmBackoff = TimeSpan.FromMilliseconds(1);

        /// <summary>
        /// Whether a receive decline is this peer's to retry: the pool has no buffer free right
        /// now, or a slot another arm holds. Exposed because the read loops above the engine make
        /// the same distinction when they decide whether a failed read ends the connection or only
        /// the read.
        /// </summary>
        public static bool IsRecoverableReceiveError(TransportError error) =>
            error == TransportError.PoolExhausted || error == TransportError.ReceiveAlreadyPending;

        /// <summary>
        /// Whether a receive failure means this connection can never deliver again, so the peer's
        /// teardown is the disconnect path's to own rather than this peer's to retry.
        /// </summary>
        /// <remarks>
        /// <para>
        /// The four that qualify: socket death, whether the peer reset the connection or closed it
        /// cleanly; a remote protocol violation, where the framing is destroyed, the transport has
        /// already stopped reading and reports it exactly once; and a completion settled against a
        /// transport that was disposed underneath it, where the teardown has already run and
        /// settling the peer again is a no-op.
        /// </para>
        /// <para>
        /// Everything else is <see cref="IsRecoverableReceiveError"/>: a failed read because there
        /// was no buffer, or because a read was already in flight, says nothing about the socket.
        /// Asking one question here instead of restating the list keeps both engines, and anything
        /// built on them, classifying a new transport failure the same way.
        /// </para>
        /// </remarks>
        public static bool IsFatalReceiveError(TransportError error) =>
            error == TransportError.SocketDisconnected || error == TransportError.SocketError
            || error == TransportError.ProtocolError || error == TransportError.ObjectDisposed;

        /// <summary>
        /// Names a fatal receive failure the way the application's disconnect report names it, so
        /// both engines tell the same story about the same socket.
        /// </summary>
        /// <remarks>
        /// A remote protocol violation is the one death the peer caused rather than suffered: the
        /// bytes on the wire broke the framing, so the reason says so and everything else — reset,
        /// clean close, a completion against a disposed transport — is reported as the remote end
        /// going away. Ask this instead of re-testing the error at each callback: the two engines
        /// disagreeing about what a protocol violation is called would be invisible in tests and
        /// obvious to any application watching one connection and then the other.
        /// </remarks>
        public static DisconnectReason ReasonForReceiveFailure(TransportError error) =>
            error == TransportError.ProtocolError
                ? DisconnectReason.ProtocolViolation
                : DisconnectReason.RemoteDisconnect;

        private void ArmSend()
        {
            while (ArmSendOnce())
            {
            }
        }

        /// <summary>
        /// One turn of the send pump: claim the slot, take one queued packet, hand it to the
        /// transport. Returns whether another turn should follow at once.
        /// </summary>
        private bool ArmSendOnce()
        {
            if (Interlocked.CompareExchange(ref _sendState, SendStateLoading, SendStateIdle) != SendStateIdle)
                return false;

            if (Volatile.Read(ref _disposed) != 0 || !_peer.IsConnected || _pipelineToken.IsCancellationRequested)
            {
                _outboundQueue.Writer.TryComplete();
                while (_outboundQueue.Reader.TryRead(out var queued))
                    queued.Segment.Release();
                Interlocked.CompareExchange(ref _sendState, SendStateIdle, SendStateLoading);
                return false;
            }

            if (!_outboundQueue.Reader.TryRead(out OutboundSendItem item))
            {
                Interlocked.CompareExchange(ref _sendState, SendStateIdle, SendStateLoading);
                return false;
            }

            _currentItem = item;

            if (Interlocked.CompareExchange(ref _sendState, SendStateInFlight, SendStateLoading) != SendStateLoading)
            {
                _currentItem = default;
                item.Segment.Release();
                return false;
            }

            var decline = _peer.Send(_currentItem.Segment, _currentItem.PacketSize);
            if (decline == TransportError.None) return false;

            var declinedSegment = _currentItem.Segment;
            var declinedPacket = _currentItem.Packet;
            _currentItem = default;
            declinedSegment.Release();
            ReportDrop(declinedPacket, PacketDropReason.SendDeclined, decline);

            return Interlocked.CompareExchange(ref _sendState, SendStateIdle, SendStateInFlight) == SendStateInFlight;
        }

        private void OnPacketSent(ITransport t)
        {
            _currentItem = default;
            if (Interlocked.CompareExchange(ref _sendState, SendStateIdle, SendStateInFlight) == SendStateInFlight)
                ArmSend();
        }

        /// <summary>
        /// The transport's asynchronous report: the attempt it had accepted failed, and
        /// the segment comes back here. There is nothing to retry (see the state notes
        /// above), so the decision is the simple one — release, and keep the machine
        /// moving for whatever is already queued.
        /// </summary>
        private void OnPacketSendFailed(ITransport t, Segment seg, TransportError error)
        {
            seg.Release();
            var failedPacket = _currentItem.Packet;
            _currentItem = default;
            ReportDrop(failedPacket, PacketDropReason.SendFailed, error);
            if (Interlocked.CompareExchange(ref _sendState, SendStateIdle, SendStateInFlight) == SendStateInFlight)
                ArmSend();
        }

        /// <summary>Announces a packet this engine released without the socket ever carrying it.</summary>
        private void ReportDrop(IPacket? packet, PacketDropReason reason, TransportError error)
        {
            var sink = _onDrop;
            if (sink == null) return;
            try
            {
                sink(new PacketDropInfo(_peerId, packet, PacketDropDirection.Outbound, reason,
                    transportFailure: error));
            }
            catch
            {
            }
        }

        /// <inheritdoc/>
        public void DisconnectAsync(DisconnectReason reason)
        {
            DisconnectReason = reason;
            _peer.DisconnectAsync();
        }

        /// <summary>
        /// Ends the peer and returns every buffer it holds. Idempotent.
        /// </summary>
        /// <remarks>
        /// <para>
        /// The send machine is moved to <c>Dead</c> by exchange, so whoever read the previous
        /// state is the one thread that knows where the in-flight packet is — a pump still
        /// running on another thread sees its own claim fail and releases what it owns.
        /// </para>
        /// <para>
        /// A packet the transport actually has is left to the transport: it returns that
        /// segment to the pool when the operation lands, and releasing it here as well would
        /// hand the pool the same slot twice.
        /// </para>
        /// </remarks>
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;

            int prevState = Interlocked.Exchange(ref _sendState, SendStateDead);

            _peer.Connection.Transport.OnPacketSent -= OnPacketSent;
            _peer.Connection.Transport.OnPacketSendFailed -= OnPacketSendFailed;

            Volatile.Write(ref _pipelineWired, 0);

            _outboundQueue.Writer.TryComplete();
            while (_outboundQueue.Reader.TryRead(out var item))
            {
                item.Segment.Release();
            }

            if (prevState == SendStateInFlight
                && _currentItem.Segment.SegmentIndex != 0
                && !_peer.Connection.Transport.SendArmed)
            {
                _currentItem.Segment.Release();
                _currentItem = default;
            }

            _peer.Dispose();
        }
    }
}