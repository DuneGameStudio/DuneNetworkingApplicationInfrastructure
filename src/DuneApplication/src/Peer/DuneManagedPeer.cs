using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using DuneApplication.Peer.Interfaces;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer.Interfaces;
using DuneTransport.BufferManager;
using DuneTransport.Transport;
using DuneTransport.Transport.Interface;

namespace DuneApplication.Peer
{
    public class DuneManagedPeer : IManagedPeer
    {
        private readonly IPeer _peer;
        private readonly Guid _peerId;
        private int _disposed;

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

        private readonly Channel<OutboundSendItem> _outboundQueue =
            Channel.CreateBounded<OutboundSendItem>(new BoundedChannelOptions(capacity: 64)
            {
                SingleReader = true,
                SingleWriter = false,
                FullMode = BoundedChannelFullMode.Wait
            });

        private const int SendStateIdle = 0;
        private const int SendStateInFlight = 1;
        private const int SendStateRetrying = 2;
        private const int SendStateDead = 3;
        private int _sendState; 

        private OutboundSendItem _currentItem;
        private int _retryCount;
        private const int MaxTransientRetries = 8;
        internal static TimeSpan TransientBackoff = TimeSpan.FromMilliseconds(2);

        private CancellationToken _pipelineToken = CancellationToken.None;

        public Guid PeerId => _peerId;

        public IPeer Peer => _peer;

        public bool IsConnected => _peer.IsConnected;

        public DateTime ConnectedAt { get; }

        internal bool IsPipelineWired => _pipelineToken.CanBeCanceled;

        public TimeSpan Uptime => IsConnected ? DateTime.UtcNow - ConnectedAt : TimeSpan.Zero;

        public DisconnectReason DisconnectReason { get; private set; }

        public DuneManagedPeer(IPeer peer)
        {
            _peer = peer ?? throw new ArgumentNullException(nameof(peer));
            _peerId = Guid.NewGuid();
            ConnectedAt = DateTime.UtcNow;
        }

        public void ConfigurePipeline(CancellationToken pipelineToken)
        {
            _pipelineToken = pipelineToken;
            _peer.Connection.Transport.OnPacketSent += OnPacketSent;
            _peer.Connection.Transport.OnPacketSendFailed += OnPacketSendFailed;
        }

        public bool EnqueueSend(IPacket packet, Segment segment, int packetSize)
        {
            if (Volatile.Read(ref _disposed) == 1)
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

        public void ArmReceive()
        {
            if (Volatile.Read(ref _disposed) == 1) return;
            if (!_peer.IsConnected) return;

            var transport = _peer.Connection.Transport;
            // No token at the Run level: a token cancelled before the task starts yields
            // an already-Canceled task that never runs. The body is self-protecting —
            // a receive against a dead/disposed transport simply throws into the catch.
            Task.Run(() =>
            {
                try
                {
                    transport.ReceiveAsync();
                }
                catch
                {
                }
            });
        }

        public static bool IsRecoverableReceiveError(TransportError error) =>
            error == TransportError.PoolExhausted || error == TransportError.ReceiveAlreadyPending;

        private void ArmSend()
        {
            if (Interlocked.CompareExchange(ref _sendState, SendStateInFlight, SendStateIdle) != SendStateIdle)
                return; 

            if (Volatile.Read(ref _disposed) == 1 || !_peer.IsConnected || _pipelineToken.IsCancellationRequested)
            {
                _outboundQueue.Writer.TryComplete();
                while (_outboundQueue.Reader.TryRead(out var item))
                    item.Segment.Release();
                if (_currentItem.Segment.SegmentIndex != 0)
                {
                    _currentItem.Segment.Release();
                    _currentItem = default;
                }
                Interlocked.Exchange(ref _sendState, SendStateIdle);
                return;
            }

            if (_currentItem.Segment.SegmentIndex == 0)
            {
                if (!_outboundQueue.Reader.TryRead(out _currentItem))
                {
                    Interlocked.Exchange(ref _sendState, SendStateIdle);
                    return; 
                }
                _retryCount = 0; 
            }

            // No token at the Run level: a token cancelled before the task starts yields
            // an already-Canceled task that never runs — the item would stay InFlight
            // with its segment held (Dispose only releases the Retrying state). The task
            // must always run: if the send fails because the transport is already gone,
            // the catch below applies the ownership rule (SendArmed) and releases if the
            // segment is ours, then re-enters ArmSend, whose cancellation guard drains
            // the queue and terminates the state machine.
            Task.Run(() =>
            {
                try
                {
                    _peer.Send(_currentItem.Segment, _currentItem.PacketSize);
                }
                catch
                {
                    var segment = _currentItem.Segment;
                    var ownedByUs = !_peer.Connection.Transport.SendArmed;
                    _currentItem = default;

                    if (Interlocked.CompareExchange(ref _sendState, SendStateIdle, SendStateInFlight) == SendStateInFlight)
                    {
                        if (ownedByUs)
                            segment.Release();
                        ArmSend();
                    }
                }
            });
        }

        private void OnPacketSent(ITransport t)
        {
            _currentItem = default;
            _retryCount = 0;
            if (Interlocked.CompareExchange(ref _sendState, SendStateIdle, SendStateInFlight) == SendStateInFlight)
                ArmSend();
        }

        private void OnPacketSendFailed(ITransport t, Segment seg, DuneTransport.Transport.TransportError error)
        {
            if (IsTransient(error) && _retryCount < MaxTransientRetries && _peer.IsConnected
                && Interlocked.CompareExchange(ref _sendState, SendStateRetrying, SendStateInFlight) == SendStateInFlight)
            {
                _retryCount++;

                _ = Task.Delay(TransientBackoff).ContinueWith(_ =>
                {
                    if (Interlocked.CompareExchange(ref _sendState, SendStateIdle, SendStateRetrying) == SendStateRetrying)
                        ArmSend(); 
                }, CancellationToken.None, TaskContinuationOptions.None, TaskScheduler.Default);
                return;
            }

            seg.Release();
            _currentItem = default;
            _retryCount = 0;
            if (Interlocked.CompareExchange(ref _sendState, SendStateIdle, SendStateInFlight) == SendStateInFlight)
                ArmSend();
        }

        private static bool IsTransient(DuneTransport.Transport.TransportError error) =>
            error == DuneTransport.Transport.TransportError.SendAlreadyPending ||
            error == DuneTransport.Transport.TransportError.PoolExhausted;

        public void DisconnectAsync(DisconnectReason reason)
        {
            DisconnectReason = reason;
            _peer.DisconnectAsync();
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;

            int prevState = Interlocked.Exchange(ref _sendState, SendStateDead);

            _peer.Connection.Transport.OnPacketSent -= OnPacketSent;
            _peer.Connection.Transport.OnPacketSendFailed -= OnPacketSendFailed;

            _outboundQueue.Writer.TryComplete();
            while (_outboundQueue.Reader.TryRead(out var item))
            {
                item.Segment.Release();
            }

            if (prevState == SendStateRetrying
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