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
    public sealed class DuneClientPipeline : IDisposable
    {
        private CancellationTokenSource _cts = new CancellationTokenSource();
        private Channel<Segment>? _processChannel;
        private Task? _processTask;
        private DuneManagedPeer? _managedPeer;
        private IPeer? _peer;
        private int _stopped;
        private int _disposed;
        // Whether the current _processChannel has been Completed. Complete() is not
        // idempotent (a second call throws ChannelClosedException), and Stop and a
        // following Start (reconnect) would otherwise both complete the same channel.
        private bool _channelCompleted;

        // Serializes Start against Stop: both touch the CTS (Start swaps it, Stop cancels it),
        // and they may run on different pool threads (connect vs disconnect). Without this,
        // a Stop reading the old CTS between Start's Dispose and swap threw ObjectDisposedException.
        private readonly object _lifecycleLock = new object();

        public Action<IPacket>? PacketHandler { get; set; }

        public Action? TimeoutSweep { get; set; }

        public event Action<PacketDropInfo>? PacketDropped;

        private void RaisePacketDropped(PacketDropInfo info)
        {
            var handler = PacketDropped;
            if (handler == null) return;
            try
            {
                handler(info);
            }
            catch
            {
            }
        }

        public void Start(DuneManagedPeer managedPeer)
        {
            if (Volatile.Read(ref _disposed) == 1) return;

            lock (_lifecycleLock)
            {
                // Start/Stop is a re-entrant pair: clear the one-shot stop flag so a restarted
                // pipeline (reconnect) can be stopped again. Without this, the second Stop was
                // a no-op and the restarted loop could never be stopped.
                _stopped = 0;

                // A previous generation may still be winding down: detach its transport
                // subscriptions before attaching the new peer's transport, so a late
                // callback from the old connection cannot reach the new generation.
                if (_peer != null)
                {
                    try
                    {
                        var oldTransport = _peer.Connection.Transport;
                        oldTransport.OnPacketReceived -= OnPacketReceived;
                        oldTransport.OnPacketReceiveFailed -= OnReceiveFailed;
                    }
                    catch { }
                }

                CompleteProcessChannel();

                // Cancel, never Dispose, the previous CTS: its loop (and the previous
                // managed peer's ArmReceive/ArmSend tasks) may still be observing the
                // token. A disposed CTS under a live consumer risks ObjectDisposedException
                // on registration; a cancelled one never does. The retired CTS is plain
                // garbage — no WaitHandle is ever created, so it costs nothing to GC.
                _cts.Cancel();
                _cts = new CancellationTokenSource();

                _peer = managedPeer.Peer;
                _managedPeer = managedPeer;

                managedPeer.ConfigurePipeline(_cts.Token);

                _processChannel = Channel.CreateBounded<Segment>(new BoundedChannelOptions(1024)
                    { SingleReader = true, SingleWriter = false, FullMode = BoundedChannelFullMode.Wait });
                _channelCompleted = false;

                var transport = _peer.Connection.Transport;

                transport.OnPacketReceived += OnPacketReceived;
                transport.OnPacketReceiveFailed += OnReceiveFailed;

                managedPeer.ArmReceive();

                // The loop is bound to this generation by value (channel + token captured
                // here, under the lock): a slow-starting old loop can never wake up and
                // read the new generation's channel, and two readers on a SingleReader
                // channel is a contract violation. No token at the Run level: if the CTS
                // is cancelled before the task even starts, Task.Run(..., token) returns
                // an already-Canceled task that never runs — and the drain in ProcessLoop
                // must always run, because every queued segment owns pooled memory.
                var peer = _peer;
                var channel = _processChannel;
                var token = _cts.Token;
                _processTask = Task.Run(() => ProcessLoop(peer, channel, token));
            }
        }

        // Safe to call from Start and Stop alike: completes the channel at most once.
        private void CompleteProcessChannel()
        {
            if (_processChannel == null || _channelCompleted) return;
            _processChannel.Writer.Complete();
            _channelCompleted = true;
        }

        private void OnPacketReceived(ITransport transport, Segment segment)
        {
            if (_managedPeer != null && _managedPeer.IsConnected)
                _managedPeer.ArmReceive();
            if (_processChannel == null ||
                !_processChannel.Writer.TryWrite(segment))
            {
                segment.Release();  
                if (_managedPeer != null)
                    RaisePacketDropped(new PacketDropInfo(_managedPeer.PeerId, null, PacketDropDirection.Inbound,
                        _processChannel == null || Volatile.Read(ref _stopped) != 0 || Volatile.Read(ref _disposed) != 0
                            ? PacketDropReason.PipelineStopped
                            : PacketDropReason.QueueFull));
            }
        }

        private void OnReceiveFailed(ITransport transport, TransportError error)
        {
            if (!DuneManagedPeer.IsRecoverableReceiveError(error)) return;
            if (_managedPeer != null && _managedPeer.IsConnected)
                _managedPeer.ArmReceive();
        }

        private async Task ProcessLoop(IPeer peer, Channel<Segment> channel, CancellationToken token)
        {
            var reader = channel.Reader;
            var sweepInterval = TimeSpan.FromMilliseconds(100);
            var lastSweep = DateTime.UtcNow;

            try
            {
                while (!token.IsCancellationRequested)
                {
                    var readTask = reader.WaitToReadAsync(token).AsTask();
                    var delayTask = Task.Delay(sweepInterval, token);
                    var winner = await Task.WhenAny(readTask, delayTask).ConfigureAwait(false);

                    while (reader.TryRead(out var segment))
                    {
                        try
                        {
                            var (result, _) = peer.DecryptAndDeserialize(segment);
                            if (result.HasValue)
                            {
                                PacketHandler?.Invoke(result.Value.Packet);
                            }
                        }
                        catch
                        {
                            segment.Release();
                        }
                    }

                    var now = DateTime.UtcNow;
                    if (now - lastSweep >= sweepInterval)
                    {
                        lastSweep = now;
                        try { TimeoutSweep?.Invoke(); }
                        catch {  }
                    }

                    if (winner == readTask && readTask.IsCompletedSuccessfully && !readTask.Result)
                        break;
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

        public void Stop()
        {
            // Guard and action are one critical section (see _lifecycleLock); the CTS touched
            // here is the one a racing Start may be swapping.
            lock (_lifecycleLock)
            {
                if (_stopped == 1)
                    return;
                _stopped = 1;

                if (_peer != null)
                {
                    try
                    {
                        var transport = _peer.Connection.Transport;
                        transport.OnPacketReceived -= OnPacketReceived;
                        transport.OnPacketReceiveFailed -= OnReceiveFailed;
                    }
                    catch { }
                }

                CompleteProcessChannel();
                _cts.Cancel();
                _peer = null;
                _managedPeer = null;
            }
        }

        public async Task StopAsync()
        {
            Stop();
            if (_processTask != null)
                await _processTask.ConfigureAwait(false);
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 1) return;
            // Stop() already cancelled the CTS. Do not Dispose it here: the process loop
            // (and this peer's ArmReceive/ArmSend tasks) may still be observing the token,
            // and a disposed CTS under a live consumer risks ObjectDisposedException.
            // The CTS holds no native resources (no WaitHandle was created), so it is
            // safe to leave for the GC.
            Stop();
        }
    }
}