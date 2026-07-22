using System;
using System.Diagnostics;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer.Interfaces;
using DuneTransport.BufferManager;
using DuneTransport.Transport;
using DuneTransport.Transport.Interface;

namespace DuneClient
{
    /// <summary>
    /// Client-side receive pipeline — callback-chained receive with wake-on-demand re-arm.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Thread 1 (Process): dequeues received segments, decrypts/deserializes, fires the user handler.
    /// </para>
    /// <para>
    /// Receive is SAEA-callback-chained per peer: the transport's <c>OnPacketReceived</c> handler
    /// enqueues the segment to the Process channel and immediately re-arms receive. The initial arm
    /// happens on <see cref="Start"/> (offloaded so SAEA cannot complete synchronously on the
    /// arming thread). A recoverable failure re-arms inline; a terminal failure stops the loop
    /// (the disconnect path tears the pipeline down).
    /// </para>
    /// <para>
    /// Outbound sends are routed through <see cref="DuneManagedPeer.EnqueueSend"/> (the same
    /// per-peer ordered, single-flight send loop the server uses), typically via a
    /// <c>RequestCorrelator.ExternalSendCallback</c> set by <c>DuneClient</c>.
    /// </para>
    /// </remarks>
    public sealed class DuneClientPipeline : IDisposable
    {
        private CancellationTokenSource _cts = new CancellationTokenSource();
        private Channel<Segment>? _processChannel;
        private Task? _processTask;
        private DuneManagedPeer? _managedPeer;
        private IPeer? _peer;
        private int _stopped;
        private int _disposed;

        /// <summary>User handler invoked with deserialized packets on the Process thread.</summary>
        public Action<IPacket>? PacketHandler { get; set; }

        /// <summary>
        /// Starts the pipeline for the given managed peer. Wires transport events, arms the
        /// initial receive, and launches the Process task. Stops any previously started pipeline.
        /// </summary>
        public void Start(DuneManagedPeer managedPeer)
        {
            if (Volatile.Read(ref _disposed) == 1) return;

            // Cancel and dispose previous pipeline if any
            _cts.Cancel();
            _cts.Dispose();
            _cts = new CancellationTokenSource();
            _processChannel?.Writer.Complete();

            _peer = managedPeer.Peer;
            _managedPeer = managedPeer;

            // Wire the managed peer into the supervisor-less client model: provide the pipeline
            // token and a send-work callback. The client has no supervisor thread, but the send
            // loop is self-starting on EnqueueSend via a no-op notification (the loop starts
            // itself through the peer's StartSendLoop guarded flag). We pass a callback that
            // directly starts the loop — equivalent to the supervisor's StartSend path.
            managedPeer.ConfigurePipeline(_cts.Token, p => p.StartSendLoop());

            _processChannel = Channel.CreateUnbounded<Segment>(
                new UnboundedChannelOptions { SingleReader = true, SingleWriter = false });

            var transport = _peer.Connection.Transport;

            // Wire OnPacketReceived → enqueue to process channel + re-arm receive (callback-chained).
            transport.OnPacketReceived += OnPacketReceived;
            transport.OnPacketReceiveFailed += OnReceiveFailed;

            // Arm the first receive (offloaded in ArmReceive so SAEA can't complete synchronously here).
            managedPeer.ArmReceive();

            _processTask = Task.Run(() => ProcessLoop(_peer), _cts.Token);
        }

        private void OnPacketReceived(ITransport transport, Segment segment)
        {
            // Enqueue to the process thread, then re-arm the next receive (callback-chained).
            _processChannel?.Writer.TryWrite(segment);
            if (_managedPeer != null && _managedPeer.IsConnected)
                _managedPeer.ArmReceive();
        }

        private void OnReceiveFailed(ITransport transport, TransportError error)
        {
            // Re-arm only on recoverable errors while still connected; terminal errors leave the
            // loop stopped for the disconnect path to tear down.
            if (!IsRecoverableReceiveError(error)) return;
            if (_managedPeer != null && _managedPeer.IsConnected)
                _managedPeer.ArmReceive();
        }

        /// <summary>
        /// Determines whether a transport receive failure is recoverable (peer still connected,
        /// receive loop can be safely re-armed).
        /// </summary>
        private static bool IsRecoverableReceiveError(TransportError error) =>
            error == TransportError.PoolExhausted || error == TransportError.ReceiveAlreadyPending;

        private async Task ProcessLoop(IPeer peer)
        {
            if (_processChannel == null) return;
            var reader = _processChannel.Reader;

            try
            {
                while (await reader.WaitToReadAsync(_cts.Token))
                {
                    while (reader.TryRead(out var segment))
                    {
                        try
                        {
                            var result = peer.DecryptAndDeserialize(segment);
                            if (result.HasValue)
                            {
                                PacketHandler?.Invoke(result.Value.Packet);
                            }
                            // else: segment already released by DecryptAndDeserialize
                        }
                        catch
                        {
                            segment.Release();
                        }
                    }
                }
            }
            catch (OperationCanceledException) { }
            catch (ChannelClosedException) { }

            // Drain remaining segments on shutdown
            while (reader.TryRead(out var segment))
            {
                segment.Release();
            }
        }

        /// <summary>Stops the pipeline. Call on disconnect. Idempotent.</summary>
        public void Stop()
        {
            if (Interlocked.Exchange(ref _stopped, 1) == 1)
                return;

            // Unwire transport events before completing the channel.
            if (_peer != null)
            {
                try
                {
                    var transport = _peer.Connection.Transport;
                    transport.OnPacketReceived -= OnPacketReceived;
                    transport.OnPacketReceiveFailed -= OnReceiveFailed;
                }
                catch (Exception ex)
                {
                    Debug.WriteLine($"DuneClientPipeline.Stop | {ex.Message}", "error");
                }
            }

            _processChannel?.Writer.Complete();
            _cts.Cancel();
            _peer = null;
            _managedPeer = null;
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 1) return;
            Stop();
            _cts.Dispose();
        }
    }
}