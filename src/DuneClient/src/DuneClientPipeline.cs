using System;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer.Interfaces;
using DuneTransport.BufferManager;
using DuneTransport.Transport.Interface;

namespace DuneClient
{
    /// <summary>
    /// Client-side receive pipeline — enforces the threading model.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Thread 1: Receive — polls and arms ReceiveAsync on the connected peer.
    /// Thread 2: Process — dequeues segments, decrypts, deserializes, fires user handler.
    /// </para>
    /// <para>
    /// SAEA callbacks only signal (enqueue segment to channel). All decryption,
    /// deserialization, and user handler invocation happens on the Process thread.
    /// </para>
    /// </remarks>
    public sealed class DuneClientPipeline : IDisposable
    {
        private CancellationTokenSource _cts = new CancellationTokenSource();
        private Channel<Segment>? _processChannel;
        private Task? _receiveTask;
        private Task? _processTask;
        private IPeer? _peer;
        private int _stopped;
        private int _disposed;

        /// <summary>User handler invoked with deserialized packets on the Process thread.</summary>
        public Action<IPacket>? PacketHandler { get; set; }

        /// <summary>
        /// Starts the pipeline for the given peer. Wires transport events.
        /// Call after connection is established. Stops any previously started pipeline.
        /// </summary>
        public void Start(IPeer peer)
        {
            if (Volatile.Read(ref _disposed) == 1) return;

            // Cancel and dispose previous pipeline if any
            _cts.Cancel();
            _cts.Dispose();
            _cts = new CancellationTokenSource();
            _processChannel?.Writer.Complete();

            _peer = peer;
            _processChannel = Channel.CreateUnbounded<Segment>(
                new UnboundedChannelOptions { SingleReader = true, SingleWriter = false });

            var transport = peer.Connection.Transport;

            // Wire OnPacketReceived → enqueue to process channel (signal-only, no work)
            transport.OnPacketReceived += OnPacketReceived;

            _receiveTask = Task.Run(() => ReceiveLoop(peer), _cts.Token);
            _processTask = Task.Run(() => ProcessLoop(peer), _cts.Token);
        }

        private void OnPacketReceived(ITransport transport, Segment segment)
        {
            // Signal-only: enqueue to process thread, do NOT decrypt/deserialize here
            _processChannel?.Writer.TryWrite(segment);
        }

        private void ReceiveLoop(IPeer peer)
        {
            const int PollIntervalMs = 50;

            while (!_cts.Token.IsCancellationRequested)
            {
                try
                {
                    if (peer.IsConnected && !peer.Connection.Transport.ReceiveArmed)
                    {
                        // Arm receive — callback will enqueue to _processChannel
                        Task.Run(() => peer.Connection.Transport.ReceiveAsync(), _cts.Token);
                    }
                }
                catch (OperationCanceledException) { break; }
                catch { /* continue polling */ }

                try { _cts.Token.WaitHandle.WaitOne(PollIntervalMs); }
                catch (OperationCanceledException) { break; }
            }
        }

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
            catch (System.Threading.Channels.ChannelClosedException) { }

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

            _processChannel?.Writer.Complete();
            _cts.Cancel();
            _peer = null;
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 1) return;
            Stop();
            _cts.Dispose();
        }
    }
}
