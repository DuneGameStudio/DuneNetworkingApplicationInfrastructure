using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using DunePresentation.Packet;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer;
using DunePresentation.Peer.Interfaces;
using DuneTransport.BufferManager;
using DuneTransport.Transport;

namespace DuneDemoServer
{
    /// <summary>
    /// Demo server implementing the 5-thread model:
    ///   Connection  → accept loop
    ///   Receive     → arm ReceiveAsync on each peer
    ///   Serialization → decrypt/deserialize incoming, serialize/encrypt outgoing
    ///   Processing  → handle packets, produce responses
    ///   Send        → dequeue and SendAsync
    /// </summary>
    public sealed class DemoServer : IDisposable
    {
        // --- Per-peer tracking ---
        private readonly ConcurrentDictionary<Guid, PeerEntry> _peers = new ConcurrentDictionary<Guid, PeerEntry>();

        private struct PeerEntry
        {
            public IPeer Peer;
            public volatile int ReceiveArmed;  // 0 = ready to arm, 1 = armed
            public volatile int SendReady;     // 0 = busy, 1 = ready to send
        }

        // --- Queues (between threads) ---
        private readonly BlockingCollection<(Guid PeerId, Segment Segment)> _deserializeQueue;
        private readonly BlockingCollection<(Guid PeerId, IPacket Packet, Action<IPacket> Handler)> _processQueue;
        private readonly BlockingCollection<(Guid PeerId, IPacket Packet)> _serializeQueue;
        private readonly BlockingCollection<(Guid PeerId, Segment Segment, int PacketSize)> _sendQueue;

        // --- Server components ---
        private PeerServer? _peerServer;

        // --- Threading ---
        private readonly CancellationTokenSource _shutdownToken = new CancellationTokenSource();
        private Task? _connectionTask;
        private Task? _receiveTask;
        private Task? _serializationTask;
        private Task? _processingTask;
        private Task? _sendTask;
        private int _disposed;

        // --- Events ---
        public event Action<string>? OnLog;
        public event Action<Guid>? OnPeerConnected;
        public event Action<Guid>? OnPeerDisconnected;

        public bool IsListening => _peerServer?.IsListening ?? false;
        public int PeerCount => _peers.Count;

        public DemoServer()
        {
            _deserializeQueue = new BlockingCollection<(Guid PeerId, Segment Segment)>();
            _processQueue = new BlockingCollection<(Guid PeerId, IPacket Packet, Action<IPacket> Handler)>();
            _serializeQueue = new BlockingCollection<(Guid PeerId, IPacket Packet)>();
            _sendQueue = new BlockingCollection<(Guid PeerId, Segment Segment, int PacketSize)>();
        }

        // =====================================================================
        // Lifecycle
        // =====================================================================

        public void Start(string address, int port)
        {
            var registry = new PacketRegistry();
            registry.RegisterHandler<PingRequest>(0x0001, _ => { });
            registry.RegisterHandler<PongResponse>(0x0002, _ => { });
            _peerServer = new PeerServer(registry);

            _peerServer.OnPeerConnected += OnClientConnected;
            _peerServer.OnAcceptFailed += OnAcceptFailed;

            _peerServer.StartListening(address, port);
            Log($"[CONNECTION] Listening on {address}:{port}");

            // Start all 5 threads
            _connectionTask = Task.Run(ConnectionLoop);
            _receiveTask = Task.Run(ReceiveLoop);
            _serializationTask = Task.Run(SerializationLoop);
            _processingTask = Task.Run(ProcessingLoop);
            _sendTask = Task.Run(SendLoop);

            // Prime the accept loop
            _peerServer.AcceptConnection();

            Log("[DEMO] All threads started.");
        }

        public void Stop()
        {
            Log("[DEMO] Shutting down...");
            _shutdownToken.Cancel();

            // Complete all queues so blocking reads exit
            _deserializeQueue.CompleteAdding();
            _processQueue.CompleteAdding();
            _serializeQueue.CompleteAdding();
            _sendQueue.CompleteAdding();

            var allTasks = new List<Task> { _connectionTask!, _receiveTask!, _serializationTask!, _processingTask!, _sendTask! };
            var activeTasks = allTasks.Where(t => t != null).ToArray();
            if (activeTasks.Length > 0)
                Task.WaitAll(activeTasks, TimeSpan.FromSeconds(10));

            if (_peerServer != null)
            {
                _peerServer.StopListening();
                _peerServer.Dispose();
            }

            // Dispose all tracked peers
            foreach (var entry in _peers.Values)
            {
                try { entry.Peer.Dispose(); } catch { }
            }
            _peers.Clear();

            _deserializeQueue.Dispose();
            _processQueue.Dispose();
            _serializeQueue.Dispose();
            _sendQueue.Dispose();

            Log("[DEMO] Server stopped.");
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
            if (!_shutdownToken.IsCancellationRequested)
                Stop();
            _shutdownToken.Dispose();
        }

        // =====================================================================
        // Connection Thread — accept loop
        // =====================================================================

        private void ConnectionLoop()
        {
            while (!_shutdownToken.Token.IsCancellationRequested)
            {
                Thread.Sleep(50);
            }
        }

        private void OnClientConnected(IPeer peer)
        {
            var peerId = Guid.NewGuid();
            Log($"[CONNECTION] Client connected: {peerId}");
            OnPeerConnected?.Invoke(peerId);

            var entry = new PeerEntry
            {
                Peer = peer,
                ReceiveArmed = 0,
                SendReady = 1
            };
            _peers[peerId] = entry;

            WirePeerEvents(peerId, peer);

            // Re-arm accept for next connection
            _peerServer?.AcceptConnection();
        }

        private void OnAcceptFailed(SocketError error)
        {
            Log($"[CONNECTION] Accept failed: {error}");
        }

        // =====================================================================
        // Wire Transport Events for a Peer
        // =====================================================================

        private void WirePeerEvents(Guid peerId, IPeer peer)
        {
            // OnPacketReceived → enqueue to deserialize queue
            peer.Connection.Transport.OnPacketReceived += (transport, args, segment) =>
            {
                if (_peers.TryGetValue(peerId, out var entry))
                    Interlocked.Exchange(ref entry.ReceiveArmed, 0);

                _deserializeQueue.Add((peerId, segment));
            };

            // OnPacketReceiveFailed → log, clean up on disconnect
            peer.Connection.Transport.OnPacketReceiveFailed += (transport, reason) =>
            {
                if (reason == TransportError.SocketDisconnected)
                {
                    Log($"[RECEIVE] Peer {peerId} disconnected (FIN)");
                    _peers.TryRemove(peerId, out _);
                    OnPeerDisconnected?.Invoke(peerId);
                }
                else
                {
                    Log($"[RECEIVE] Error for peer {peerId}: {reason}");
                }
            };

            // OnPacketSent → mark send-ready
            peer.Connection.Transport.OnPacketSent += (transport) =>
            {
                if (_peers.TryGetValue(peerId, out var entry))
                    Interlocked.Exchange(ref entry.SendReady, 1);
            };

            // OnPacketSendFailed → retry or release
            peer.Connection.Transport.OnPacketSendFailed += (transport, segment, reason) =>
            {
                if (reason == TransportError.SocketError)
                {
                    // Retry: re-enqueue to send queue
                    var pktSize = segment.Memory.Length;
                    _sendQueue.Add((peerId, segment, pktSize));
                }
                else
                {
                    segment.Release();
                    if (_peers.TryGetValue(peerId, out var entry))
                        Interlocked.Exchange(ref entry.SendReady, 1);

                    if (reason == TransportError.SocketDisconnected)
                    {
                        Log($"[SEND] Peer {peerId} disconnected (error)");
                        _peers.TryRemove(peerId, out _);
                        OnPeerDisconnected?.Invoke(peerId);
                    }
                }
            };

            // OnDisconnected (from Connection) → cleanup
            peer.Connection.OnDisconnected += () =>
            {
                Log($"[CONNECTION] Peer {peerId} disconnected");
                _peers.TryRemove(peerId, out _);
                OnPeerDisconnected?.Invoke(peerId);
            };
        }

        // =====================================================================
        // Receive Thread — arm ReceiveAsync on each connected peer
        // =====================================================================

        private void ReceiveLoop()
        {
            while (!_shutdownToken.Token.IsCancellationRequested)
            {
                foreach (var kvp in _peers)
                {
                    var peerId = kvp.Key;
                    var entry = kvp.Value;

                    if (!entry.Peer.IsConnected)
                        continue;

                    // Try to arm receive if not already armed
                    if (Interlocked.CompareExchange(ref entry.ReceiveArmed, 1, 0) == 0)
                    {
                        try
                        {
                            entry.Peer.Connection.Transport.ReceiveAsync();
                        }
                        catch (Exception ex)
                        {
                            Interlocked.Exchange(ref entry.ReceiveArmed, 0);
                            Log($"[RECEIVE] Error arming peer {peerId}: {ex.Message}");
                        }
                    }
                }

                Thread.Sleep(10);
            }
        }

        // =====================================================================
        // Serialization & Cryptography Thread
        // Two sub-loops: deserialize incoming, serialize outgoing
        // =====================================================================

        private void SerializationLoop()
        {
            var deserializeTask = Task.Run(DeserializeSubLoop);
            var serializeTask = Task.Run(SerializeSubLoop);
            Task.WaitAll(deserializeTask, serializeTask);
        }

        private void DeserializeSubLoop()
        {
            foreach (var item in _deserializeQueue.GetConsumingEnumerable())
            {
                Guid peerId = item.PeerId;
                Segment segment = item.Segment;

                if (!_peers.TryGetValue(peerId, out var entry))
                {
                    segment.Release();
                    continue;
                }

                var result = entry.Peer.DecryptAndDeserialize(segment);
                if (result != null)
                {
                    IPacket packet = result.Value.Packet;
                    Action<IPacket> handler = result.Value.Handler;
                    _processQueue.Add((peerId, packet, handler));
                }
                // segment already released by DecryptAndDeserialize on success
            }
        }

        private void SerializeSubLoop()
        {
            foreach (var item in _serializeQueue.GetConsumingEnumerable())
            {
                Guid peerId = item.PeerId;
                IPacket packet = item.Packet;

                if (!_peers.TryGetValue(peerId, out var entry))
                    continue;

                try
                {
                    var segment = entry.Peer.SerializeAndEncrypt(packet);
                    if (segment.SegmentIndex != 0)
                    {
                        int pktSize = packet.PacketSize;
                        _sendQueue.Add((peerId, segment, pktSize));
                    }
                }
                catch (Exception ex)
                {
                    Log($"[SERIALIZE] Error for peer {peerId}: {ex.Message}");
                }
            }
        }

        // =====================================================================
        // Processing Thread — handle packets, produce responses
        // =====================================================================

        private void ProcessingLoop()
        {
            foreach (var item in _processQueue.GetConsumingEnumerable())
            {
                Guid peerId = item.PeerId;
                IPacket packet = item.Packet;
                Action<IPacket> handler = item.Handler;

                try
                {
                    if (packet is PingRequest ping)
                    {
                        Log($"[PROCESS] Ping from {peerId}: \"{ping.Text}\"");

                        var pong = new PongResponse { Text = $"pong: {ping.Text}" };
                        _serializeQueue.Add((peerId, pong));
                    }
                    else
                    {
                        handler?.Invoke(packet);
                    }
                }
                catch (Exception ex)
                {
                    Log($"[PROCESS] Error for peer {peerId}: {ex.Message}");
                }
            }
        }

        // =====================================================================
        // Send Thread — dequeue framed segments and send
        // =====================================================================

        private void SendLoop()
        {
            foreach (var item in _sendQueue.GetConsumingEnumerable())
            {
                Guid peerId = item.PeerId;
                Segment segment = item.Segment;
                int packetSize = item.PacketSize;

                if (!_peers.TryGetValue(peerId, out var entry))
                {
                    segment.Release();
                    continue;
                }

                // Wait for send-ready state
                while (Interlocked.CompareExchange(ref entry.SendReady, 0, 1) != 1)
                {
                    if (_shutdownToken.Token.IsCancellationRequested)
                    {
                        segment.Release();
                        return;
                    }
                    Thread.Sleep(1);
                }

                try
                {
                    entry.Peer.Send(segment, packetSize);
                }
                catch (Exception ex)
                {
                    Log($"[SEND] Error for peer {peerId}: {ex.Message}");
                    segment.Release();
                    Interlocked.Exchange(ref entry.SendReady, 1);
                }
            }
        }

        // =====================================================================
        // Helpers
        // =====================================================================

        private void Log(string message)
        {
            Debug.WriteLine(message);
            OnLog?.Invoke(message);
        }
    }
}