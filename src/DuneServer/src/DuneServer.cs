using System;
using System.Collections.Generic;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneApplication.RequestResponse.Interfaces;
using DuneApplication.Session.Interfaces;
using DunePresentation.Encryption.Interface;
using DunePresentation.Packet;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer;
using DunePresentation.Peer.Interfaces;
using DuneTransport.BufferManager;

using DuneTransport.Transport;
using DuneTransport.Transport.Interface;

namespace DuneServer
{
    /// <summary>
    /// Server facade combining peer management, session management, and connection handling.
    /// Uses a 5-thread pipeline architecture per Spec.md sections 4-13.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Composes <see cref="PeerServer"/>, <see cref="DunePeerManager"/>, <see cref="DuneSessionManager"/>,
    /// and <see cref="DuneServerPipeline"/> into a single cohesive server API.
    /// </para>
    /// <para>
    /// Automatically creates a default session for all new connections.
    /// </para>
    /// </remarks>
    public class DuneServer : IAsyncDisposable
    {
        private readonly PeerServer _peerServer;
        private readonly DunePeerManager _peerManager;
        private readonly DuneSessionManager _sessionManager;
        private readonly ISession _defaultSession;
        private readonly DuneServerPipeline _pipeline;
        private readonly CancellationTokenSource _shutdownCts = new CancellationTokenSource();
        private int _stopped;
        private int _disposed;

        private readonly int _maxPeers;

        // ── Setup thread (IOCP-1) ──────────────────────────────────────────

        private readonly Channel<IManagedPeer> _setupChannel;
        private readonly CancellationTokenSource _setupCts = new CancellationTokenSource();
        private Task? _setupTask;

        /// <summary>Gets the maximum number of simultaneous connections.</summary>
        public int MaxPeers => _maxPeers;

        /// <summary>Gets the underlying peer server for direct access.</summary>
        public PeerServer PeerServer { get; }

        /// <summary>Gets the peer manager for direct access.</summary>
        public IPeerManager PeerManager { get; }

        /// <summary>Gets the session manager for direct access.</summary>
        public ISessionManager SessionManager { get; }

        /// <summary>Gets the default session for all new connections.</summary>
        public ISession DefaultSession { get; }

        /// <summary>Gets the pipeline for diagnostics and external enqueue.</summary>
        public DuneServerPipeline Pipeline => _pipeline;

        /// <summary>Creates a new server instance with a default session and pipeline.</summary>
        public DuneServer()
            : this(new PacketRegistry())
        {
        }

        /// <summary>Creates a server with a custom packet registry and optional encryption (for derived classes).</summary>
        /// <param name="packetRegistry">Registry with registered packet handlers.</param>
        /// <param name="encryptorFactory">Optional factory invoked per-connection to create encryptors.</param>
        protected DuneServer(PacketRegistry packetRegistry, Func<IPacketEncryptor>? encryptorFactory = null, int maxPeers = int.MaxValue)
        {
            if (maxPeers < 1) throw new ArgumentOutOfRangeException(nameof(maxPeers));
            _maxPeers = maxPeers;

            _setupChannel = Channel.CreateBounded<IManagedPeer>(new BoundedChannelOptions(1024)
            { SingleReader = true, SingleWriter = false, FullMode = BoundedChannelFullMode.Wait });

            _peerServer = new PeerServer(packetRegistry, encryptorFactory);
            _peerManager = new DunePeerManager { MaxPeers = maxPeers };
            _sessionManager = new DuneSessionManager(_peerManager);

            _defaultSession = _sessionManager.Create("default");
            _defaultSession.Activate();

            // Create the 5-thread pipeline with HandlePacket extension point
            _pipeline = new DuneServerPipeline(_peerManager, _sessionManager, _defaultSession, HandlePacket);

            // Wire up: when PeerServer accepts a connection
            _peerServer.OnPeerConnected += OnServerPeerConnected;

            // Wire peer lifecycle events — session and pipeline react to peer manager events
            _peerManager.PeerDisconnected += OnPeerDisconnectedWired;

            // Expose managers directly
            PeerServer = _peerServer;
            PeerManager = _peerManager;
            SessionManager = _sessionManager;
            DefaultSession = _defaultSession;
        }

        protected virtual void OnServerPeerConnected(IPeer peer)
        {
            if (_peerManager.PeerCount >= _peerManager.MaxPeers)
            {
                peer.Connection.Dispose();
                return;
            }

            // Create the managed peer and register it in the manager.
            // If the setup thread is running, queue via channel — the dedicated setup thread
            // processes all wiring work, keeping the IOCP callback thread free (IOCP-1).
            // If no setup thread (e.g., tests), call SetupPeer directly for synchronous behavior.
            var managedPeer = new DuneManagedPeer(peer);
            _peerManager.AddPeerSilent(managedPeer);
            if (_setupTask != null)
            {
                if (!_setupChannel.Writer.TryWrite(managedPeer))
                {
                    // Channel full (connection flood) or completed (shutdown) — reject.
                    _peerManager.TryRemove(managedPeer.PeerId, out _);
                    peer.Connection.Dispose();
                    return;
                }
            }
            else
            {
                SetupPeer(managedPeer);
            }
        }

        private async Task SetupRunLoop(CancellationToken token)
        {
            var reader = _setupChannel.Reader;
            while (!token.IsCancellationRequested)
            {
                try
                {
                    if (await reader.WaitToReadAsync(token).ConfigureAwait(false))
                    {
                        while (reader.TryRead(out var managedPeer))
                            SetupPeer(managedPeer);
                    }
                    else
                        break; // Channel completed
                }
                catch (OperationCanceledException) { break; }
            }
        }

        protected virtual void SetupPeer(IManagedPeer managedPeer)
        {
            _sessionManager.AddPeerToSession(managedPeer.PeerId, _defaultSession.SessionId);

            // Wire the peer into the supervisor (pipeline token + send-work notification) before
            // any send and before creating the correlator so EnqueueSend can wake the supervisor.
            _pipeline.WirePeer(managedPeer);

            // Create a RequestCorrelator for this peer
            _pipeline.GetOrCreateCorrelator(managedPeer.PeerId);

            // Wire peer callbacks to feed the pipeline
            WirePeerCallbacks((DuneManagedPeer)managedPeer);

            // Arm the initial receive via the supervisor (deterministic, no polling delay).
            _pipeline.RequestReceiveArm(managedPeer.PeerId);

            // Fire PeerConnected after all wiring is complete.
            // Guard: the socket may have disconnected during wiring, or the disconnect
            // handler may have already removed it — only fire if still connected and present.
            if (managedPeer.IsConnected)
            {
                _peerManager.AddPeer(managedPeer);            // Ensures dict presence (idempotent if already added by AddPeerSilent)
                _peerManager.FirePeerConnected(managedPeer);  // Fires once, after all wiring
            }
        }

        private void OnPeerDisconnectedWired(IManagedPeer managedPeer, DisconnectReason reason)
        {
            _sessionManager.RemovePeerFromSession(managedPeer.PeerId);
            _pipeline.RemoveCorrelator(managedPeer.PeerId);
        }

        // ═══════════════════════════════════════════════════════════════
        //  EXTENSION POINTS FOR DERIVED CLASSES
        // ═══════════════════════════════════════════════════════════════

        /// <summary>
        /// Called on the Processing thread after a packet is deserialized.
        /// Derived classes can override to route packets to custom processing pipelines.
        /// If the override returns <c>true</c>, the registered handler is NOT invoked.
        /// </summary>
        /// <param name="peerId">The peer that sent the packet.</param>
        /// <param name="packet">The deserialized packet.</param>
        /// <returns><c>true</c> if the packet was handled and the registered handler should be skipped; otherwise <c>false</c>.</returns>
        protected virtual bool HandlePacket(Guid peerId, IPacket packet)
        {
            return false; // Base: always invoke registered handler
        }

        /// <summary>
        /// Enqueues a response packet for serialization and sending through the pipeline.
        /// Protected for use by derived classes.
        /// </summary>
        protected void EnqueueResponse(Guid peerId, IPacket packet)
        {
            _pipeline.EnqueueSerialize(peerId, packet);
        }

        /// <summary>
        /// Signals the server to shut down gracefully. Idempotent.
        /// Unwires PeerServer, disconnects peers, stops setup thread and pipeline.
        /// </summary>
        /// <param name="reason">Reason passed to DisconnectAll for all connected peers. Defaults to None.</param>
        public void Stop(DisconnectReason reason = DisconnectReason.None)
        {
            if (Interlocked.Exchange(ref _stopped, 1) == 1) return;

            // 1. Unwire PeerServer — no new connections will trigger OnServerPeerConnected
            _peerServer.OnPeerConnected -= OnServerPeerConnected;

            // 2. Disconnect all peers — fires PeerDisconnected, removes from session/manager
            _peerManager.DisconnectAll(reason);

            // 3. Complete setup channel — setup thread will drain remaining peers and exit
            _setupChannel.Writer.Complete();

            // 4. Cancel setup thread (unblocks WaitToReadAsync if channel is empty)
            _setupCts.Cancel();

            // 5. Cancel pipeline shutdown
            _shutdownCts.Cancel();

            // 6. Stop pipeline (unwires pipeline events, cleans correlators, completes channels)
            _pipeline.Stop();
        }

        /// <summary>
        /// Gets the wait handle that is signaled when <see cref="Stop"/> is called.
        /// Used by derived classes for blocking Run() loops.
        /// </summary>
        protected WaitHandle ShutdownWaitHandle => _shutdownCts.Token.WaitHandle;

        private void WirePeerCallbacks(DuneManagedPeer managedPeer)
        {
            var peer = managedPeer.Peer;
            var transport = peer.Connection.Transport;

            // OnPacketReceived: the transport clears _receiveInFlight internally before invoking
            // this callback, so we can safely re-arm the next receive here (callback-chained receive).
            Action<ITransport, Segment> onPacketReceived = (t, segment) =>
            {
                if (managedPeer.IsConnected)
                {
                    _pipeline.EnqueueDeserialize(managedPeer.PeerId, segment);
                    // Re-arm the next receive — offloaded so SAEA can't complete synchronously here.
                    managedPeer.ArmReceive();
                }
                else
                {
                    segment.Release();
                }
            };
            transport.OnPacketReceived += onPacketReceived;

            // OnPacketReceiveFailed: the receive loop has stopped. Ask the supervisor to re-arm the
            // peer only for recoverable failures; terminal failures imply the peer is going away
            // (handled by the disconnect path below).
            Action<ITransport, TransportError> onReceiveFailed = (t, error) =>
            {
                if (!IsRecoverableReceiveError(error)) return;
                if (managedPeer.IsConnected)
                    _pipeline.RequestReceiveArm(managedPeer.PeerId);
            };
            transport.OnPacketReceiveFailed += onReceiveFailed;

            // OnDisconnected: unwire transport handlers and remove from peer manager.
            // The PeerDisconnected event drives session and correlator cleanup.
            peer.Connection.OnDisconnected += () =>
            {
                transport.OnPacketReceived -= onPacketReceived;
                transport.OnPacketReceiveFailed -= onReceiveFailed;

                // DisconnectReason is set by DisconnectAsync; defaults to None
                _peerManager.RemovePeer(managedPeer, managedPeer.DisconnectReason);
            };
        }

        /// <summary>
        /// Determines whether a transport receive failure is recoverable — i.e. the peer is still
        /// connected and the receive loop can be safely re-armed. Terminal errors (socket errors,
        /// disconnect, dispose) are handled by the disconnect path, not re-armed here.
        /// </summary>
        private static bool IsRecoverableReceiveError(TransportError error) =>
            error == TransportError.PoolExhausted || error == TransportError.ReceiveAlreadyPending;

        /// <summary>Starts listening for incoming connections.</summary>
        public void StartListening(string address, int port) => _peerServer.StartListening(address, port);

        /// <summary>Stops listening for incoming connections.</summary>
        public void StopListening() => _peerServer.StopListening();

        /// <summary>Accepts an incoming connection.</summary>
        public void AcceptConnection() => _peerServer.AcceptConnection();

        /// <summary>Starts the server pipeline (accept loop + 4 worker threads) and the dedicated setup thread.</summary>
        public void StartPipeline()
        {
            _pipeline.Start(_peerServer);
            _setupTask = Task.Run(() => SetupRunLoop(_setupCts.Token));
        }

        /// <summary>Disconnects a peer with the specified reason.</summary>
        public void DisconnectPeer(Guid peerId, DisconnectReason reason) => _peerManager.DisconnectPeer(peerId, reason);

        /// <summary>Creates a new session.</summary>
        public ISession Create(string name) => _sessionManager.Create(name);

        /// <summary>Destroys a session.</summary>
        public void Destroy(Guid sessionId) => _sessionManager.Destroy(sessionId);

        /// <summary>Adds a peer to a session.</summary>
        public void AddPeerToSession(Guid peerId, Guid sessionId) => _sessionManager.AddPeerToSession(peerId, sessionId);

        /// <summary>Removes a peer from its session.</summary>
        public void RemovePeerFromSession(Guid peerId) => _sessionManager.RemovePeerFromSession(peerId);

        /// <summary>Moves a peer to a different session.</summary>
        public void MovePeer(Guid peerId, Guid newSessionId) => _sessionManager.MovePeer(peerId, newSessionId);

        /// <summary>Gets the session for a peer.</summary>
        public ISession? GetSessionForPeer(Guid peerId) => _sessionManager.GetSessionForPeer(peerId);

        /// <summary>Gets a session by ID.</summary>
        public ISession? GetSession(Guid sessionId) => _sessionManager.GetSession(sessionId);

        /// <summary>
        /// Releases all resources: stops pipeline, stops listening, disconnects peers, destroys sessions. Idempotent.
        /// </summary>
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;

            // Stop unwires, disconnects, and shuts down setup thread + pipeline
            Stop();

            // Wait for setup thread to finish draining any remaining queued peers
            if (_setupTask != null)
                _setupTask.Wait();

            _peerServer.Dispose();
            _peerManager.Dispose();
            _sessionManager.Dispose();
            _pipeline.Dispose();
            _shutdownCts.Dispose();
            _setupCts.Dispose();
        }

        /// <summary>
        /// Async disposal: gracefully drains the pipeline without sync-over-async.
        /// All cleanup runs in a finally block so disposal proceeds even if intermediate
        /// steps throw (best-effort disposal).
        /// </summary>
        /// <param name="reason">Reason passed to DisconnectAll for all connected peers. Defaults to None.</param>
        public async System.Threading.Tasks.ValueTask DisposeAsync(DisconnectReason reason = DisconnectReason.None)
        {
            await DisposeAllAsync(reason).ConfigureAwait(false);
        }

        /// <inheritdoc />
        async System.Threading.Tasks.ValueTask System.IAsyncDisposable.DisposeAsync()
        {
            await DisposeAllAsync(DisconnectReason.None).ConfigureAwait(false);
        }

        /// <summary>Core disposal logic shared by both overloads.</summary>
        async System.Threading.Tasks.ValueTask DisposeAllAsync(DisconnectReason reason)
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;

            // Cancel pipeline shutdown
            _shutdownCts.Cancel();

            // Unwire PeerServer — no new connections
            _peerServer.OnPeerConnected -= OnServerPeerConnected;

            // Disconnect all peers — fires PeerDisconnected, removes from session/manager
            _peerManager.DisconnectAll(reason);

            // Complete setup channel and cancel setup thread
            _setupChannel.Writer.Complete();
            _setupCts.Cancel();

            try
            {
                await _pipeline.StopAsync().ConfigureAwait(false);
            }
            catch { /* best-effort */ }

            if (_setupTask != null)
            {
                try { await _setupTask.ConfigureAwait(false); } catch { }
            }

            try { _peerServer.Dispose(); } catch { }
            try { _peerManager.Dispose(); } catch { }
            try { _sessionManager.Dispose(); } catch { }
            try { _pipeline.Dispose(); } catch { }
            try { _shutdownCts.Dispose(); } catch { }
            try { _setupCts.Dispose(); } catch { }
        }
    }
}