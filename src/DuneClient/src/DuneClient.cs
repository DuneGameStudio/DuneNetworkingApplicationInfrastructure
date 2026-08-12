using System;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DunePresentation.Packet;
using DunePresentation.Peer;
using DunePresentation.Peer.Interfaces;
using DuneApplication.RequestResponse.Interfaces;
using DunePresentation.Encryption.Interface;


namespace DuneClient
{
    /// <summary>
    /// Client connection manager with state tracking and automatic reconnection.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Manages a single client connection with exponential backoff reconnection.
    /// Fires events on state changes, connection success/failure, and disconnection.
    /// </para>
    /// </remarks>
    public class DuneClient : IConnectionManager, IDisposable, IAsyncDisposable
    {
        private readonly PeerClient _peerClient;
        private DuneManagedPeer? _currentPeerClientPeer;
        private DuneClientPipeline? _pipeline;
        private DuneApplication.RequestResponse.RequestCorrelator? _currentCorrelator;
        private readonly object _lock = new object();
        private ConnectionState _state;
        private int _disposed;
        private int _reconnectAttempts;
        private string? _lastAddress;
        private int _lastPort;
        private CancellationTokenSource? _reconnectCts;
        private bool _userDisconnect;

        /// <inheritdoc />
        public ConnectionState State
        {
            get
            {
                lock (_lock) return _state;
            }
            private set
            {
                Action<ConnectionState>? handler = null;
                ConnectionState newState = default;
                lock (_lock)
                {
                    if (_state != value)
                    {
                        _state = value;
                        newState = value;
                        handler = StateChanged;
                    }
                }
                handler?.Invoke(newState);
            }
        }

        /// <inheritdoc />
        public IManagedPeer? CurrentPeer
        {
            get
            {
                lock (_lock)
                    return _currentPeerClientPeer;
            }
        }

        /// <summary>
        /// Gets the request correlator for the current connection, or null if not connected.
        /// Outbound requests sent via the correlator are routed through the managed peer's
        /// ordered, single-flight send queue.
        /// </summary>
        public DuneApplication.RequestResponse.RequestCorrelator? Correlator
            => Volatile.Read(ref _currentCorrelator);

        /// <summary>
        /// Gets or sets the client receive pipeline.
        /// When set, the pipeline manages ReceiveAsync and packet processing on dedicated threads.
        /// When null, the consumer is responsible for wiring transport events.
        /// </summary>
        /// <remarks>
        /// Setting this property stops and disposes any previously configured pipeline.
        /// The pipeline is started automatically when a peer connects and stopped on disconnect.
        /// </remarks>
        public DuneClientPipeline? Pipeline
        {
            get => _pipeline;
            set
            {
                _pipeline?.Dispose();
                _pipeline = value;
            }
        }

        /// <summary>Factory that produces a correlation strategy per connection.</summary>
        private readonly Func<ICorrelationStrategy>? _correlationStrategyFactory;

        /// <inheritdoc />
        public ReconnectPolicy ReconnectPolicy { get; set; }

        /// <inheritdoc />
        public event Action<ConnectionState>? StateChanged;
        /// <inheritdoc />
        public event Action<IManagedPeer>? PeerConnected;
        /// <inheritdoc />
        public event Action<DisconnectReason>? PeerDisconnected;

        /// <summary>
        /// Creates a new client connection manager with a default packet registry.
        /// </summary>
        /// <remarks>
        /// <para>
        /// Initializes with a default empty reconnect policy (disabled).
        /// Wire up events before calling <see cref="Connect"/>.
        /// </para>
        /// </remarks>
        public DuneClient()
            : this(new PacketRegistry(), null)
        {
        }

        /// <summary>
        /// Creates a new client connection manager with a custom packet registry.
        /// </summary>
        /// <param name="packetRegistry">The registry used for incoming packet handler lookup.</param>
        /// <exception cref="ArgumentNullException">Thrown when <paramref name="packetRegistry"/> is null.</exception>
        public DuneClient(PacketRegistry packetRegistry)
            : this(packetRegistry, null)
        {
        }

        /// <summary>
        /// Creates a new client connection manager with a custom packet registry and optional encryptor factory.
        /// </summary>
        /// <param name="packetRegistry">The registry used for incoming packet handler lookup.</param>
        /// <param name="encryptorFactory">Optional factory that produces an encryptor per connection.</param>
        /// <exception cref="ArgumentNullException">Thrown when <paramref name="packetRegistry"/> is null.</exception>
        public DuneClient(PacketRegistry packetRegistry, Func<IPacketEncryptor>? encryptorFactory)
            : this(packetRegistry, encryptorFactory, null)
        {
        }

        /// <summary>
        /// Creates a new client connection manager with a custom packet registry and optional factories.
        /// </summary>
        /// <param name="packetRegistry">The registry used for incoming packet handler lookup.</param>
        /// <param name="encryptorFactory">Optional factory that produces an encryptor per connection.</param>
        /// <param name="correlationStrategyFactory">Optional factory that produces a correlation strategy per connection.</param>
        /// <exception cref="ArgumentNullException">Thrown when <paramref name="packetRegistry"/> is null.</exception>
        public DuneClient(PacketRegistry packetRegistry, Func<IPacketEncryptor>? encryptorFactory, Func<ICorrelationStrategy>? correlationStrategyFactory)
        {
            _correlationStrategyFactory = correlationStrategyFactory;
            _peerClient = new PeerClient(packetRegistry ?? throw new ArgumentNullException(nameof(packetRegistry)), encryptorFactory);
            ReconnectPolicy = new ReconnectPolicy();
            _state = ConnectionState.Disconnected;

            _peerClient.OnPeerConnected += OnPeerConnected;
            _peerClient.OnConnectFailed += OnConnectFailed;
        }

        private void OnPeerConnected(IPeer peer)
        {
            DuneManagedPeer? managed;
            lock (_lock)
            {
                if (_disposed != 0) return;

                // Cancel any pending reconnect delay — connection succeeded
                _reconnectCts?.Cancel();
                _reconnectCts = null;
                _userDisconnect = false;

                managed = new DuneManagedPeer(peer);
                _currentPeerClientPeer = managed;
                _reconnectAttempts = 0;

                // Wire disconnect from Connection BEFORE any state transition
                peer.Connection.OnDisconnected += () =>
                {
                    lock (_lock)
                    {
                        if (_currentPeerClientPeer == managed)
                        {
                            _currentPeerClientPeer = null;
                        }
                    }
                    // Stop pipeline on disconnect
                    _pipeline?.Stop();
                    // Fail and clear the correlator so pending requests report ConnectionLost.
                    var corr = Interlocked.Exchange(ref _currentCorrelator, null);
                    corr?.OnConnectionLost();
                    corr?.Dispose();
                    State = ConnectionState.Disconnected;
                    PeerDisconnected?.Invoke(DisconnectReason.None);
                    // Reconnect on unexpected disconnect (not user-initiated Disconnect()).
                    // _reconnectCts == null guard prevents double-scheduling when Connect() was
                    // already called (e.g., user races Disconnect() with the disconnect callback).
                    // Subsequent retries after the first re-connect attempt are handled by OnConnectFailed.
                    if (!_userDisconnect && ReconnectPolicy.Enabled && _lastAddress != null && _reconnectCts == null)
                    {
                        State = ConnectionState.Reconnecting;
                        Connect(_lastAddress!, _lastPort);
                    }
                };
            }

            // Create a per-connection request correlator whose outbound sends route through the
            // managed peer's ordered, single-flight send queue (symmetric with the server).
            var strategy = _correlationStrategyFactory?.Invoke();
            var correlator = new DuneApplication.RequestResponse.RequestCorrelator(managed.Peer, strategy);
            correlator.ExternalSendCallback = packet =>
            {
                var segment = managed.Peer.SerializeAndEncrypt(packet);
                if (segment.SegmentIndex != 0)
                    managed.EnqueueSend(packet, segment, ((DunePresentation.Packet.Interfaces.IPacket)packet).PacketSize);
                // On serialize failure the peer fires OnSerializeFailed; segment already released.
            };
            Volatile.Write(ref _currentCorrelator, correlator);

            // Start pipeline if configured (pipeline arms receive + runs the process loop).
            if (_pipeline != null)
            {
                try
                {
                    _pipeline.Start(managed);
                }
                catch
                {
                    // Pipeline start can fail on reconnect if the previous pipeline
                    // was not fully cleaned up. The state transition still proceeds.
                }
            }

            State = ConnectionState.Connected;
            PeerConnected?.Invoke(managed);
        }

        private void OnConnectFailed(SocketError error)
        {
            if (Volatile.Read(ref _disposed) == 1)
                return;

            string? address;
            int port;
            int attempts;
            lock (_lock)
            {
                _reconnectAttempts++;
                attempts = _reconnectAttempts;
                address = _lastAddress;
                port = _lastPort;

                // Cancel any previously scheduled reconnect under the same lock
                // to prevent race with Connect() which also manipulates _reconnectCts
                _reconnectCts?.Cancel();
                _reconnectCts?.Dispose();
                _reconnectCts = null;
            }

            if (address == null)
            {
                State = ConnectionState.FailedInitial;
                return;
            }

            State = ConnectionState.Reconnecting;
            PeerDisconnected?.Invoke(DisconnectReason.ProtocolError);

            if (ReconnectPolicy.Enabled && attempts < ReconnectPolicy.MaxAttempts)
            {
                var delay = CalculateReconnectDelay(attempts);
                _reconnectCts = new System.Threading.CancellationTokenSource();
                System.Threading.Tasks.Task.Delay(delay, _reconnectCts.Token).ContinueWith(_ =>
                {
                    lock (_lock)
                    {
                        if (_disposed != 0)
                            return;
                        // Allow reconnect if we're in Reconnecting state (not just Disconnected)
                        if (_state == ConnectionState.Reconnecting)
                            Connect(_lastAddress!, _lastPort);
                    }
                }, CancellationToken.None,
                   TaskContinuationOptions.ExecuteSynchronously,
                   TaskScheduler.Default);
            }
            else
            {
                State = ConnectionState.FailedMaxRetries;
            }
        }

        private TimeSpan CalculateReconnectDelay(int attempts)
        {
            // Compound delay exponentially: InitialDelay * (BackoffMultiplier ^ (attempts - 1))
            // For attempt 1: InitialDelay * multiplier^0 = InitialDelay
            // For attempt 2: InitialDelay * multiplier^1
            // etc.
            var delay = ReconnectPolicy.InitialDelay.TotalMilliseconds * Math.Pow(ReconnectPolicy.BackoffMultiplier, attempts - 1);
            delay = Math.Min(delay, ReconnectPolicy.MaxDelay.TotalMilliseconds);
            return TimeSpan.FromMilliseconds(delay);
        }

        /// <inheritdoc />
        public void Connect(string address, int port)
        {
            lock (_lock)
            {
                if (_disposed != 0) return;

                // Cancel any pending reconnect — new explicit connection takes priority
                _reconnectCts?.Cancel();
                _reconnectCts?.Dispose();
                _reconnectCts = null;

                _lastAddress = address;
                _lastPort = port;
                _reconnectAttempts = 0;
            }
            State = ConnectionState.Connecting;
            _peerClient.ConnectAsync(address, port);
        }

        /// <inheritdoc />
        public void Disconnect(DisconnectReason reason = DisconnectReason.None)
        {
            DuneManagedPeer? peer;
            lock (_lock)
            {
                // Mark as user-initiated so OnDisconnected does not trigger reconnection
                _userDisconnect = true;
                // Cancel any pending reconnect — explicit disconnect takes priority
                _reconnectCts?.Cancel();
                _reconnectCts?.Dispose();
                _reconnectCts = null;

                peer = _currentPeerClientPeer;
                if (peer != null)
                {
                    peer.DisconnectAsync(reason);
                    _currentPeerClientPeer = null;
                }
                _reconnectAttempts = 0;
            }
            // Clear and dispose the correlator so pending requests fail with ConnectionLost.
            var correlator = Interlocked.Exchange(ref _currentCorrelator, null);
            correlator?.OnConnectionLost();
            correlator?.Dispose();
            State = ConnectionState.Disconnected;
        }

        /// <summary>
        /// Releases all resources and unsubscribes from events. Idempotent.
        /// Uses synchronous cleanup only — no sync-over-async.
        /// </summary>
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;

            // Cancel any pending reconnect delay
            _reconnectCts?.Cancel();
            _reconnectCts?.Dispose();
            _reconnectCts = null;

            // Stop pipeline synchronously (unwires events, cancels CTS, completes channel)
            if (_pipeline != null)
            {
                _pipeline.Stop();
                _pipeline.Dispose();
                _pipeline = null;
            }

            _peerClient.OnPeerConnected -= OnPeerConnected;
            _peerClient.OnConnectFailed -= OnConnectFailed;
            _peerClient.Dispose();

            lock (_lock)
            {
                if (_currentPeerClientPeer != null)
                {
                    _currentPeerClientPeer.Dispose();
                    _currentPeerClientPeer = null;
                }
            }
            // Clear and dispose any active correlator.
            var correlator = Interlocked.Exchange(ref _currentCorrelator, null);
            correlator?.Dispose();
        }

        /// <summary>
        /// Async disposal: gracefully cancels reconnection, drains the pipeline, and disposes all
        /// resources. All cleanup proceeds in a finally block so disposal completes even if
        /// intermediate steps throw (best-effort disposal).
        /// </summary>
        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;

            // Cancel any pending reconnect delay
            try { _reconnectCts?.Cancel(); } catch { }
            try { _reconnectCts?.Dispose(); } catch { }
            _reconnectCts = null;

            try
            {
                if (_pipeline != null)
                {
                    await _pipeline.StopAsync().ConfigureAwait(false);
                }
            }
            catch { /* best-effort: continue to cleanup regardless */ }
            finally
            {
                try { _pipeline?.Dispose(); } catch { }
                _pipeline = null;

                try { _peerClient.OnPeerConnected -= OnPeerConnected; } catch { }
                try { _peerClient.OnConnectFailed -= OnConnectFailed; } catch { }
                try { _peerClient.Dispose(); } catch { }

                lock (_lock)
                {
                    try { _currentPeerClientPeer?.Dispose(); } catch { }
                    _currentPeerClientPeer = null;
                }
                var correlator = Interlocked.Exchange(ref _currentCorrelator, null);
                try { correlator?.Dispose(); } catch { }
            }
        }
    }
}