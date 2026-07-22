using System;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DunePresentation.Packet;
using DunePresentation.Peer;
using DunePresentation.Peer.Interfaces;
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
    public class DuneClient : IConnectionManager, IDisposable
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

        /// <inheritdoc />
        public ReconnectPolicy ReconnectPolicy { get; set; }

        /// <inheritdoc />
        public event Action<ConnectionState>? StateChanged;
        /// <inheritdoc />
        public event Action<IManagedPeer>? PeerConnected;
        /// <inheritdoc />
        public event Action<SocketError>? PeerDisconnected;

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
        {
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
                    PeerDisconnected?.Invoke(SocketError.Success);
                };
            }

            // Create a per-connection request correlator whose outbound sends route through the
            // managed peer's ordered, single-flight send queue (symmetric with the server).
            var correlator = new DuneApplication.RequestResponse.RequestCorrelator(managed.Peer);
            correlator.ExternalSendCallback = packet =>
            {
                var segment = managed.Peer.SerializeAndEncrypt(packet);
                if (segment.SegmentIndex != 0)
                    managed.EnqueueSend(packet, segment, ((DunePresentation.Packet.Interfaces.IPacket)packet).PacketSize);
                // On serialize failure the peer fires OnSerializeFailed; segment already released.
            };
            Volatile.Write(ref _currentCorrelator, correlator);

            // Start pipeline if configured (pipeline arms receive + runs the process loop).
            _pipeline?.Start(managed);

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
            }

            if (address == null)
            {
                State = ConnectionState.FailedMaxRetries;
                PeerDisconnected?.Invoke(error);
                return;
            }

            State = ConnectionState.Reconnecting;
            PeerDisconnected?.Invoke(error);

            if (ReconnectPolicy.Enabled && attempts < ReconnectPolicy.MaxAttempts)
            {
                var delay = CalculateReconnectDelay(attempts);
                var cts = new System.Threading.CancellationTokenSource();
                // Store the CTS so we can cancel on dispose (not implemented here for simplicity)
                System.Threading.Tasks.Task.Delay(delay, cts.Token).ContinueWith(_ =>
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

                _lastAddress = address;
                _lastPort = port;
                _reconnectAttempts = 0;
            }
            State = ConnectionState.Connecting;
            _peerClient.ConnectAsync(address, port);
        }

        /// <inheritdoc />
        public void Disconnect()
        {
            DuneManagedPeer? peer;
            lock (_lock)
            {
                peer = _currentPeerClientPeer;
                if (peer != null)
                {
                    peer.DisconnectAsync(DisconnectReason.None);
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
        /// </summary>
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;

            _pipeline?.Dispose();
            _pipeline = null;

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
    }
}