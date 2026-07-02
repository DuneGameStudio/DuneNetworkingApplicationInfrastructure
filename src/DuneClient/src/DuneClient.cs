using System;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DunePresentation.Packet;
using DunePresentation.Peer;
using DunePresentation.Peer.Interfaces;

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
        private DuneManagedPeer? _currentPeer;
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
                    return _currentPeer;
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
            : this(new PacketRegistry())
        {
        }

        /// <summary>
        /// Creates a new client connection manager with a custom packet registry.
        /// </summary>
        /// <param name="packetRegistry">The registry used for incoming packet handler lookup.</param>
        /// <exception cref="ArgumentNullException">Thrown when <paramref name="packetRegistry"/> is null.</exception>
        public DuneClient(PacketRegistry packetRegistry)
        {
            _peerClient = new PeerClient(packetRegistry ?? throw new ArgumentNullException(nameof(packetRegistry)));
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
                _currentPeer = managed;
                _reconnectAttempts = 0;

                // Wire disconnect from Connection BEFORE any state transition
                peer.Connection.OnDisconnected += () =>
                {
                    lock (_lock)
                    {
                        if (_currentPeer == managed)
                        {
                            _currentPeer = null;
                        }
                    }
                    State = ConnectionState.Disconnected;
                    PeerDisconnected?.Invoke(SocketError.Success);
                };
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
                System.Threading.Tasks.Task.Delay(delay).ContinueWith(_ =>
                {
                    lock (_lock)
                    {
                        if (_disposed != 0)
                            return;
                        if (_state != ConnectionState.Disconnected)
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
            var delay = ReconnectPolicy.InitialDelay.TotalMilliseconds;
            for (var i = 1; i < attempts; i++)
                delay *= ReconnectPolicy.BackoffMultiplier;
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
                peer = _currentPeer;
                if (peer != null)
                {
                    peer.DisconnectAsync(DisconnectReason.None);
                    _currentPeer = null;
                }
                _reconnectAttempts = 0;
            }
            State = ConnectionState.Disconnected;
        }

        /// <summary>
        /// Releases all resources and unsubscribes from events. Idempotent.
        /// </summary>
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;

            _peerClient.OnPeerConnected -= OnPeerConnected;
            _peerClient.OnConnectFailed -= OnConnectFailed;
            _peerClient.Dispose();

            lock (_lock)
            {
                if (_currentPeer != null)
                {
                    _currentPeer.Dispose();
                    _currentPeer = null;
                }
            }
        }
    }
}