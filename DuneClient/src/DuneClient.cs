using System;
using System.Net.Sockets;
using System.Threading;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DunePresentation.Packet;
using DunePresentation.Peer;
using DunePresentation.Peer.Interfaces;

namespace DuneClient
{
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

        public ConnectionState State
        {
            get => _state;
            private set
            {
                if (_state != value)
                {
                    _state = value;
                    StateChanged?.Invoke(_state);
                }
            }
        }

        public IManagedPeer? CurrentPeer
        {
            get
            {
                lock (_lock)
                    return _currentPeer;
            }
        }

        public ReconnectPolicy ReconnectPolicy { get; set; }

        public event Action<ConnectionState>? StateChanged;
        public event Action<IManagedPeer>? PeerConnected;
        public event Action<SocketError>? PeerDisconnected;

        public DuneClient()
        {
            _peerClient = new PeerClient(new PacketRegistry());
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

                // Wire disconnect from Connection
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
            string? address;
            int port;
            lock (_lock)
            {
                _reconnectAttempts++;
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

            if (ReconnectPolicy.Enabled && _reconnectAttempts < ReconnectPolicy.MaxAttempts)
            {
                var delay = CalculateReconnectDelay();
                System.Threading.Tasks.Task.Delay(delay).ContinueWith(_ =>
                {
                    lock (_lock)
                    {
                        if (_disposed == 0 && State != ConnectionState.Disconnected)
                            Connect(_lastAddress!, _lastPort);
                    }
                }, System.Threading.CancellationToken.None,
                   System.Threading.Tasks.TaskContinuationOptions.ExecuteSynchronously,
                   System.Threading.Tasks.TaskScheduler.Default);
            }
            else
            {
                State = ConnectionState.FailedMaxRetries;
            }
        }

        private TimeSpan CalculateReconnectDelay()
        {
            var delay = ReconnectPolicy.InitialDelay.TotalMilliseconds;
            for (var i = 1; i < _reconnectAttempts; i++)
                delay *= ReconnectPolicy.BackoffMultiplier;
            delay = Math.Min(delay, ReconnectPolicy.MaxDelay.TotalMilliseconds);
            return TimeSpan.FromMilliseconds(delay);
        }

        public void Connect(string address, int port)
        {
            lock (_lock)
            {
                if (_disposed != 0) return;

                _lastAddress = address;
                _lastPort = port;
            }
            _reconnectAttempts = 0;
            State = ConnectionState.Connecting;
            _peerClient.ConnectAsync(address, port);
        }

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