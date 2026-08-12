using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using DuneApplication.Peer.Interfaces;
using DuneApplication.Session;
using DuneApplication.Session.Interfaces;

namespace DuneServer
{
    /// <summary>
    /// Session implementation that groups peers with lifecycle state management.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Transitions through <see cref="SessionState"/> values: Created → Active → Ending → Destroyed.
    /// Fires <see cref="PeerJoined"/> and <see cref="PeerLeft"/> events when peers are added or removed.
    /// </para>
    /// <para>
    /// Uses ConcurrentDictionary for thread-safe, allocation-free peer access.
    /// </para>
    /// </remarks>
    public sealed class DuneSession : ISession
    {
        private readonly ConcurrentDictionary<Guid, IManagedPeer> _peers = new ConcurrentDictionary<Guid, IManagedPeer>();
        private readonly object _stateLock = new object();
        private SessionState _state;

        /// <inheritdoc />
        public Guid SessionId { get; }

        /// <inheritdoc />
        public string Name { get; }

        /// <inheritdoc />
        public SessionState State
        {
            get
            {
                lock (_stateLock) return _state;
            }
            private set
            {
                lock (_stateLock)
                {
                    if (_state != value)
                    {
                        _state = value;
                        StateChanged?.Invoke(value);
                        if (value == SessionState.Destroyed)
                            SessionDestroyed?.Invoke(this);
                    }
                }
            }
        }

        /// <inheritdoc />
        public IReadOnlyCollection<IManagedPeer> Peers => (IReadOnlyCollection<IManagedPeer>)_peers.Values;

        /// <inheritdoc />
        public int PeerCount => _peers.Count;

        /// <inheritdoc />
        public event Action<SessionState>? StateChanged;

        /// <inheritdoc />
        public event Action<IManagedPeer>? PeerJoined;

        /// <inheritdoc />
        public event Action<IManagedPeer>? PeerLeft;

        /// <summary>
        /// Fired when the session is destroyed.
        /// </summary>
        public event Action<ISession>? SessionDestroyed;

        /// <summary>
        /// Creates a new session with the specified name.
        /// </summary>
        /// <param name="name">The session name.</param>
        public DuneSession(string name)
        {
            SessionId = Guid.NewGuid();
            Name = name ?? throw new ArgumentNullException(nameof(name));
            _state = SessionState.Created;
        }

        /// <summary>Transitions the session to the <see cref="SessionState.Active"/> state.</summary>
        /// <remarks>Only valid from <see cref="SessionState.Created"/>. Ignores the call otherwise.</remarks>
        public void Activate()
        {
            lock (_stateLock)
            {
                if (_state != SessionState.Created) return;
                _state = SessionState.Active;
                StateChanged?.Invoke(SessionState.Active);
            }
        }

        /// <summary>Transitions the session to the <see cref="SessionState.Ending"/> state.</summary>
        /// <remarks>Only valid from <see cref="SessionState.Active"/>. Ignores the call otherwise.</remarks>
        public void End()
        {
            lock (_stateLock)
            {
                if (_state != SessionState.Active) return;
                _state = SessionState.Ending;
                StateChanged?.Invoke(SessionState.Ending);
            }
        }

        /// <summary>
        /// Transitions the session to the <see cref="SessionState.Destroyed"/> state
        /// and fires <see cref="SessionDestroyed"/>.
        /// </summary>
        /// <remarks>Idempotent — calling on an already-destroyed session is a no-op.</remarks>
        public void Destroy()
        {
            lock (_stateLock)
            {
                if (_state == SessionState.Destroyed) return;
                _state = SessionState.Destroyed;
                StateChanged?.Invoke(SessionState.Destroyed);
                SessionDestroyed?.Invoke(this);
            }
        }

        /// <summary>
        /// Adds a peer to the session. Only adds if the peer is not already a member.
        /// Fires <see cref="PeerJoined"/> on successful addition.
        /// </summary>
        /// <param name="peer">The peer to add.</param>
        public void AddPeer(IManagedPeer peer)
        {
            if (_peers.TryAdd(peer.PeerId, peer))
                PeerJoined?.Invoke(peer);
        }

        /// <summary>
        /// Removes a peer from the session. Fires <see cref="PeerLeft"/> on successful removal.
        /// </summary>
        /// <param name="peer">The peer to remove.</param>
        /// <returns>True if the peer was removed; otherwise false if it was not a member.</returns>
        public bool RemovePeer(IManagedPeer peer)
        {
            if (_peers.TryRemove(peer.PeerId, out _))
            {
                PeerLeft?.Invoke(peer);
                return true;
            }
            return false;
        }

        /// <summary>
        /// Checks if a peer is in this session.
        /// </summary>
        /// <param name="peerId">The peer ID to check.</param>
        /// <returns>True if the peer is in this session.</returns>
        public bool ContainsPeer(Guid peerId) => _peers.ContainsKey(peerId);

        /// <inheritdoc />
        public void Dispose() => Destroy();

        /// <inheritdoc />
        void ISession.Activate() => Activate();

        /// <inheritdoc />
        void ISession.End() => End();

        /// <inheritdoc />
        void ISession.Destroy() => Destroy();
    }
}