using System;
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
    /// Peer collection mutations are protected by an internal lock to ensure thread safety.
    /// </para>
    /// </remarks>
    public sealed class DuneSession : ISession
    {
        private readonly HashSet<IManagedPeer> _peers = new HashSet<IManagedPeer>();
        private readonly object _lock = new object();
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
                lock (_lock) return _state;
            }
            private set
            {
                Action<SessionState>? handler = null;
                SessionState newState = default;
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
        public IReadOnlyCollection<IManagedPeer> Peers
        {
            get
            {
                lock (_lock)
                    return new List<IManagedPeer>(_peers);
            }
        }

        /// <inheritdoc />
        public IDictionary<string, object?> Metadata { get; }

        /// <inheritdoc />
        public event Action<SessionState>? StateChanged;

        /// <inheritdoc />
        public event Action<IManagedPeer>? PeerJoined;

        /// <inheritdoc />
        public event Action<IManagedPeer>? PeerLeft;

        /// <summary>
        /// Creates a new session with the specified name and optional metadata.
        /// </summary>
        /// <param name="name">The session name.</param>
        /// <param name="metadata">Optional key-value metadata store; defaults to an empty dictionary.</param>
        public DuneSession(string name, IDictionary<string, object?>? metadata = null)
        {
            SessionId = Guid.NewGuid();
            Name = name;
            Metadata = metadata ?? new Dictionary<string, object?>();
            _state = SessionState.Created;
        }

        /// <summary>Transitions the session to the <see cref="SessionState.Active"/> state.</summary>
        public void Activate()
        {
            State = SessionState.Active;
        }

        /// <summary>Transitions the session to the <see cref="SessionState.Ending"/> state.</summary>
        public void End()
        {
            State = SessionState.Ending;
        }

        /// <summary>
        /// Transitions the session to the <see cref="SessionState.Destroyed"/> state
        /// and fires <see cref="SessionDestroyed"/>.
        /// </summary>
        public void Destroy()
        {
            State = SessionState.Destroyed;
            SessionDestroyed?.Invoke(this);
        }

        /// <summary>Fired when the session is destroyed.</summary>
        public event Action<ISession>? SessionDestroyed;

        /// <summary>
        /// Adds a peer to the session. Only adds if the peer is not already a member.
        /// Fires <see cref="PeerJoined"/> on successful addition.
        /// </summary>
        /// <param name="peer">The peer to add.</param>
        public void AddPeer(IManagedPeer peer)
        {
            bool isNew = false;
            lock (_lock)
            {
                isNew = _peers.Add(peer);
            }
            if (isNew)
                PeerJoined?.Invoke(peer);
        }

        /// <summary>
        /// Removes a peer from the session. Fires <see cref="PeerLeft"/> on successful removal.
        /// </summary>
        /// <param name="peer">The peer to remove.</param>
        /// <returns>True if the peer was removed; otherwise false if it was not a member.</returns>
        public bool RemovePeer(IManagedPeer peer)
        {
            bool removed = false;
            lock (_lock)
            {
                removed = _peers.Remove(peer);
            }
            if (removed)
                PeerLeft?.Invoke(peer);
            return removed;
        }

        /// <inheritdoc />
        public void Dispose()
        {
            Destroy();
        }
    }
}