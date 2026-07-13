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
        private SessionState _state;

        /// <inheritdoc />
        public Guid SessionId { get; }

        /// <inheritdoc />
        public string Name { get; }

        /// <inheritdoc />
        public SessionState State
        {
            get => _state;
            private set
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

        /// <inheritdoc />
        public IReadOnlyCollection<IManagedPeer> Peers => (IReadOnlyCollection<IManagedPeer>)_peers.Values;

        /// <inheritdoc />
        public int PeerCount => _peers.Count;

        /// <inheritdoc />
        public IDictionary<string, object?> Metadata { get; } = new ConcurrentDictionary<string, object?>();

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
        /// Creates a new session with the specified name and optional metadata.
        /// </summary>
        /// <param name="name">The session name.</param>
        /// <param name="metadata">Optional key-value metadata store.</param>
        public DuneSession(string name, IDictionary<string, object?>? metadata = null)
        {
            SessionId = Guid.NewGuid();
            Name = name ?? throw new ArgumentNullException(nameof(name));
            if (metadata != null)
            {
                foreach (var kvp in metadata) Metadata[kvp.Key] = kvp.Value;
            }
            _state = SessionState.Created;
        }

        /// <summary>Transitions the session to the <see cref="SessionState.Active"/> state.</summary>
        public void Activate() => State = SessionState.Active;

        /// <summary>Transitions the session to the <see cref="SessionState.Ending"/> state.</summary>
        public void End() => State = SessionState.Ending;

        /// <summary>
        /// Transitions the session to the <see cref="SessionState.Destroyed"/> state
        /// and fires <see cref="SessionDestroyed"/>.
        /// </summary>
        public void Destroy() => State = SessionState.Destroyed;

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
    }
}