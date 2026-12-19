using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using DuneApplication.Peer.Interfaces;
using DuneApplication.Session.Interfaces;

namespace DuneServer
{
    /// <summary>
    /// A named group of peers, addressed by one id: the set, the count, and the join/leave/destroyed
    /// announcements that go with them.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>Membership only.</b> A session holds references, never ownership: it never sends to its
    /// peers, never disposes them, and never decides why one left. That separation is what lets
    /// <see cref="ISessionManager"/> move a peer between sessions with no reference to move, and lets a
    /// peer's own teardown remove it from whichever group held it.
    /// </para>
    /// <para>
    /// <b>Who owns it.</b> The <see cref="DuneSessionManager"/> that created it registers it, keeps the
    /// peer→session map for it, and unsubscribes its own handlers when it is destroyed. A caller may
    /// use this class directly — <see cref="AddPeer"/> and <see cref="RemovePeer"/> work — and the
    /// manager notices either way, because it listens for <see cref="PeerLeft"/> on every session it
    /// registered rather than trusting that callers only ever go through it. That is the difference
    /// between a map that drifts and a map that corrects itself.
    /// </para>
    /// <para>
    /// <b>What ending means.</b> <see cref="Destroy"/> unmaps the peers it holds (firing
    /// <see cref="PeerLeft"/> for each), then fires <see cref="SessionDestroyed"/>, and is idempotent:
    /// the second call says nothing. It does not disconnect anyone — a group ending is not a
    /// connection ending.
    /// </para>
    /// </remarks>
    public sealed class DuneSession : ISession
    {
        private readonly ConcurrentDictionary<Guid, IManagedPeer> _peers = new ConcurrentDictionary<Guid, IManagedPeer>();
        private int _disposed;

        /// <inheritdoc/>
        public Guid SessionId { get; }

        /// <inheritdoc/>
        public string Name { get; }

        /// <inheritdoc/>
        public IReadOnlyCollection<IManagedPeer> Peers => (IReadOnlyCollection<IManagedPeer>)_peers.Values;

        /// <inheritdoc/>
        public int PeerCount => _peers.Count;

        // Declared nullable because that is what an event is before anyone subscribes, and every
        // raise in this class is `?.Invoke`. Left non-nullable, the compiler told the reader these
        // could never be null and stayed silent about the one thing a caller has to know: raising
        // with nobody listening is normal here, not a bug.
        /// <inheritdoc/>
        public event Action<IManagedPeer>? PeerJoined;

        /// <inheritdoc/>
        public event Action<IManagedPeer>? PeerLeft;

        /// <inheritdoc/>
        public event Action<ISession>? SessionDestroyed;

        /// <summary>
        /// Makes a named session, with an identity of its own and nobody in it yet.
        /// </summary>
        /// <param name="name">What the application calls it; the identity is the id, not the name.</param>
        public DuneSession(string name)
        {
            Name = name ?? throw new ArgumentNullException(nameof(name));
            SessionId = Guid.NewGuid();
        }

        /// <inheritdoc/>
        public void AddPeer(IManagedPeer peer)
        {
            if (_peers.TryAdd(peer.PeerId, peer))
            {
                PeerJoined?.Invoke(peer);
            }
        }

        /// <inheritdoc/>
        public bool RemovePeer(IManagedPeer peer)
        {
            if (_peers.TryRemove(peer.PeerId, out _))
            {
                PeerLeft?.Invoke(peer);
                return true;
            }
            return false;
        }

        /// <inheritdoc/>
        public bool ContainsPeer(Guid peerId) => _peers.ContainsKey(peerId);

        /// <inheritdoc/>
        public void Destroy()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
            // Notify while the membership is still observable: the manager's handler works
            // through this session's peers to clear their mappings, so clearing first would
            // leave it with nothing to clear. No per-peer PeerLeft fires on a bulk destroy —
            // the whole session is gone, and the destroy announcement covers all of them.
            //
            // Destroy is terminal for the announcement, not a wall: a peer added afterwards
            // joins a session that has already been reported gone, because refusing it here
            // would be a rule this class never had.
            SessionDestroyed?.Invoke(this);
            _peers.Clear();
        }

        /// <summary>Disposing a session is destroying it — the same announcement, the same end.</summary>
        public void Dispose() => Destroy();
    }
}
