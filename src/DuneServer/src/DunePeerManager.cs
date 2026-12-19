using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;

namespace DuneServer
{
    /// <summary>
    /// The set of peers a server is holding, keyed by peer id: membership, the count, the searches,
    /// and the one door a peer leaves through.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>Membership, not connections.</b> A peer in this set is a peer the server finished wiring and
    /// announced; a peer that arrived and was refused by the gate, or died before its first read was
    /// armed, is not in it. This class ends peers and announces their ending — it does not read, send
    /// or decide anything about a connection, and it holds no timer, no queue and no thread.
    /// </para>
    /// <para>
    /// <b>Who owns it, and who may add.</b> The server owns the instance. Registration
    /// (<see cref="AddPeer"/>) and the announcement that makes a registered peer visible
    /// (<see cref="FirePeerConnected"/>) are deliberately off <see cref="IPeerManager"/>: a caller
    /// outside the server cannot produce a peer that is wired, sessioned and armed, and an application
    /// reaches this set through the interface, where it is a thing to read, count and end.
    /// </para>
    /// <para>
    /// <b>One door out.</b> <see cref="DisconnectPeer"/> removes by id, fires
    /// <see cref="IPeerManager.PeerDisconnected"/> once with the caller's reason, and then disposes the
    /// peer — that order is what lets a handler read the peer before it goes. An id that is not a
    /// member does nothing at all, which is the normal case rather than an error: at any scale, the
    /// peer an application acted on has usually already left on its own. There used to be a second
    /// door taking the peer object rather than its id; it was the same call by another name.
    /// </para>
    /// <para>
    /// <b>Teardown.</b> <see cref="Dispose"/> ends every peer it holds WITHOUT announcing them one by
    /// one — the manager is going away, so there is nobody left who could act on sixty thousand
    /// disconnects, and announcing them would be a shutdown that reports itself into a stall.
    /// </para>
    /// </remarks>
    public sealed class DunePeerManager : IPeerManager
    {
        private readonly ConcurrentDictionary<Guid, IManagedPeer> _peers = new ConcurrentDictionary<Guid, IManagedPeer>();

        /// <summary>
        /// Capacity hint consumed by the server's accept gate
        /// (<c>DuneServer.OnServerPeerConnected</c>), which counts registered plus
        /// queued peers before wiring a new one. This class does NOT enforce it:
        /// direct AddPeer calls (the interface has no gate) bypass it by design.
        /// </summary>
        public int MaxPeers { get; set; } = int.MaxValue;

        /// <inheritdoc/>
        public IReadOnlyCollection<IManagedPeer> Peers => (IReadOnlyCollection<IManagedPeer>)_peers.Values;

        /// <inheritdoc/>
        public int PeerCount => _peers.Count;

        /// <inheritdoc/>
        public event Action<IManagedPeer>? PeerConnected;

        /// <inheritdoc/>
        public event Action<IManagedPeer, DisconnectReason>? PeerDisconnected;

        /// <inheritdoc/>
        public void DisconnectPeer(Guid peerId, DisconnectReason reason) => EndPeerLockedOut(peerId, reason);

        // The whole of a removal. A peer leaves this manager by its ID — that is its identity as
        // far as membership is concerned — so a caller holding the peer object passes its PeerId and
        // everyone goes through the one door. There used to be a second door here,
        // RemovePeer(IManagedPeer, …), which was this same call by a different name; two names for
        // one operation is two things to keep in step, and one of them is always the one that drifts.
        private void EndPeerLockedOut(Guid peerId, DisconnectReason reason)
        {
            if (!_peers.TryRemove(peerId, out var peerToRemove))
                return;

            PeerDisconnected?.Invoke(peerToRemove, reason);

            // Synchronous force close: Dispose closes the socket. Per the BCL, closing a socket
            // cancels its pending IO, and when that cancellation actually happens the close
            // changes from a graceful FIN to an abortive RST — with nothing in flight it is a
            // clean FIN (dotnet/runtime#43385). The DisconnectAsync call that used to precede this
            // only STARTED a FIN handshake that this very Dispose unregisters and voids — a
            // graceful path that was never observable, and the reason is carried by the event
            // above. If an async graceful teardown becomes a first-class grade, it gets its own
            // path.
            peerToRemove.Dispose();
        }

        /// <inheritdoc/>
        public IManagedPeer? GetPeer(Guid peerId)
        {
            _peers.TryGetValue(peerId, out var peer);
            return peer;
        }

        // Both searches walk the table rather than reading Values first: taking Values builds a
        // fresh array of every peer, so asking for the first match on a server holding a large
        // number of connections would cost a full copy of them. Enumeration of a concurrent table
        // is weakly consistent either way, which is the only guarantee it offers.
        /// <inheritdoc/>
        public IManagedPeer? FindByPredicate(Predicate<IManagedPeer> predicate)
        {
            foreach (var entry in _peers)
                if (predicate(entry.Value)) return entry.Value;
            return null;
        }

        /// <inheritdoc/>
        public IReadOnlyCollection<IManagedPeer> FindByPredicateAll(Predicate<IManagedPeer> predicate)
        {
            var list = new List<IManagedPeer>();
            foreach (var entry in _peers)
                if (predicate(entry.Value)) list.Add(entry.Value);
            return list;
        }

        /// <summary>
        /// Registers a peer the server has finished wiring. Deliberately not on the interface:
        /// membership here is the server's act, not the application's — a caller outside the server
        /// cannot produce a peer that is wired, in a session and armed for its first read, and the
        /// announcement that makes a registered peer visible is <see cref="FirePeerConnected"/>,
        /// which the server fires only once all three are true. An application reaches the peer set
        /// through <see cref="IPeerManager"/>, where it is a thing to read and to end.
        /// </summary>
        /// <remarks>
        /// Registering the same id twice keeps the first peer and says nothing: identity is the
        /// peer's own, and a peer that arrives twice is a caller bug rather than a state to merge.
        /// </remarks>
        public void AddPeer(IManagedPeer peer)
        {
            _peers.TryAdd(peer.PeerId, peer);
        }

        /// <inheritdoc/>
        public void DisconnectAll(DisconnectReason reason)
        {
            var snapshot = _peers.Values.ToArray();
            foreach (var peer in snapshot)
                DisconnectPeer(peer.PeerId, reason);
        }

        /// <summary>
        /// Announces a peer the server has finished wiring. Not on the interface: announcing is
        /// the server's decision, made once the peer is registered, in a session and armed for
        /// its first read — a manager that announced on AddPeer would report peers that were never
        /// given a session.
        /// </summary>
        internal void FirePeerConnected(IManagedPeer peer)
        {
            PeerConnected?.Invoke(peer);
        }

        /// <summary>
        /// Ends every peer it holds, without announcing them one by one: the manager itself is
        /// going away, so there is nobody left who could act on sixty thousand disconnects.
        /// </summary>
        public void Dispose()
        {
            foreach (var peer in _peers.Values)
                peer.Dispose();
            _peers.Clear();
        }
    }
}