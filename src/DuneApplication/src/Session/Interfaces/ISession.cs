using System;
using System.Collections.Generic;
using DuneApplication.Peer.Interfaces;

namespace DuneApplication.Session.Interfaces
{
    /// <summary>
    /// A logical grouping of connected peers for coordinated interaction.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Represents an isolated context (room, lobby, game instance) where peers
    /// can interact. Manages peer membership and lifecycle state transitions.
    /// </para>
    /// </remarks>
    public interface ISession : IDisposable
    {
        /// <summary>Gets a unique identifier for this session.</summary>
        Guid SessionId { get; }

        /// <summary>Gets the display name of the session.</summary>
        string Name { get; }

        /// <summary>Gets the current lifecycle state of the session.</summary>
        SessionState State { get; }

        /// <summary>Gets the peers currently in this session.</summary>
        IReadOnlyCollection<IManagedPeer> Peers { get; }

        /// <summary>Gets the number of peers in this session.</summary>
        int PeerCount { get; }

        /// <summary>Raised when the session state changes.</summary>
        event Action<SessionState>? StateChanged;

        /// <summary>Raised when a peer joins the session.</summary>
        event Action<IManagedPeer>? PeerJoined;

        /// <summary>Raised when a peer leaves the session.</summary>
        event Action<IManagedPeer>? PeerLeft;

        /// <summary>Raised when the session is destroyed.</summary>
        event Action<ISession>? SessionDestroyed;

        /// <summary>
        /// Adds a peer to the session.
        /// </summary>
        void AddPeer(IManagedPeer peer);

        /// <summary>
        /// Removes a peer from the session.
        /// </summary>
        /// <returns>True if the peer was removed; false if not a member.</returns>
        bool RemovePeer(IManagedPeer peer);

        /// <summary>
        /// Checks if a peer is in this session.
        /// </summary>
        bool ContainsPeer(Guid peerId);

        /// <summary>Transitions the session to the <see cref="SessionState.Active"/> state.</summary>
        void Activate();

        /// <summary>Transitions the session to the <see cref="SessionState.Ending"/> state.</summary>
        void End();

        /// <summary>
        /// Transitions the session to the <see cref="SessionState.Destroyed"/> state
        /// and fires <see cref="SessionDestroyed"/>.
        /// </summary>
        void Destroy();

        /// <summary>Default disposal delegates to <see cref="Destroy"/>.</summary>
        void IDisposable.Dispose() => Destroy();
    }
}