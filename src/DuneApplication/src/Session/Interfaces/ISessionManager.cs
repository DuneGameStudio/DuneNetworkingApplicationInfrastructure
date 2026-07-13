using System;
using System.Collections.Generic;
using DuneApplication.Peer.Interfaces;

namespace DuneApplication.Session.Interfaces
{
    /// <summary>
    /// Manages the lifecycle of multiple sessions and peer-to-session membership.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Server-side abstraction for creating, destroying, and querying sessions.
    /// Handles peer assignment, removal, and cross-session movement.
    /// </para>
    /// </remarks>
    public interface ISessionManager : IDisposable
    {
        /// <summary>Gets all active sessions.</summary>
        IReadOnlyCollection<ISession> Sessions { get; }

        /// <summary>Gets the number of active sessions.</summary>
        int SessionCount { get; }

        /// <summary>Raised when a new session is created.</summary>
        event Action<ISession>? SessionCreated;

        /// <summary>Raised when a session is destroyed.</summary>
        event Action<ISession>? SessionDestroyed;

        /// <summary>Raised when a peer is moved from one session to another.</summary>
        event Action<IManagedPeer, ISession, ISession>? PeerMoved;

        /// <summary>
        /// Creates a new session with the given name.
        /// </summary>
        /// <param name="name">The display name for the session.</param>
        /// <param name="metadata">Optional metadata to attach to the session.</param>
        /// <returns>The created session.</returns>
        ISession Create(string name, IDictionary<string, object?>? metadata = null);

        /// <summary>
        /// Destroys the specified session.
        /// </summary>
        /// <remarks>
        /// <para>
        /// Silently returns if the session does not exist. On destruction, all peer-to-session
        /// mappings referencing the session are cleared.
        /// </para>
        /// </remarks>
        /// <param name="sessionId">The ID of the session to destroy.</param>
        void Destroy(Guid sessionId);

        /// <summary>
        /// Adds a peer to a session.
        /// </summary>
        /// <remarks>
        /// <para>
        /// If the peer already belongs to a different session, it is automatically removed from
        /// that session and moved. Fires <see cref="PeerMoved"/> on cross-session movement.
        /// </para>
        /// </remarks>
        /// <param name="peerId">The ID of the peer to add.</param>
        /// <param name="sessionId">The ID of the target session.</param>
        void AddPeerToSession(Guid peerId, Guid sessionId);

        /// <summary>
        /// Removes a peer from its current session.
        /// </summary>
        /// <remarks>
        /// <para>
        /// Silently returns if the peer is not assigned to any session. Does not disconnect the peer.
        /// </para>
        /// </remarks>
        /// <param name="peerId">The ID of the peer to remove.</param>
        void RemovePeerFromSession(Guid peerId);

        /// <summary>
        /// Moves a peer from one session to another.
        /// </summary>
        /// <remarks>
        /// <para>
        /// Removes the peer from its current session and adds it to the target session.
        /// Fires <see cref="PeerMoved"/> with both old and new session references.
        /// Silently returns if either the peer or target session does not exist.
        /// </para>
        /// </remarks>
        /// <param name="peerId">The ID of the peer to move.</param>
        /// <param name="newSessionId">The ID of the target session.</param>
        void MovePeer(Guid peerId, Guid newSessionId);

        /// <summary>
        /// Gets the session that a peer belongs to.
        /// </summary>
        /// <param name="peerId">The ID of the peer.</param>
        /// <returns>The session, or null if the peer is not in any session.</returns>
        ISession? GetSessionForPeer(Guid peerId);

        /// <summary>
        /// Gets a session by ID.
        /// </summary>
        /// <param name="sessionId">The ID of the session to find.</param>
        /// <returns>The session, or null if not found.</returns>
        ISession? GetSession(Guid sessionId);

        /// <summary>
        /// Gets a session by name.
        /// </summary>
        /// <param name="name">The session name to find.</param>
        /// <returns>The session, or null if not found.</returns>
        ISession? GetSessionByName(string name);
    }
}
