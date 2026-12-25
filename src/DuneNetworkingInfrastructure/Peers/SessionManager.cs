namespace DuneNetworkingInfrastructure.Peers;

/// <summary>
/// Thread-safe manager for named <see cref="PeerSession{TApp}"/> rooms/channels with automatic
/// single-session membership transitions and disconnect cleanup.
/// </summary>
/// <typeparam name="TApp">Application state/context type.</typeparam>
public sealed class SessionManager<TApp>
{
    private readonly Lock _lock = new();
    private readonly Dictionary<string, PeerSession<TApp>> _sessions = new(StringComparer.Ordinal);

    /// <summary>Gets the number of active named sessions.</summary>
    public int SessionCount
    {
        get
        {
            using (_lock.EnterScope())
            {
                return _sessions.Count;
            }
        }
    }

    /// <summary>Gets an existing session by name or creates a new one.</summary>
    public PeerSession<TApp> GetOrCreateSession(string name)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);

        using (_lock.EnterScope())
        {
            if (!_sessions.TryGetValue(name, out PeerSession<TApp>? session))
            {
                session = new PeerSession<TApp>(name);
                _sessions[name] = session;
            }

            return session;
        }
    }

    /// <summary>Attempts to retrieve an existing session by name.</summary>
    public bool TryGetSession(string name, out PeerSession<TApp>? session)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);

        using (_lock.EnterScope())
        {
            return _sessions.TryGetValue(name, out session);
        }
    }

    /// <summary>
    /// Atomically moves <paramref name="peer"/> out of any previous session and into the named session
    /// (creating the session if it does not exist).
    /// </summary>
    public PeerSession<TApp> JoinSession(DunePeer<TApp> peer, string sessionName)
    {
        ArgumentNullException.ThrowIfNull(peer);
        ArgumentException.ThrowIfNullOrEmpty(sessionName);

        using (_lock.EnterScope())
        {
            if (!_sessions.TryGetValue(sessionName, out PeerSession<TApp>? target))
            {
                target = new PeerSession<TApp>(sessionName);
                _sessions[sessionName] = target;
            }

            PeerSession<TApp>? previous = peer.CurrentSession;
            if (!peer.IsConnected)
            {
                if (previous is not null)
                {
                    previous.RemoveMember(peer);
                    peer.SetCurrentSession(null);
                }

                return target;
            }

            if (ReferenceEquals(previous, target))
            {
                return target;
            }

            previous?.RemoveMember(peer);
            target.AddMember(peer);
            peer.SetCurrentSession(target);
            return target;
        }
    }

    /// <summary>Removes <paramref name="peer"/> from its current session, if any.</summary>
    public bool LeaveSession(DunePeer<TApp> peer)
    {
        ArgumentNullException.ThrowIfNull(peer);

        using (_lock.EnterScope())
        {
            PeerSession<TApp>? current = peer.CurrentSession;
            if (current is null)
            {
                return false;
            }

            current.RemoveMember(peer);
            peer.SetCurrentSession(null);
            return true;
        }
    }

    /// <summary>Removes a named session and detaches all of its current members.</summary>
    public bool RemoveSession(string sessionName)
    {
        ArgumentException.ThrowIfNullOrEmpty(sessionName);

        using (_lock.EnterScope())
        {
            if (!_sessions.Remove(sessionName, out PeerSession<TApp>? removed))
            {
                return false;
            }

            DunePeer<TApp>[] formerMembers = removed.ClearMembers();
            for (int i = 0; i < formerMembers.Length; i++)
            {
                if (ReferenceEquals(formerMembers[i].CurrentSession, removed))
                {
                    formerMembers[i].SetCurrentSession(null);
                }
            }

            return true;
        }
    }
}
