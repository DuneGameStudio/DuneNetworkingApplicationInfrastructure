using DuneNetworkingUDP;
using DuneNetworkingInfrastructure.Packets;

namespace DuneNetworkingInfrastructure.Peers;

/// <summary>
/// Thread-safe named room/channel of peers backed by a copy-on-write snapshot array
/// for zero-allocation, lock-free <see cref="Broadcast{TPacket}"/>.
/// </summary>
/// <typeparam name="TApp">Application state/context type.</typeparam>
public sealed class PeerSession<TApp>
{
    private readonly Lock _lock = new();
    private readonly List<DunePeer<TApp>> _members = [];
    private DunePeer<TApp>[] _snapshot = [];

    internal PeerSession(string name)
    {
        Name = name;
    }

    /// <summary>Gets the unique name of this session/room.</summary>
    public string Name { get; }

    /// <summary>Gets the current member count.</summary>
    public int MemberCount => Volatile.Read(ref _snapshot).Length;

    /// <summary>Returns an immutable snapshot of current session members.</summary>
    public ReadOnlySpan<DunePeer<TApp>> GetMembersSnapshot() => Volatile.Read(ref _snapshot);

    /// <summary>
    /// Broadcasts a fire-and-forget packet to all members of this session with zero locks and zero allocations.
    /// </summary>
    public (int SentCount, int FailedCount) Broadcast<TPacket>(
        in TPacket packet,
        UdpConnectionHandle exclude = default,
        UdpDeliveryMode deliveryMode = UdpDeliveryMode.UnreliableSequenced)
        where TPacket : IPacketData<TPacket>
    {
        DunePeer<TApp>[] members = Volatile.Read(ref _snapshot);
        int sent = 0;
        int failed = 0;

        for (int i = 0; i < members.Length; i++)
        {
            DunePeer<TApp> member = members[i];
            if (member.Handle == exclude)
            {
                continue;
            }

            if (member.Send(in packet, deliveryMode) == UdpSendStatus.Sent)
            {
                sent++;
            }
            else
            {
                failed++;
            }
        }

        return (sent, failed);
    }

    internal bool AddMember(DunePeer<TApp> peer)
    {
        using (_lock.EnterScope())
        {
            if (_members.Contains(peer))
            {
                return false;
            }

            _members.Add(peer);
            Volatile.Write(ref _snapshot, [.. _members]);
            return true;
        }
    }

    internal bool RemoveMember(DunePeer<TApp> peer)
    {
        using (_lock.EnterScope())
        {
            if (!_members.Remove(peer))
            {
                return false;
            }

            Volatile.Write(ref _snapshot, _members.Count == 0 ? [] : [.. _members]);
            return true;
        }
    }

    internal DunePeer<TApp>[] ClearMembers()
    {
        using (_lock.EnterScope())
        {
            DunePeer<TApp>[] old = _snapshot;
            _members.Clear();
            Volatile.Write(ref _snapshot, []);
            return old;
        }
    }
}
