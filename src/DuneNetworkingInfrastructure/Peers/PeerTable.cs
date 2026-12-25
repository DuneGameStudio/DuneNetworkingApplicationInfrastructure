using DuneNetworkingUDP;
using DuneNetworkingInfrastructure.Packets;

namespace DuneNetworkingInfrastructure.Peers;

/// <summary>
/// O(1) slot-indexed peer table providing lock-free lookups, zero-allocation broadcasts,
/// and correlation timeout sweeping.
/// </summary>
/// <typeparam name="TApp">Application state/context type.</typeparam>
public sealed class PeerTable<TApp>
{
    private readonly DunePeer<TApp>?[] _peersBySlot;
    private int _highWaterSlotIndex = -1;
    private int _count;

    internal PeerTable(int maxConnections)
    {
        _peersBySlot = new DunePeer<TApp>?[maxConnections];
    }

    /// <summary>Gets the number of currently registered peers.</summary>
    public int Count => Volatile.Read(ref _count);

    /// <summary>Attempts to retrieve an active peer by its <see cref="UdpConnectionHandle"/> in O(1).</summary>
    public bool TryGetPeer(UdpConnectionHandle handle, out DunePeer<TApp>? peer)
    {
        if (handle.IsValid && (uint)handle.SlotIndex < (uint)_peersBySlot.Length)
        {
            DunePeer<TApp>? candidate = Volatile.Read(ref _peersBySlot[handle.SlotIndex]);
            if (candidate is not null && candidate.Handle == handle)
            {
                peer = candidate;
                return true;
            }
        }

        peer = null;
        return false;
    }

    /// <summary>
    /// Broadcasts a fire-and-forget packet to all active peers with zero heap allocations.
    /// </summary>
    public (int SentCount, int FailedCount) Broadcast<TPacket>(
        in TPacket packet,
        UdpConnectionHandle exclude = default,
        UdpDeliveryMode deliveryMode = UdpDeliveryMode.UnreliableSequenced)
        where TPacket : IPacketData<TPacket>
    {
        int highWater = Volatile.Read(ref _highWaterSlotIndex);
        int sent = 0;
        int failed = 0;

        for (int i = 0; i <= highWater; i++)
        {
            DunePeer<TApp>? peer = Volatile.Read(ref _peersBySlot[i]);
            if (peer is null || peer.Handle == exclude)
            {
                continue;
            }

            if (peer.Send(in packet, deliveryMode) == UdpSendStatus.Sent)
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

    internal void Register(DunePeer<TApp> peer)
    {
        int slot = peer.Handle.SlotIndex;
        Volatile.Write(ref _peersBySlot[slot], peer);
        Interlocked.Increment(ref _count);

        int current = Volatile.Read(ref _highWaterSlotIndex);
        while (slot > current)
        {
            int prev = Interlocked.CompareExchange(ref _highWaterSlotIndex, slot, current);
            if (prev == current)
            {
                break;
            }

            current = prev;
        }
    }

    internal void Unregister(DunePeer<TApp> peer)
    {
        int slot = peer.Handle.SlotIndex;
        if (Interlocked.CompareExchange(ref _peersBySlot[slot], null, peer) == peer)
        {
            Interlocked.Decrement(ref _count);
        }
    }

    internal void SweepCorrelators(long nowTicks)
    {
        int highWater = Volatile.Read(ref _highWaterSlotIndex);
        for (int i = 0; i <= highWater; i++)
        {
            DunePeer<TApp>? peer = Volatile.Read(ref _peersBySlot[i]);
            if (peer is not null && peer.HasCorrelator)
            {
                peer.SweepCorrelator(nowTicks);
            }
        }
    }
}
