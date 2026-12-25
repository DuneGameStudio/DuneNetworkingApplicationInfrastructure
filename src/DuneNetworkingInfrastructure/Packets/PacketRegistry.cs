using DuneNetworkingUDP;
using DuneNetworkingInfrastructure.Correlation;
using DuneNetworkingInfrastructure.Peers;

namespace DuneNetworkingInfrastructure.Packets;

internal delegate bool PacketTrampoline<TApp>(DunePeer<TApp> peer, ReadOnlySpan<byte> body, int wireCorrelationId);

internal readonly record struct PacketDispatchEntry<TApp>(
    PacketTrampoline<TApp>? Trampoline,
    bool IsCorrelated)
{
    internal bool IsRegistered => Trampoline is not null;
}

/// <summary>
/// Explicit, reflection-free, NativeAOT-safe packet registry compiled into an O(1) jump table on <see cref="Freeze"/>.
/// </summary>
/// <typeparam name="TApp">Application state/context type.</typeparam>
public sealed class PacketRegistry<TApp>
{
    private readonly Dictionary<ushort, PacketDispatchEntry<TApp>> _registrations = [];
    private PacketDispatchEntry<TApp>[]? _jumpTable;
    private ushort _maxPacketId;

    /// <summary>Gets a value indicating whether the registry has been frozen into its O(1) dispatch table.</summary>
    public bool IsFrozen => _jumpTable is not null;

    /// <summary>Registers a self-executing fire-and-forget packet.</summary>
    public PacketRegistry<TApp> Register<TPacket>()
        where TPacket : IPacket<TPacket, TApp>
    {
        AddRegistration(TPacket.PacketId, isCorrelated: false, static (peer, body, _) =>
        {
            var reader = new PacketReader(body);
            if (!TPacket.TryRead(ref reader, out TPacket packet))
            {
                peer.ReportDeserializeFailed(TPacket.PacketId);
                return false;
            }

            packet.Execute(peer);
            return true;
        });
        return this;
    }

    /// <summary>Registers a fire-and-forget packet with a custom side-specific handler.</summary>
    public PacketRegistry<TApp> Register<TPacket>(PacketHandler<TPacket, TApp> handler)
        where TPacket : IPacketData<TPacket>
    {
        ArgumentNullException.ThrowIfNull(handler);
        AddRegistration(TPacket.PacketId, isCorrelated: false, (peer, body, _) =>
        {
            var reader = new PacketReader(body);
            if (!TPacket.TryRead(ref reader, out TPacket packet))
            {
                peer.ReportDeserializeFailed(TPacket.PacketId);
                return false;
            }

            handler(ref packet, peer);
            return true;
        });
        return this;
    }

    /// <summary>
    /// Registers a self-executing correlated packet. Incoming replies (Reply Bit = 1) route strictly to
    /// <see cref="RequestCorrelator"/>; incoming requests (Reply Bit = 0) execute <c>TPacket.Execute</c>.
    /// </summary>
    public PacketRegistry<TApp> RegisterCorrelated<TPacket>()
        where TPacket : ICorrelatedPacket<TPacket, TApp>
    {
        AddRegistration(TPacket.PacketId, isCorrelated: true, static (peer, body, wireCorrelationId) =>
        {
            var reader = new PacketReader(body);
            if (!TPacket.TryRead(ref reader, out TPacket packet))
            {
                peer.ReportDeserializeFailed(TPacket.PacketId);
                return false;
            }

            int cleanId = wireCorrelationId & RequestCorrelator.IdMask;
            packet.CorrelationId = cleanId;

            if ((wireCorrelationId & RequestCorrelator.ReplyBit) != 0)
            {
                peer.CompleteCorrelatedResponse(cleanId, in packet, TPacket.PacketId);
            }
            else
            {
                packet.Execute(peer);
            }

            return true;
        });
        return this;
    }

    /// <summary>Registers a correlated packet with a custom side-specific request handler.</summary>
    public PacketRegistry<TApp> RegisterCorrelated<TPacket>(PacketHandler<TPacket, TApp> handler)
        where TPacket : ICorrelatedPacketData<TPacket>
    {
        ArgumentNullException.ThrowIfNull(handler);
        AddRegistration(TPacket.PacketId, isCorrelated: true, (peer, body, wireCorrelationId) =>
        {
            var reader = new PacketReader(body);
            if (!TPacket.TryRead(ref reader, out TPacket packet))
            {
                peer.ReportDeserializeFailed(TPacket.PacketId);
                return false;
            }

            int cleanId = wireCorrelationId & RequestCorrelator.IdMask;
            packet.CorrelationId = cleanId;

            if ((wireCorrelationId & RequestCorrelator.ReplyBit) != 0)
            {
                peer.CompleteCorrelatedResponse(cleanId, in packet, TPacket.PacketId);
            }
            else
            {
                handler(ref packet, peer);
            }

            return true;
        });
        return this;
    }

    /// <summary>Registers a pure correlated response packet that only completes awaiting requests.</summary>
    public PacketRegistry<TApp> RegisterResponse<TPacket>()
        where TPacket : ICorrelatedPacketData<TPacket>
    {
        AddRegistration(TPacket.PacketId, isCorrelated: true, static (peer, body, wireCorrelationId) =>
        {
            var reader = new PacketReader(body);
            if (!TPacket.TryRead(ref reader, out TPacket packet))
            {
                peer.ReportDeserializeFailed(TPacket.PacketId);
                return false;
            }

            int cleanId = wireCorrelationId & RequestCorrelator.IdMask;
            packet.CorrelationId = cleanId;
            peer.CompleteCorrelatedResponse(cleanId, in packet, TPacket.PacketId);
            return true;
        });
        return this;
    }

    /// <summary>
    /// Compiles all registrations into a dense O(1) lookup array and prohibits further modifications.
    /// Idempotent when called more than once.
    /// </summary>
    public void Freeze()
    {
        if (_jumpTable is not null)
        {
            return;
        }

        if (_registrations.Count == 0)
        {
            _jumpTable = [];
            return;
        }

        var table = new PacketDispatchEntry<TApp>[_maxPacketId + 1];
        foreach (KeyValuePair<ushort, PacketDispatchEntry<TApp>> kv in _registrations)
        {
            table[kv.Key] = kv.Value;
        }

        _jumpTable = table;
    }

    internal bool TryLookup(ushort packetId, out PacketDispatchEntry<TApp> entry)
    {
        PacketDispatchEntry<TApp>[]? table = _jumpTable;
        if (table is not null && (uint)packetId < (uint)table.Length)
        {
            entry = table[packetId];
            return entry.IsRegistered;
        }

        entry = default;
        return false;
    }

    private void AddRegistration(ushort packetId, bool isCorrelated, PacketTrampoline<TApp> trampoline)
    {
        if (packetId == PacketBatchWriter.BatchPacketId)
        {
            throw new InvalidOperationException($"PacketId 0x{packetId:X4} is reserved for packet batch envelopes.");
        }

        if (_jumpTable is not null)
        {
            throw new InvalidOperationException("Cannot register packets after PacketRegistry has been frozen.");
        }

        if (!_registrations.TryAdd(packetId, new PacketDispatchEntry<TApp>(trampoline, isCorrelated)))
        {
            throw new InvalidOperationException($"PacketId 0x{packetId:X4} is already registered.");
        }

        if (packetId > _maxPacketId)
        {
            _maxPacketId = packetId;
        }
    }
}
