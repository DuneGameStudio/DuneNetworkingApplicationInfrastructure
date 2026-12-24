using DuneNetworkingInfrastructure.Peers;

namespace DuneNetworkingInfrastructure.Packets;

/// <summary>
/// Self-contained fire-and-forget packet combining binary serialization with application execution logic.
/// <see cref="Execute"/> always runs on the user's <c>IPacketDispatcher</c> thread(s), never on an I/O thread.
/// </summary>
/// <typeparam name="TSelf">Concrete implementing packet type.</typeparam>
/// <typeparam name="TApp">Application state/context type.</typeparam>
public interface IPacket<TSelf, TApp> : IPacketData<TSelf>
    where TSelf : IPacket<TSelf, TApp>
{
    /// <summary>Executes this packet's application logic for <paramref name="peer"/>.</summary>
    void Execute(DunePeer<TApp> peer);
}

/// <summary>
/// External handler delegate for shared <see cref="IPacketData{TSelf}"/> types bound to side-specific logic.
/// </summary>
/// <typeparam name="TPacket">Concrete packet type.</typeparam>
/// <typeparam name="TApp">Application state/context type.</typeparam>
public delegate void PacketHandler<TPacket, TApp>(ref TPacket packet, DunePeer<TApp> peer);
