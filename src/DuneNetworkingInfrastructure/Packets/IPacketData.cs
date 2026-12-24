namespace DuneNetworkingInfrastructure.Packets;

/// <summary>
/// Fire-and-forget packet data contract (wire header: <c>[2B LE PacketId][Fields]</c>).
/// Intentionally separate from <c>ICorrelatedPacketData</c> so correlated packets cannot be
/// accidentally sent without their 4-byte correlation header at compile time.
/// </summary>
/// <typeparam name="TSelf">Concrete implementing packet type.</typeparam>
public interface IPacketData<TSelf> : IPacketSerializable<TSelf>
    where TSelf : IPacketData<TSelf>;
