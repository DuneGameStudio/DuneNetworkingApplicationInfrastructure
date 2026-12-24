using DuneNetworkingInfrastructure.Packets;

namespace DuneNetworkingInfrastructure.Correlation;

/// <summary>
/// Correlated request/response packet data contract (wire header: <c>[2B LE PacketId][4B LE CorrelationId+ReplyBit][Fields]</c>).
/// Separate from <see cref="IPacketData{TSelf}"/> so correlated packets cannot be sent via <c>peer.Send</c>.
/// </summary>
/// <typeparam name="TSelf">Concrete implementing packet type.</typeparam>
public interface ICorrelatedPacketData<TSelf> : IPacketSerializable<TSelf>
    where TSelf : ICorrelatedPacketData<TSelf>
{
    /// <summary>Gets or sets the 31-bit correlation identifier managed automatically by Layer 2.</summary>
    int CorrelationId { get; set; }
}
