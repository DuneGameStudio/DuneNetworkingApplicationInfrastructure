using DuneNetworkingUDP;

namespace DuneNetworkingInfrastructure;

/// <summary>Zero-allocation descriptor emitted whenever a packet is dropped.</summary>
/// <param name="Handle">Connection handle associated with the drop.</param>
/// <param name="Direction">Whether the drop occurred on inbound or outbound processing.</param>
/// <param name="Reason">Specific reason the packet was dropped.</param>
/// <param name="PacketId">Packet identifier when known, otherwise 0.</param>
public readonly record struct PacketDropInfo(
    UdpConnectionHandle Handle,
    PacketDirection Direction,
    PacketDropReason Reason,
    ushort PacketId);
