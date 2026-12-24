namespace DuneNetworkingInfrastructure;

/// <summary>Direction of a dropped packet event.</summary>
public enum PacketDirection : byte
{
    /// <summary>Packet arrived from a remote peer.</summary>
    Inbound = 1,

    /// <summary>Packet was being sent to a remote peer.</summary>
    Outbound = 2,
}
