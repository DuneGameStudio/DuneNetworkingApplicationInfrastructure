namespace DuneNetworkingInfrastructure.Packets;

/// <summary>
/// Common zero-copy binary serialization contract shared by fire-and-forget and correlated packets.
/// </summary>
/// <typeparam name="TSelf">Concrete implementing packet type.</typeparam>
public interface IPacketSerializable<TSelf>
    where TSelf : IPacketSerializable<TSelf>
{
    /// <summary>Gets the unique 16-bit packet type identifier.</summary>
    static abstract ushort PacketId { get; }

    /// <summary>
    /// Returns an upper bound (in bytes) for serializing this packet's user fields
    /// (excluding the 2-byte <see cref="PacketId"/> and optional 4-byte correlation ID).
    /// </summary>
    int GetMaxByteCount();

    /// <summary>Serializes this packet's user fields directly into <paramref name="writer"/>.</summary>
    bool TryWrite(ref PacketWriter writer);

    /// <summary>Deserializes a packet instance from <paramref name="reader"/>.</summary>
    static abstract bool TryRead(ref PacketReader reader, out TSelf packet);
}
