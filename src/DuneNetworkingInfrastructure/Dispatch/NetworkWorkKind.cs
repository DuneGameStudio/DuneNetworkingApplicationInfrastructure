namespace DuneNetworkingInfrastructure.Dispatch;

/// <summary>Kind of event encapsulated inside a <see cref="NetworkWorkItem{TApp}"/>.</summary>
public enum NetworkWorkKind : byte
{
    /// <summary>Peer connected and is ready for application lifecycle setup.</summary>
    Connected = 1,

    /// <summary>Complete, decrypted, registered packet ready for deserialization and execution.</summary>
    Packet = 2,

    /// <summary>Peer disconnected after all previously enqueued packets for that peer.</summary>
    Disconnected = 3,

    /// <summary>Single frame carrying multiple ordered sub-packets unpacked on the execution thread.</summary>
    PacketBatch = 4,
}
