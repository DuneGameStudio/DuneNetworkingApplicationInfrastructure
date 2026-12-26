namespace DuneNetworkingInfrastructure;

/// <summary>Reason why an inbound or outbound packet was dropped.</summary>
public enum PacketDropReason : byte
{
    /// <summary>Inbound payload failed cipher authentication or decryption.</summary>
    DecryptFailed = 1,

    /// <summary>Inbound frame was shorter than the minimum packet or correlated envelope header.</summary>
    MalformedEnvelope = 2,

    /// <summary>Inbound packet ID was not registered in the packet registry.</summary>
    UnknownPacketId = 3,

    /// <summary>The configured <c>IPacketDispatcher</c> rejected the incoming work item.</summary>
    DispatcherRejected = 4,

    /// <summary>Packet <c>TryRead</c> returned <see langword="false"/>.</summary>
    DeserializeFailed = 5,

    /// <summary>Inbound correlated reply did not match any pending request.</summary>
    UnmatchedCorrelation = 6,

    /// <summary>Packet <c>TryWrite</c> returned <see langword="false"/> or wrote out-of-range length.</summary>
    SerializeFailed = 7,

    /// <summary>Outbound cipher <c>TryEncryptInPlace</c> returned <see langword="false"/>.</summary>
    EncryptFailed = 8,

    /// <summary>Outbound transport buffer lacked contiguous space for the packet.</summary>
    SendBufferFull = 9,

    /// <summary>Target peer connection was already closed or flushing.</summary>
    PeerClosed = 10,

    /// <summary>Inbound datagram was dropped by the transport because the pooled datagram slab was exhausted.</summary>
    TransportPoolExhausted = 11,
}
