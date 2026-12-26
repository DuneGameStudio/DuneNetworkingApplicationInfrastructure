using System.Buffers.Binary;
using DuneNetworkingUDP;
using DuneNetworkingInfrastructure.Packets;
using DuneNetworkingInfrastructure.Security;

namespace DuneNetworkingInfrastructure.Correlation;

internal ref struct CorrelatedFrameWriter<TPacket> : IUdpFrameWriter
    where TPacket : ICorrelatedPacketData<TPacket>
{
    private readonly TPacket _packet;
    private readonly int _wireCorrelationId;
    private readonly IPacketCipher? _activeCipher;
    private readonly UdpDeliveryMode _deliveryMode;

    internal CorrelatedFrameWriter(
        in TPacket packet,
        int wireCorrelationId,
        IPacketCipher? activeCipher,
        UdpDeliveryMode deliveryMode)
    {
        _packet = packet;
        _wireCorrelationId = wireCorrelationId;
        _activeCipher = activeCipher;
        _deliveryMode = deliveryMode;
    }

    internal bool SerializeFailed { get; private set; }

    internal bool EncryptFailed { get; private set; }

    public int Write(scoped Span<byte> destination)
    {
        int overhead = _activeCipher?.OverheadBytes ?? 0;
        if (destination.Length < 6 + overhead)
        {
            SerializeFailed = true;
            return -1;
        }

        BinaryPrimitives.WriteUInt16LittleEndian(destination, TPacket.PacketId);
        BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(2), _wireCorrelationId);

        var writer = new PacketWriter(destination.Slice(6, destination.Length - 6 - overhead));
        if (!_packet.TryWrite(ref writer))
        {
            SerializeFailed = true;
            return -1;
        }

        int plainLen = 6 + writer.Position;
        if (_activeCipher is null)
        {
            return plainLen;
        }

        if (!_activeCipher.TryEncryptInPlace(destination.Slice(0, plainLen + overhead), plainLen, _deliveryMode, out int cipherLen))
        {
            EncryptFailed = true;
            return -1;
        }

        return cipherLen;
    }
}
