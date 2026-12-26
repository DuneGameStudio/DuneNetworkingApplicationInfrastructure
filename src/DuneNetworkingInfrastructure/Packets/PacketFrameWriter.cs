using System.Buffers.Binary;
using DuneNetworkingUDP;
using DuneNetworkingInfrastructure.Security;

namespace DuneNetworkingInfrastructure.Packets;

internal ref struct PacketFrameWriter<TPacket> : IUdpFrameWriter
    where TPacket : IPacketData<TPacket>
{
    private readonly TPacket _packet;
    private readonly IPacketCipher? _cipher;
    private readonly UdpDeliveryMode _deliveryMode;

    internal PacketFrameWriter(in TPacket packet, IPacketCipher? cipher, UdpDeliveryMode deliveryMode)
    {
        _packet = packet;
        _cipher = cipher;
        _deliveryMode = deliveryMode;
    }

    internal bool SerializeFailed { get; private set; }

    internal bool EncryptFailed { get; private set; }

    public int Write(scoped Span<byte> destination)
    {
        int overhead = _cipher?.OverheadBytes ?? 0;
        if (destination.Length < 2 + overhead)
        {
            SerializeFailed = true;
            return -1;
        }

        BinaryPrimitives.WriteUInt16LittleEndian(destination, TPacket.PacketId);
        var writer = new PacketWriter(destination.Slice(2, destination.Length - 2 - overhead));
        if (!_packet.TryWrite(ref writer))
        {
            SerializeFailed = true;
            return -1;
        }

        int plainLen = 2 + writer.Position;
        if (_cipher is null)
        {
            return plainLen;
        }

        if (!_cipher.TryEncryptInPlace(destination.Slice(0, plainLen + overhead), plainLen, _deliveryMode, out int cipherLen))
        {
            EncryptFailed = true;
            return -1;
        }

        return cipherLen;
    }
}
