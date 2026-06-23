using System;
using DunePresentation.Packet.Interfaces;
using DuneTransport.BufferManager;
using DuneTransport.BufferManager.Interface;

namespace DuneApplication.RequestResponse
{
    public abstract class CorrelatedPacketBase : IPacket
    {
        private Segment _segment;
        private int _packetSize;

        public Segment segment
        {
            get => _segment;
            set => _segment = value;
        }

        int ISegmentManager.PacketSize
        {
            get => _packetSize;
            set => _packetSize = value;
        }

        public abstract ushort PacketId { get; }
        public Guid CorrelationId { get; set; }

        public abstract void WriteFieldsToBuffer(Span<byte> buffer, out int bytesWritten);
        public abstract bool ReadFieldsFromBuffer(ReadOnlySpan<byte> buffer, int length);

        public bool TryWriteCorrelationId(Span<byte> buffer, out int bytesWritten)
        {
            if (buffer.Length < 16)
            {
                bytesWritten = 0;
                return false;
            }
            var bytes = CorrelationId.ToByteArray();
            bytes.AsSpan().CopyTo(buffer);
            bytesWritten = 16;
            return true;
        }

        public bool TryReadCorrelationId(ReadOnlySpan<byte> buffer, out Guid correlationId)
        {
            if (buffer.Length < 16)
            {
                correlationId = default;
                return false;
            }
            correlationId = new Guid(buffer);
            return true;
        }
    }
}