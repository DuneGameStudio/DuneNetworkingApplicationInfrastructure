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

        public int CorrelationId { get; set; }

        public abstract void WriteFieldsToBuffer(Span<byte> buffer, out int bytesWritten);

        public abstract bool ReadFieldsFromBuffer(ReadOnlySpan<byte> buffer, int length);

        public bool TryWriteCorrelationId(Span<byte> buffer, out int bytesWritten)
        {
            if (buffer.Length < 4)
            {
                bytesWritten = 0;
                return false;
            }
            int id = CorrelationId;
            buffer[0] = (byte)(id);
            buffer[1] = (byte)(id >> 8);
            buffer[2] = (byte)(id >> 16);
            buffer[3] = (byte)(id >> 24);
            bytesWritten = 4;
            return true;
        }

        public bool TryReadCorrelationId(ReadOnlySpan<byte> buffer, out int correlationId)
        {
            if (buffer.Length < 4)
            {
                correlationId = 0;
                return false;
            }
            correlationId = buffer[0] | (buffer[1] << 8) | (buffer[2] << 16) | (buffer[3] << 24);
            return true;
        }
    }
}