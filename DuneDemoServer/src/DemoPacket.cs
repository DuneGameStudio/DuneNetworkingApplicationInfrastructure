using System;
using System.Text;
using DunePresentation.Packet.Interfaces;
using DuneTransport.BufferManager;

namespace DuneDemoServer
{
    /// <summary>Simple ping request — sends a text payload, expects PongResponse.</summary>
    public class PingRequest : IPacket
    {
        private Segment _segment;
        private int _packetSize;

        public Segment segment { get => _segment; set => _segment = value; }
        public int PacketSize { get => _packetSize; set => _packetSize = value; }
        public ushort PacketId => 0x0001;

        public string Text { get; set; } = "";

        public void WriteFieldsToBuffer(Span<byte> buffer, out int bytesWritten)
        {
            var bytes = Encoding.UTF8.GetBytes(Text);
            if (bytes.Length > buffer.Length)
            {
                bytesWritten = 0;
                return;
            }
            bytes.CopyTo(buffer);
            bytesWritten = bytes.Length;
        }

        public bool ReadFieldsFromBuffer(ReadOnlySpan<byte> buffer, int length)
        {
            Text = Encoding.UTF8.GetString(buffer.Slice(0, length));
            return true;
        }
    }

    /// <summary>Pong response — echo of the ping text.</summary>
    public class PongResponse : IPacket
    {
        private Segment _segment;
        private int _packetSize;

        public Segment segment { get => _segment; set => _segment = value; }
        public int PacketSize { get => _packetSize; set => _packetSize = value; }
        public ushort PacketId => 0x0002;

        public string Text { get; set; } = "";

        public void WriteFieldsToBuffer(Span<byte> buffer, out int bytesWritten)
        {
            var bytes = Encoding.UTF8.GetBytes(Text);
            if (bytes.Length > buffer.Length)
            {
                bytesWritten = 0;
                return;
            }
            bytes.CopyTo(buffer);
            bytesWritten = bytes.Length;
        }

        public bool ReadFieldsFromBuffer(ReadOnlySpan<byte> buffer, int length)
        {
            Text = Encoding.UTF8.GetString(buffer.Slice(0, length));
            return true;
        }
    }
}