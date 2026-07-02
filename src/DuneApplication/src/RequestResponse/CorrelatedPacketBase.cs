using System;
using DunePresentation.Packet.Interfaces;
using DuneTransport.BufferManager;
using DuneTransport.BufferManager.Interface;

namespace DuneApplication.RequestResponse
{
    /// <summary>
    /// Base class for correlated request/response packets.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Provides serialization helpers for correlation IDs and implements the basic
    /// packet lifecycle. Derive from this and implement <see cref="PacketId"/>,
    /// <see cref="WriteFieldsToBuffer"/>, and <see cref="ReadFieldsFromBuffer"/>.
    /// </para>
    /// </remarks>
    public abstract class CorrelatedPacketBase : IPacket
    {
        private Segment _segment;
        private int _packetSize;

        /// <inheritdoc />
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

        /// <summary>Gets the packet type identifier.</summary>
        public abstract ushort PacketId { get; }

        /// <summary>Gets or sets the correlation ID for request/response matching.</summary>
        public Guid CorrelationId { get; set; }

        /// <summary>Serializes packet fields to the given buffer.</summary>
        /// <param name="buffer">The destination buffer.</param>
        /// <param name="bytesWritten">The number of bytes written.</param>
        public abstract void WriteFieldsToBuffer(Span<byte> buffer, out int bytesWritten);

        /// <summary>Deserializes packet fields from the given buffer.</summary>
        /// <param name="buffer">The source buffer.</param>
        /// <param name="length">The number of valid bytes.</param>
        /// <returns>True if deserialization succeeded; otherwise false.</returns>
        public abstract bool ReadFieldsFromBuffer(ReadOnlySpan<byte> buffer, int length);

        /// <summary>Writes the correlation ID as a 16-byte GUID to the buffer.</summary>
        /// <param name="buffer">The destination buffer (must be at least 16 bytes).</param>
        /// <param name="bytesWritten">The number of bytes written (always 16 on success).</param>
        /// <returns>True if the ID was written; otherwise false if the buffer is too small.</returns>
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

        /// <summary>Reads a correlation ID from the buffer.</summary>
        /// <param name="buffer">The source buffer (must be at least 16 bytes).</param>
        /// <param name="correlationId">The read correlation ID.</param>
        /// <returns>True if the ID was read; otherwise false if the buffer is too small.</returns>
        public bool TryReadCorrelationId(ReadOnlySpan<byte> buffer, out Guid correlationId)
        {
            if (buffer.Length < 16)
            {
                correlationId = default;
                return false;
            }
            correlationId = new Guid(buffer[..16]);
            return true;
        }
    }
}