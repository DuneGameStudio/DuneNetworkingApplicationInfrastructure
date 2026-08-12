using System;
using DuneApplication.RequestResponse;
using Xunit;

namespace DuneApplication.Tests.RequestResponse
{
    public class CorrelatedPacketBaseTests
    {
        private class TestCorrelatedPacket : CorrelatedPacketBase
        {
            public override ushort PacketId => 0x0100;

            public override void WriteFieldsToBuffer(System.Span<byte> buffer, out int bytesWritten)
            {
                bytesWritten = 0;
            }

            public override bool ReadFieldsFromBuffer(System.ReadOnlySpan<byte> buffer, int length)
            {
                return true;
            }
        }

        [Fact]
        public void TryWriteCorrelationId_TooSmall()
        {
            // Arrange
            var packet = new TestCorrelatedPacket();
            packet.CorrelationId = 42;
            var buffer = new byte[3];

            // Act
            bool result = packet.TryWriteCorrelationId(buffer, out int bytesWritten);

            // Assert
            Assert.False(result);
            Assert.Equal(0, bytesWritten);
        }

        [Fact]
        public void TryWriteCorrelationId_Success()
        {
            // Arrange
            var packet = new TestCorrelatedPacket();
            packet.CorrelationId = 0x04030201;
            var buffer = new byte[8];

            // Act
            bool result = packet.TryWriteCorrelationId(buffer, out int bytesWritten);

            // Assert
            Assert.True(result);
            Assert.Equal(4, bytesWritten);
            Assert.Equal((byte)0x01, buffer[0]);
            Assert.Equal((byte)0x02, buffer[1]);
            Assert.Equal((byte)0x03, buffer[2]);
            Assert.Equal((byte)0x04, buffer[3]);
        }

        [Fact]
        public void TryReadCorrelationId_TooSmall()
        {
            // Arrange
            var packet = new TestCorrelatedPacket();
            var buffer = new byte[3];

            // Act
            bool result = packet.TryReadCorrelationId(buffer, out int correlationId);

            // Assert
            Assert.False(result);
            Assert.Equal(0, correlationId);
        }

        [Fact]
        public void TryReadCorrelationId_Success()
        {
            // Arrange
            var packet = new TestCorrelatedPacket();
            var buffer = new byte[8];
            buffer[0] = 0x01;
            buffer[1] = 0x02;
            buffer[2] = 0x03;
            buffer[3] = 0x04;

            // Act
            bool result = packet.TryReadCorrelationId(buffer, out int correlationId);

            // Assert
            Assert.True(result);
            Assert.Equal(0x04030201, correlationId);
        }

        [Fact]
        public void TryReadCorrelationId_RoundTrip()
        {
            // Arrange
            var packet = new TestCorrelatedPacket();
            int expectedId = 12345;
            packet.CorrelationId = expectedId;
            var buffer = new byte[8];

            // Act
            packet.TryWriteCorrelationId(buffer, out _);
            packet.TryReadCorrelationId(buffer, out int readId);

            // Assert
            Assert.Equal(expectedId, readId);
        }
    }
}
