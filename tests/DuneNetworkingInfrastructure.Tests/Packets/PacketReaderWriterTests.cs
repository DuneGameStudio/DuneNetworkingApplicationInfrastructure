using System.Text;
using DuneNetworkingInfrastructure.Packets;

namespace DuneNetworkingInfrastructure.Tests.Packets;

public sealed class PacketReaderWriterTests
{
    [Fact]
    public void PrimitivesStringsAndSlices_RoundTripCleanly()
    {
        byte[] buffer = new byte[512];
        var writer = new PacketWriter(buffer);

        var expectedGuid = Guid.NewGuid();
        byte[] rawBytes = [1, 2, 3, 4, 5];
        byte[] prefixedBytes = [0xAA, 0xBB, 0xCC];
        ReadOnlySpan<byte> utf8Token = "dune-token-🚀"u8;

        Assert.True(writer.TryWriteByte(0x7F));
        Assert.True(writer.TryWriteBool(true));
        Assert.True(writer.TryWriteBool(false));
        Assert.True(writer.TryWriteInt16(-12_345));
        Assert.True(writer.TryWriteUInt16(54_321));
        Assert.True(writer.TryWriteInt32(-1_234_567_890));
        Assert.True(writer.TryWriteUInt32(3_234_567_890u));
        Assert.True(writer.TryWriteInt64(-9_000_000_000_000L));
        Assert.True(writer.TryWriteUInt64(18_000_000_000_000UL));
        Assert.True(writer.TryWriteSingle(3.14159f));
        Assert.True(writer.TryWriteDouble(2.718281828459045));
        Assert.True(writer.TryWriteGuid(expectedGuid));
        Assert.True(writer.TryWriteRawBytes(rawBytes));
        Assert.True(writer.TryWriteBytes(prefixedBytes));
        Assert.True(writer.TryWriteUtf8(utf8Token));
        Assert.True(writer.TryWriteString(null));
        Assert.True(writer.TryWriteString(string.Empty));
        Assert.True(writer.TryWriteString("Hello Dune 🌍🔥"));

        var reader = new PacketReader(writer.WrittenSpan);

        Assert.True(reader.TryReadByte(out byte b));
        Assert.Equal(0x7F, b);
        Assert.True(reader.TryReadBool(out bool bTrue));
        Assert.True(bTrue);
        Assert.True(reader.TryReadBool(out bool bFalse));
        Assert.False(bFalse);
        Assert.True(reader.TryReadInt16(out short i16));
        Assert.Equal(-12_345, i16);
        Assert.True(reader.TryReadUInt16(out ushort u16));
        Assert.Equal(54_321, u16);
        Assert.True(reader.TryReadInt32(out int i32));
        Assert.Equal(-1_234_567_890, i32);
        Assert.True(reader.TryReadUInt32(out uint u32));
        Assert.Equal(3_234_567_890u, u32);
        Assert.True(reader.TryReadInt64(out long i64));
        Assert.Equal(-9_000_000_000_000L, i64);
        Assert.True(reader.TryReadUInt64(out ulong u64));
        Assert.Equal(18_000_000_000_000UL, u64);
        Assert.True(reader.TryReadSingle(out float f32));
        Assert.Equal(3.14159f, f32);
        Assert.True(reader.TryReadDouble(out double f64));
        Assert.Equal(2.718281828459045, f64);
        Assert.True(reader.TryReadGuid(out Guid guid));
        Assert.Equal(expectedGuid, guid);
        Assert.True(reader.TryReadRawBytes(5, out ReadOnlySpan<byte> readRaw));
        Assert.True(readRaw.SequenceEqual(rawBytes));
        Assert.True(reader.TryReadBytesSpan(out ReadOnlySpan<byte> readPrefixed));
        Assert.True(readPrefixed.SequenceEqual(prefixedBytes));
        Assert.True(reader.TryReadUtf8Span(out ReadOnlySpan<byte> readUtf8));
        Assert.True(readUtf8.SequenceEqual(utf8Token));
        Assert.True(reader.TryReadString(out string? nullStr));
        Assert.Null(nullStr);
        Assert.True(reader.TryReadString(out string? emptyStr));
        Assert.Equal(string.Empty, emptyStr);
        Assert.True(reader.TryReadString(out string? emojiStr));
        Assert.Equal("Hello Dune 🌍🔥", emojiStr);
        Assert.Equal(0, reader.Remaining);
    }

    [Fact]
    public void TruncationAndOversizedStrings_FailCleanlyWithoutThrowing()
    {
        Span<byte> tiny = stackalloc byte[3];
        var writer = new PacketWriter(tiny);
        Assert.False(writer.TryWriteInt32(42));
        Assert.Equal(0, writer.Position);
        Assert.False(writer.TryWriteString("abcd"));
        Assert.Equal(0, writer.Position);

        // String >= 0xFFFF UTF-8 bytes must return false cleanly (never truncate length to ushort).
        byte[] hugeBuf = new byte[70_000];
        var hugeWriter = new PacketWriter(hugeBuf);
        string tooLong = new('A', 65_535);
        Assert.False(hugeWriter.TryWriteString(tooLong));
        Assert.Equal(0, hugeWriter.Position);

        // Truncated reader returns false without throwing.
        var reader = new PacketReader(new byte[] { 10, 0, 1, 2 });
        Assert.False(reader.TryReadString(out _));
        Assert.False(reader.TryReadBytesSpan(out _));
        Assert.False(reader.TryReadUtf8Span(out _));

        // Null sentinel 0xFFFF returns true+null for TryReadString, false for TryReadUtf8Span.
        var nullReader = new PacketReader(new byte[] { 0xFF, 0xFF });
        Assert.False(nullReader.TryReadUtf8Span(out _));
        Assert.True(nullReader.TryReadString(out string? s));
        Assert.Null(s);
    }

    [Fact]
    public void ZeroAllocSliceReads_AllocateZeroBytes()
    {
        byte[] buf = new byte[64];
        var w = new PacketWriter(buf);
        Assert.True(w.TryWriteInt64(999));
        Assert.True(w.TryWriteUtf8("session-token-123"u8));
        ReadOnlySpan<byte> wire = w.WrittenSpan;

        long sum = 0;
        for (int i = 0; i < 16; i++)
        {
            var r = new PacketReader(wire);
            r.TryReadInt64(out long v);
            r.TryReadUtf8Span(out ReadOnlySpan<byte> tok);
            sum += v + tok.Length;
        }

        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 10_000; i++)
        {
            var r = new PacketReader(wire);
            r.TryReadInt64(out long v);
            r.TryReadUtf8Span(out ReadOnlySpan<byte> tok);
            sum += v + tok.Length;
        }

        long after = GC.GetAllocatedBytesForCurrentThread();
        Assert.True(sum > 0);
        Assert.Equal(0, after - before);
    }

    [Fact]
    public void StringByteCountHelpers_MatchUtf8Encoding()
    {
        Assert.Equal(2, PacketWriter.GetMaxStringByteCount(null));
        Assert.Equal(2, PacketWriter.GetExactStringByteCount(null));
        Assert.Equal(2 + Encoding.UTF8.GetMaxByteCount(10), PacketWriter.GetMaxStringByteCount("0123456789"));
        Assert.Equal(2 + 10, PacketWriter.GetExactStringByteCount("0123456789"));
    }
}
