using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using System.Text;

namespace DuneNetworkingInfrastructure.Packets;

/// <summary>
/// Stack-only, zero-allocation little-endian span writer for packet serialization.
/// </summary>
public ref struct PacketWriter
{
    private readonly Span<byte> _buffer;
    private int _position;

    /// <summary>Initializes a writer over <paramref name="buffer"/>.</summary>
    public PacketWriter(Span<byte> buffer)
    {
        _buffer = buffer;
        _position = 0;
    }

    /// <summary>Gets the number of bytes written so far.</summary>
    public readonly int Position => _position;

    /// <summary>Gets the number of remaining writable bytes.</summary>
    public readonly int Remaining => _buffer.Length - _position;

    /// <summary>Gets the remaining unwritten slice of the destination buffer.</summary>
    public readonly Span<byte> RemainingSpan => _buffer.Slice(_position);

    /// <summary>Gets the slice of bytes written so far.</summary>
    public readonly ReadOnlySpan<byte> WrittenSpan => _buffer.Slice(0, _position);

    /// <summary>Computes the O(1) upper-bound wire byte count for a length-prefixed UTF-8 string.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static int GetMaxStringByteCount(string? value) =>
        value is null ? 2 : 2 + Encoding.UTF8.GetMaxByteCount(value.Length);

    /// <summary>Computes the exact wire byte count for a length-prefixed UTF-8 string.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static int GetExactStringByteCount(string? value) =>
        value is null ? 2 : 2 + Encoding.UTF8.GetByteCount(value);

    /// <summary>Advances the cursor after writing directly into <see cref="RemainingSpan"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryAdvance(int count)
    {
        if (count < 0 || count > Remaining)
        {
            return false;
        }

        _position += count;
        return true;
    }

    /// <summary>Writes a single byte.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryWriteByte(byte value)
    {
        if (Remaining < 1)
        {
            return false;
        }

        _buffer[_position++] = value;
        return true;
    }

    /// <summary>Writes a boolean as a single byte (0 or 1).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryWriteBool(bool value) => TryWriteByte(value ? (byte)1 : (byte)0);

    /// <summary>Writes a 16-bit little-endian signed integer.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryWriteInt16(short value)
    {
        if (Remaining < 2)
        {
            return false;
        }

        BinaryPrimitives.WriteInt16LittleEndian(_buffer.Slice(_position), value);
        _position += 2;
        return true;
    }

    /// <summary>Writes a 16-bit little-endian unsigned integer.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryWriteUInt16(ushort value)
    {
        if (Remaining < 2)
        {
            return false;
        }

        BinaryPrimitives.WriteUInt16LittleEndian(_buffer.Slice(_position), value);
        _position += 2;
        return true;
    }

    /// <summary>Writes a 32-bit little-endian signed integer.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryWriteInt32(int value)
    {
        if (Remaining < 4)
        {
            return false;
        }

        BinaryPrimitives.WriteInt32LittleEndian(_buffer.Slice(_position), value);
        _position += 4;
        return true;
    }

    /// <summary>Writes a 32-bit little-endian unsigned integer.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryWriteUInt32(uint value)
    {
        if (Remaining < 4)
        {
            return false;
        }

        BinaryPrimitives.WriteUInt32LittleEndian(_buffer.Slice(_position), value);
        _position += 4;
        return true;
    }

    /// <summary>Writes a 64-bit little-endian signed integer.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryWriteInt64(long value)
    {
        if (Remaining < 8)
        {
            return false;
        }

        BinaryPrimitives.WriteInt64LittleEndian(_buffer.Slice(_position), value);
        _position += 8;
        return true;
    }

    /// <summary>Writes a 64-bit little-endian unsigned integer.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryWriteUInt64(ulong value)
    {
        if (Remaining < 8)
        {
            return false;
        }

        BinaryPrimitives.WriteUInt64LittleEndian(_buffer.Slice(_position), value);
        _position += 8;
        return true;
    }

    /// <summary>Writes a 32-bit little-endian IEEE 754 floating-point number.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryWriteSingle(float value)
    {
        if (Remaining < 4)
        {
            return false;
        }

        BinaryPrimitives.WriteSingleLittleEndian(_buffer.Slice(_position), value);
        _position += 4;
        return true;
    }

    /// <summary>Writes a 64-bit little-endian IEEE 754 floating-point number.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryWriteDouble(double value)
    {
        if (Remaining < 8)
        {
            return false;
        }

        BinaryPrimitives.WriteDoubleLittleEndian(_buffer.Slice(_position), value);
        _position += 8;
        return true;
    }

    /// <summary>Writes a 16-byte <see cref="Guid"/> directly without heap allocation.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryWriteGuid(Guid value)
    {
        if (Remaining < 16)
        {
            return false;
        }

        value.TryWriteBytes(_buffer.Slice(_position, 16));
        _position += 16;
        return true;
    }

    /// <summary>Writes raw bytes without a length prefix.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryWriteRawBytes(ReadOnlySpan<byte> bytes)
    {
        if (Remaining < bytes.Length)
        {
            return false;
        }

        bytes.CopyTo(_buffer.Slice(_position));
        _position += bytes.Length;
        return true;
    }

    /// <summary>Writes a 2-byte little-endian length-prefixed byte span (up to 65,535 bytes).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryWriteBytes(ReadOnlySpan<byte> bytes)
    {
        if (bytes.Length > ushort.MaxValue || Remaining < 2 + bytes.Length)
        {
            return false;
        }

        BinaryPrimitives.WriteUInt16LittleEndian(_buffer.Slice(_position), (ushort)bytes.Length);
        bytes.CopyTo(_buffer.Slice(_position + 2));
        _position += 2 + bytes.Length;
        return true;
    }

    /// <summary>Writes a 2-byte little-endian length-prefixed UTF-8 span (up to 65,534 bytes).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryWriteUtf8(ReadOnlySpan<byte> utf8)
    {
        if (utf8.Length >= ushort.MaxValue || Remaining < 2 + utf8.Length)
        {
            return false;
        }

        BinaryPrimitives.WriteUInt16LittleEndian(_buffer.Slice(_position), (ushort)utf8.Length);
        utf8.CopyTo(_buffer.Slice(_position + 2));
        _position += 2 + utf8.Length;
        return true;
    }

    /// <summary>
    /// Writes a 2-byte little-endian length-prefixed UTF-8 string directly into the destination buffer
    /// (<c>0xFFFF</c> encodes <see langword="null"/>; strings exceeding 65,534 UTF-8 bytes return <see langword="false"/>).
    /// </summary>
    public bool TryWriteString(string? value)
    {
        if (Remaining < 2)
        {
            return false;
        }

        if (value is null)
        {
            BinaryPrimitives.WriteUInt16LittleEndian(_buffer.Slice(_position), ushort.MaxValue);
            _position += 2;
            return true;
        }

        if (value.Length == 0)
        {
            BinaryPrimitives.WriteUInt16LittleEndian(_buffer.Slice(_position), 0);
            _position += 2;
            return true;
        }

        if (!Encoding.UTF8.TryGetBytes(value, _buffer.Slice(_position + 2), out int bytesWritten) ||
            bytesWritten >= ushort.MaxValue)
        {
            return false;
        }

        BinaryPrimitives.WriteUInt16LittleEndian(_buffer.Slice(_position), (ushort)bytesWritten);
        _position += 2 + bytesWritten;
        return true;
    }
}
