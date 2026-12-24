using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using System.Text;

namespace DuneNetworkingInfrastructure.Packets;

/// <summary>
/// Stack-only, zero-allocation little-endian span reader for packet deserialization.
/// </summary>
public ref struct PacketReader
{
    private readonly ReadOnlySpan<byte> _buffer;
    private int _position;

    /// <summary>Initializes a reader over <paramref name="buffer"/>.</summary>
    public PacketReader(ReadOnlySpan<byte> buffer)
    {
        _buffer = buffer;
        _position = 0;
    }

    /// <summary>Gets the number of bytes read so far.</summary>
    public readonly int Position => _position;

    /// <summary>Gets the number of unread bytes remaining.</summary>
    public readonly int Remaining => _buffer.Length - _position;

    /// <summary>Gets the remaining unread slice.</summary>
    public readonly ReadOnlySpan<byte> RemainingSpan => _buffer.Slice(_position);

    /// <summary>Advances the read cursor by <paramref name="count"/> bytes.</summary>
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

    /// <summary>Reads a single byte.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryReadByte(out byte value)
    {
        if (Remaining < 1)
        {
            value = 0;
            return false;
        }

        value = _buffer[_position++];
        return true;
    }

    /// <summary>Reads a boolean encoded as a single byte (0 = false, non-zero = true).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryReadBool(out bool value)
    {
        if (!TryReadByte(out byte b))
        {
            value = false;
            return false;
        }

        value = b != 0;
        return true;
    }

    /// <summary>Reads a 16-bit little-endian signed integer.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryReadInt16(out short value)
    {
        if (Remaining < 2)
        {
            value = 0;
            return false;
        }

        value = BinaryPrimitives.ReadInt16LittleEndian(_buffer.Slice(_position));
        _position += 2;
        return true;
    }

    /// <summary>Reads a 16-bit little-endian unsigned integer.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryReadUInt16(out ushort value)
    {
        if (Remaining < 2)
        {
            value = 0;
            return false;
        }

        value = BinaryPrimitives.ReadUInt16LittleEndian(_buffer.Slice(_position));
        _position += 2;
        return true;
    }

    /// <summary>Reads a 32-bit little-endian signed integer.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryReadInt32(out int value)
    {
        if (Remaining < 4)
        {
            value = 0;
            return false;
        }

        value = BinaryPrimitives.ReadInt32LittleEndian(_buffer.Slice(_position));
        _position += 4;
        return true;
    }

    /// <summary>Reads a 32-bit little-endian unsigned integer.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryReadUInt32(out uint value)
    {
        if (Remaining < 4)
        {
            value = 0;
            return false;
        }

        value = BinaryPrimitives.ReadUInt32LittleEndian(_buffer.Slice(_position));
        _position += 4;
        return true;
    }

    /// <summary>Reads a 64-bit little-endian signed integer.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryReadInt64(out long value)
    {
        if (Remaining < 8)
        {
            value = 0;
            return false;
        }

        value = BinaryPrimitives.ReadInt64LittleEndian(_buffer.Slice(_position));
        _position += 8;
        return true;
    }

    /// <summary>Reads a 64-bit little-endian unsigned integer.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryReadUInt64(out ulong value)
    {
        if (Remaining < 8)
        {
            value = 0;
            return false;
        }

        value = BinaryPrimitives.ReadUInt64LittleEndian(_buffer.Slice(_position));
        _position += 8;
        return true;
    }

    /// <summary>Reads a 32-bit little-endian IEEE 754 floating-point number.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryReadSingle(out float value)
    {
        if (Remaining < 4)
        {
            value = 0;
            return false;
        }

        value = BinaryPrimitives.ReadSingleLittleEndian(_buffer.Slice(_position));
        _position += 4;
        return true;
    }

    /// <summary>Reads a 64-bit little-endian IEEE 754 floating-point number.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryReadDouble(out double value)
    {
        if (Remaining < 8)
        {
            value = 0;
            return false;
        }

        value = BinaryPrimitives.ReadDoubleLittleEndian(_buffer.Slice(_position));
        _position += 8;
        return true;
    }

    /// <summary>Reads a 16-byte <see cref="Guid"/> without heap allocation.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryReadGuid(out Guid value)
    {
        if (Remaining < 16)
        {
            value = Guid.Empty;
            return false;
        }

        value = new Guid(_buffer.Slice(_position, 16));
        _position += 16;
        return true;
    }

    /// <summary>Slices <paramref name="count"/> raw bytes directly from the underlying receive buffer.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryReadRawBytes(int count, out ReadOnlySpan<byte> slice)
    {
        if (count < 0 || Remaining < count)
        {
            slice = ReadOnlySpan<byte>.Empty;
            return false;
        }

        slice = _buffer.Slice(_position, count);
        _position += count;
        return true;
    }

    /// <summary>Reads a 2-byte length-prefixed byte slice directly from the receive buffer with zero allocations.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryReadBytesSpan(out ReadOnlySpan<byte> slice)
    {
        if (Remaining < 2)
        {
            slice = ReadOnlySpan<byte>.Empty;
            return false;
        }

        int len = BinaryPrimitives.ReadUInt16LittleEndian(_buffer.Slice(_position));
        if (Remaining < 2 + len)
        {
            slice = ReadOnlySpan<byte>.Empty;
            return false;
        }

        slice = _buffer.Slice(_position + 2, len);
        _position += 2 + len;
        return true;
    }

    /// <summary>
    /// Reads a non-null 2-byte length-prefixed UTF-8 byte slice directly from the receive buffer with zero allocations.
    /// Returns <see langword="false"/> if the null sentinel (<c>0xFFFF</c>) or truncation is encountered.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryReadUtf8Span(out ReadOnlySpan<byte> utf8)
    {
        if (Remaining < 2)
        {
            utf8 = ReadOnlySpan<byte>.Empty;
            return false;
        }

        int len = BinaryPrimitives.ReadUInt16LittleEndian(_buffer.Slice(_position));
        if (len == ushort.MaxValue || Remaining < 2 + len)
        {
            utf8 = ReadOnlySpan<byte>.Empty;
            return false;
        }

        utf8 = _buffer.Slice(_position + 2, len);
        _position += 2 + len;
        return true;
    }

    /// <summary>Reads a 2-byte length-prefixed UTF-8 string (<c>0xFFFF</c> decodes to <see langword="null"/>).</summary>
    public bool TryReadString(out string? value)
    {
        if (Remaining < 2)
        {
            value = null;
            return false;
        }

        int len = BinaryPrimitives.ReadUInt16LittleEndian(_buffer.Slice(_position));
        if (len == ushort.MaxValue)
        {
            _position += 2;
            value = null;
            return true;
        }

        if (Remaining < 2 + len)
        {
            value = null;
            return false;
        }

        value = len == 0 ? string.Empty : Encoding.UTF8.GetString(_buffer.Slice(_position + 2, len));
        _position += 2 + len;
        return true;
    }
}
