using System.Security.Cryptography;

namespace DuneNetworkingInfrastructure.Security;

/// <summary>
/// Zero-overhead symmetric XOR cipher for lightweight testing and baseline comparison.
/// Not intended for production confidentiality or integrity protection.
/// </summary>
public sealed class XorPacketCipher : IPacketCipher
{
    private readonly Lock _lock = new();
    private readonly byte[] _key;
    private int _disposed;

    /// <summary>Initializes a new <see cref="XorPacketCipher"/> with a non-empty repeating key.</summary>
    public XorPacketCipher(ReadOnlySpan<byte> key)
    {
        if (key.IsEmpty)
        {
            throw new ArgumentException("XOR key cannot be empty.", nameof(key));
        }

        _key = key.ToArray();
    }

    /// <inheritdoc />
    public int OverheadBytes => 0;

    /// <inheritdoc />
    public bool TryEncryptInPlace(Span<byte> buffer, int plaintextLength, out int ciphertextLength)
    {
        if (plaintextLength < 0 || buffer.Length < plaintextLength)
        {
            ciphertextLength = 0;
            return false;
        }

        using (_lock.EnterScope())
        {
            if (_disposed != 0)
            {
                ciphertextLength = 0;
                return false;
            }

            ApplyXor(buffer.Slice(0, plaintextLength));
        }

        ciphertextLength = plaintextLength;
        return true;
    }

    /// <inheritdoc />
    public bool TryDecryptInPlace(Span<byte> buffer, out int plaintextLength)
    {
        using (_lock.EnterScope())
        {
            if (_disposed != 0)
            {
                plaintextLength = 0;
                return false;
            }

            ApplyXor(buffer);
        }

        plaintextLength = buffer.Length;
        return true;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        using (_lock.EnterScope())
        {
            if (_disposed != 0)
            {
                return;
            }

            _disposed = 1;
            CryptographicOperations.ZeroMemory(_key);
        }
    }

    private void ApplyXor(Span<byte> data)
    {
        byte[] key = _key;
        int keyLen = key.Length;
        for (int i = 0; i < data.Length; i++)
        {
            data[i] ^= key[i % keyLen];
        }
    }
}
