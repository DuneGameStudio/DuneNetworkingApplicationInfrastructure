namespace DuneNetworkingInfrastructure.Security;

/// <summary>
/// Zero-copy in-place payload cipher contract applied inside Layer 1's framed payload slice.
/// </summary>
/// <remarks>
/// Implementations must be safe against concurrent <see cref="IDisposable.Dispose"/> calls relative to
/// <see cref="TryEncryptInPlace"/> and <see cref="TryDecryptInPlace"/> (or callers must serialize them
/// externally). Once <see cref="IDisposable.Dispose"/> begins, subsequent encrypt/decrypt calls must return
/// <see langword="false"/> without throwing or reading zeroed key material.
/// </remarks>
public interface IPacketCipher : IDisposable
{
    /// <summary>Gets the extra trailing bytes appended during encryption (0 for stream/XOR, 16 for AES-GCM tag).</summary>
    int OverheadBytes { get; }

    /// <summary>
    /// Encrypts <c>buffer[0..plaintextLength)</c> in-place into <c>buffer[0..plaintextLength + OverheadBytes)</c>.
    /// Runs inside Layer 1's send lock strictly in TCP wire order.
    /// </summary>
    bool TryEncryptInPlace(Span<byte> buffer, int plaintextLength, out int ciphertextLength);

    /// <summary>
    /// Decrypts <paramref name="buffer"/> in-place on the I/O thread in strict TCP receive order.
    /// Must only advance any internal sequence counter when decryption succeeds.
    /// </summary>
    bool TryDecryptInPlace(Span<byte> buffer, out int plaintextLength);
}
