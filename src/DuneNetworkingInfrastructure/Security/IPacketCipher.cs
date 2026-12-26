using DuneNetworkingUDP;

namespace DuneNetworkingInfrastructure.Security;

/// <summary>
/// Zero-copy in-place payload cipher contract applied inside Layer 1's framed UDP datagram payload slice.
/// </summary>
public interface IPacketCipher : IDisposable
{
    /// <summary>Gets the extra trailing bytes appended during encryption (0 for stream/XOR, 16 for <see cref="AesGcmPacketCipher"/>, 24 for <see cref="DatagramAesGcmPacketCipher"/>).</summary>
    int OverheadBytes { get; }

    /// <summary>
    /// Encrypts <c>buffer[0..plaintextLength)</c> in-place into <c>buffer[0..plaintextLength + OverheadBytes)</c>.
    /// For multi-lane datagram ciphers, forwards to the cipher's default delivery mode lane (<see cref="UdpDeliveryMode.UnreliableSequenced"/>).
    /// </summary>
    bool TryEncryptInPlace(Span<byte> buffer, int plaintextLength, out int ciphertextLength);

    /// <summary>
    /// Decrypts <paramref name="buffer"/> in-place.
    /// Must only advance any internal sequence or replay state when decryption succeeds.
    /// For multi-lane datagram ciphers, forwards to the cipher's default delivery mode lane (<see cref="UdpDeliveryMode.UnreliableSequenced"/>).
    /// </summary>
    bool TryDecryptInPlace(Span<byte> buffer, out int plaintextLength);

    /// <summary>
    /// Encrypts <c>buffer[0..plaintextLength)</c> in-place for the specified <paramref name="mode"/> lane.
    /// Default implementation delegates to <see cref="TryEncryptInPlace(Span{byte}, int, out int)"/>.
    /// </summary>
    bool TryEncryptInPlace(Span<byte> buffer, int plaintextLength, UdpDeliveryMode mode, out int ciphertextLength) =>
        TryEncryptInPlace(buffer, plaintextLength, out ciphertextLength);

    /// <summary>
    /// Decrypts <paramref name="buffer"/> in-place for the specified <paramref name="mode"/> lane.
    /// Must only advance any internal sequence or replay state when decryption succeeds.
    /// Default implementation delegates to <see cref="TryDecryptInPlace(Span{byte}, out int)"/>.
    /// </summary>
    bool TryDecryptInPlace(Span<byte> buffer, UdpDeliveryMode mode, out int plaintextLength) =>
        TryDecryptInPlace(buffer, out plaintextLength);
}
