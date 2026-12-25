using System.Security.Cryptography;
using DuneNetworkingInfrastructure.Security;

namespace DuneNetworkingInfrastructure.Tests.Security;

public sealed class AesGcmPacketCipherTests
{
    [Theory]
    [InlineData(2)]
    [InlineData(15)]
    [InlineData(16)]
    [InlineData(64)]
    [InlineData(1_024)]
    [InlineData(65_000)]
    public void InPlaceAliasing_EncryptAndDecryptBothDirections_RoundTripsExactBytes(int payloadLength)
    {
        byte[] key = RandomNumberGenerator.GetBytes(32);
        byte[] salt = RandomNumberGenerator.GetBytes(12);

        using var clientCipher = new AesGcmPacketCipher(key, salt, CipherEndpointRole.Client);
        using var serverCipher = new AesGcmPacketCipher(key, salt, CipherEndpointRole.Server);

        byte[] original = RandomNumberGenerator.GetBytes(payloadLength);
        byte[] buffer = new byte[payloadLength + clientCipher.OverheadBytes];

        // Client -> Server strictly in-place
        original.CopyTo(buffer, 0);
        Assert.True(clientCipher.TryEncryptInPlace(buffer, payloadLength, out int cLen));
        Assert.Equal(payloadLength + AesGcmPacketCipher.TagSizeBytes, cLen);
        Assert.True(serverCipher.TryDecryptInPlace(buffer.AsSpan(0, cLen), out int pLen));
        Assert.Equal(payloadLength, pLen);
        Assert.True(buffer.AsSpan(0, pLen).SequenceEqual(original));

        // Server -> Client strictly in-place
        original.CopyTo(buffer, 0);
        Assert.True(serverCipher.TryEncryptInPlace(buffer, payloadLength, out cLen));
        Assert.True(clientCipher.TryDecryptInPlace(buffer.AsSpan(0, cLen), out pLen));
        Assert.Equal(payloadLength, pLen);
        Assert.True(buffer.AsSpan(0, pLen).SequenceEqual(original));
    }

    [Fact]
    public void TamperTruncateAndReorder_AllFailCleanlyWithoutAdvancingInboundSequence()
    {
        byte[] key = RandomNumberGenerator.GetBytes(32);
        byte[] salt = RandomNumberGenerator.GetBytes(12);

        using var client = new AesGcmPacketCipher(key, salt, CipherEndpointRole.Client);
        using var server = new AesGcmPacketCipher(key, salt, CipherEndpointRole.Server);

        byte[] msg0 = [1, 2, 3, 4, 5, 6, 7, 8];
        byte[] msg1 = [9, 10, 11, 12, 13, 14, 15, 16];

        byte[] frame0 = new byte[msg0.Length + client.OverheadBytes];
        byte[] frame1 = new byte[msg1.Length + client.OverheadBytes];
        msg0.CopyTo(frame0, 0);
        msg1.CopyTo(frame1, 0);

        Assert.True(client.TryEncryptInPlace(frame0, msg0.Length, out int len0));
        Assert.True(client.TryEncryptInPlace(frame1, msg1.Length, out int len1));

        // Reordered frame1 before frame0 must fail authentication.
        byte[] copy1 = frame1.ToArray();
        Assert.False(server.TryDecryptInPlace(copy1.AsSpan(0, len1), out _));

        // Flipped ciphertext bit must fail.
        byte[] flippedCipher = frame0.ToArray();
        flippedCipher[0] ^= 0x01;
        Assert.False(server.TryDecryptInPlace(flippedCipher.AsSpan(0, len0), out _));

        // Flipped tag bit must fail.
        byte[] flippedTag = frame0.ToArray();
        flippedTag[len0 - 1] ^= 0x80;
        Assert.False(server.TryDecryptInPlace(flippedTag.AsSpan(0, len0), out _));

        // Truncated frame must fail.
        byte[] truncated = frame0.ToArray();
        Assert.False(server.TryDecryptInPlace(truncated.AsSpan(0, len0 - 1), out _));

        // Because failed decrypts did NOT advance _inboundSequence, valid frame0 followed by frame1 succeed!
        Assert.True(server.TryDecryptInPlace(frame0.AsSpan(0, len0), out int p0));
        Assert.True(frame0.AsSpan(0, p0).SequenceEqual(msg0));

        Assert.True(server.TryDecryptInPlace(frame1.AsSpan(0, len1), out int p1));
        Assert.True(frame1.AsSpan(0, p1).SequenceEqual(msg1));
    }

    [Fact]
    public void EncryptDecrypt10KCycles_AllocatesZeroBytes()
    {
        byte[] key = RandomNumberGenerator.GetBytes(32);
        byte[] salt = RandomNumberGenerator.GetBytes(12);

        using var client = new AesGcmPacketCipher(key, salt, CipherEndpointRole.Client);
        using var server = new AesGcmPacketCipher(key, salt, CipherEndpointRole.Server);

        byte[] buffer = new byte[128 + client.OverheadBytes];

        for (int i = 0; i < 32; i++)
        {
            Assert.True(client.TryEncryptInPlace(buffer, 128, out int cl));
            Assert.True(server.TryDecryptInPlace(buffer.AsSpan(0, cl), out _));
        }

        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 10_000; i++)
        {
            Assert.True(client.TryEncryptInPlace(buffer, 128, out int cl));
            Assert.True(server.TryDecryptInPlace(buffer.AsSpan(0, cl), out int pl));
            if (pl != 128)
            {
                throw new InvalidOperationException();
            }
        }

        long after = GC.GetAllocatedBytesForCurrentThread();
        Assert.Equal(0, after - before);
    }

    [Fact]
    public void XorPacketCipher_RoundTripsInPlaceWithZeroOverhead()
    {
        using var cipher = new XorPacketCipher([0x5A, 0xC3, 0x19]);
        Assert.Equal(0, cipher.OverheadBytes);

        byte[] original = [10, 20, 30, 40, 50, 60];
        byte[] work = original.ToArray();

        Assert.True(cipher.TryEncryptInPlace(work, work.Length, out int cLen));
        Assert.Equal(original.Length, cLen);
        Assert.False(work.SequenceEqual(original));

        Assert.True(cipher.TryDecryptInPlace(work, out int pLen));
        Assert.Equal(original.Length, pLen);
        Assert.True(work.SequenceEqual(original));
    }

    [Fact]
    public async Task EmptyPlaintext_BufferTooShort_And_ConcurrentEncryptDecryptVsDispose_AreSafe()
    {
        byte[] key = RandomNumberGenerator.GetBytes(32);
        byte[] salt = RandomNumberGenerator.GetBytes(12);

        using (var client = new AesGcmPacketCipher(key, salt, CipherEndpointRole.Client))
        using (var server = new AesGcmPacketCipher(key, salt, CipherEndpointRole.Server))
        {
            byte[] tooShort = new byte[AesGcmPacketCipher.TagSizeBytes - 1];
            Assert.False(client.TryEncryptInPlace(tooShort, 0, out _));
            Assert.False(server.TryDecryptInPlace(tooShort, out _));

            byte[] empty = new byte[AesGcmPacketCipher.TagSizeBytes];
            Assert.True(client.TryEncryptInPlace(empty, 0, out int encLen));
            Assert.Equal(AesGcmPacketCipher.TagSizeBytes, encLen);
            Assert.True(server.TryDecryptInPlace(empty, out int decLen));
            Assert.Equal(0, decLen);
        }

        // Hammer concurrent TryEncryptInPlace + TryDecryptInPlace against Dispose() across 200 iterations.
        for (int iter = 0; iter < 200; iter++)
        {
            var sender = new AesGcmPacketCipher(key, salt, CipherEndpointRole.Client);
            var target = new AesGcmPacketCipher(key, salt, CipherEndpointRole.Server);

            var prebuilt = new byte[8][];
            for (int i = 0; i < prebuilt.Length; i++)
            {
                prebuilt[i] = new byte[16 + AesGcmPacketCipher.TagSizeBytes];
                prebuilt[i][0] = (byte)i;
                Assert.True(sender.TryEncryptInPlace(prebuilt[i], 16, out _));
            }

            Task decryptor = Task.Run(() =>
            {
                for (int i = 0; i < prebuilt.Length; i++)
                {
                    target.TryDecryptInPlace(prebuilt[i], out _);
                }
            }, TestContext.Current.CancellationToken);

            Task encryptor = Task.Run(() =>
            {
                byte[] buf = new byte[16 + AesGcmPacketCipher.TagSizeBytes];
                for (int i = 0; i < 8; i++)
                {
                    target.TryEncryptInPlace(buf, 16, out _);
                }
            }, TestContext.Current.CancellationToken);

            target.Dispose();
            await Task.WhenAll(decryptor, encryptor);
            sender.Dispose();
        }
    }
}
