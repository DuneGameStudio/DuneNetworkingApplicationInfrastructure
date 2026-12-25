using System.Buffers.Binary;
using System.Security.Cryptography;
using DuneNetworkingInfrastructure.Security;

namespace DuneNetworkingInfrastructure.Tests.Security;

public sealed class DatagramAesGcmPacketCipherTests
{
    [Fact]
    public void Survives_Loss_And_OutOfOrder_Delivery_And_Drops_Replays_And_Old()
    {
        byte[] key = RandomNumberGenerator.GetBytes(32);
        byte[] salt = RandomNumberGenerator.GetBytes(12);
        using var client = new DatagramAesGcmPacketCipher(key, salt, CipherEndpointRole.Client);
        using var server = new DatagramAesGcmPacketCipher(key, salt, CipherEndpointRole.Server);

        var wirePackets = new List<byte[]>();
        for (int i = 0; i < 80; i++)
        {
            byte[] buf = new byte[16 + DatagramAesGcmPacketCipher.TotalOverheadBytes];
            BinaryPrimitives.WriteInt32LittleEndian(buf, i);
            Assert.True(client.TryEncryptInPlace(buf, 16, out int cipherLen));
            Assert.Equal(buf.Length, cipherLen);
            wirePackets.Add(buf);
        }

        // Deliver out of order and drop packets 1, 2, 4.
        int[] order = [0, 5, 3, 6, 75, 10, 12]; // 10 is age 65 -> too old, 12 is age 63 -> accepted!
        bool[] expected = [true, true, true, true, true, false, true];

        for (int idx = 0; idx < order.Length; idx++)
        {
            int seq = order[idx];
            byte[] copy = [.. wirePackets[seq]];
            bool ok = server.TryDecryptInPlace(copy, out int plainLen);
            Assert.Equal(expected[idx], ok);
            if (ok)
            {
                Assert.Equal(16, plainLen);
                Assert.Equal(seq, BinaryPrimitives.ReadInt32LittleEndian(copy));
            }
        }

        // Replaying an accepted packet must fail.
        byte[] replay = [.. wirePackets[12]];
        Assert.False(server.TryDecryptInPlace(replay, out _));

        // Flipping 1 bit in sequence trailer, ciphertext, or tag must fail AND must NOT poison replay window!
        byte[] valid76 = [.. wirePackets[76]];
        byte[] badSeq = [.. valid76];
        badSeq[16] ^= 0x01;
        Assert.False(server.TryDecryptInPlace(badSeq, out _));

        byte[] badData = [.. valid76];
        badData[0] ^= 0x80;
        Assert.False(server.TryDecryptInPlace(badData, out _));

        byte[] badTag = [.. valid76];
        badTag[^1] ^= 0x40;
        Assert.False(server.TryDecryptInPlace(badTag, out _));

        // Unmodified packet 76 must still decrypt cleanly!
        Assert.True(server.TryDecryptInPlace(valid76, out int pLen));
        Assert.Equal(16, pLen);
        Assert.Equal(76, BinaryPrimitives.ReadInt32LittleEndian(valid76));
    }

    [Fact]
    public async Task Concurrent_Encrypt_And_Decrypt_FullDuplex_Is_ThreadSafe()
    {
        byte[] key = RandomNumberGenerator.GetBytes(32);
        byte[] salt = RandomNumberGenerator.GetBytes(12);
        using var cipherA = new DatagramAesGcmPacketCipher(key, salt, CipherEndpointRole.Client);
        using var cipherB = new DatagramAesGcmPacketCipher(key, salt, CipherEndpointRole.Server);

        Task[] senders = Enumerable.Range(0, 4).Select(t => Task.Run(() =>
        {
            byte[] buf = new byte[32 + DatagramAesGcmPacketCipher.TotalOverheadBytes];
            for (int i = 0; i < 2_500; i++)
            {
                BinaryPrimitives.WriteInt32LittleEndian(buf, t * 10_000 + i);
                Assert.True(cipherA.TryEncryptInPlace(buf, 32, out int clen));
                Assert.Equal(buf.Length, clen);
            }
        }, TestContext.Current.CancellationToken)).ToArray();

        Task receiver = Task.Run(() =>
        {
            byte[] buf = new byte[32 + DatagramAesGcmPacketCipher.TotalOverheadBytes];
            for (int i = 0; i < 2_500; i++)
            {
                BinaryPrimitives.WriteInt32LittleEndian(buf, i);
                Assert.True(cipherB.TryEncryptInPlace(buf, 32, out _));
                Assert.True(cipherA.TryDecryptInPlace(buf, out int plen));
                Assert.Equal(32, plen);
                Assert.Equal(i, BinaryPrimitives.ReadInt32LittleEndian(buf));
            }
        }, TestContext.Current.CancellationToken);

        await Task.WhenAll([.. senders, receiver]);
    }

    [Fact]
    public void Encrypt_And_Decrypt_Allocate_Zero_Bytes_In_Steady_State()
    {
        byte[] key = RandomNumberGenerator.GetBytes(32);
        byte[] salt = RandomNumberGenerator.GetBytes(12);
        using var client = new DatagramAesGcmPacketCipher(key, salt, CipherEndpointRole.Client);
        using var server = new DatagramAesGcmPacketCipher(key, salt, CipherEndpointRole.Server);
        byte[] buf = new byte[64 + DatagramAesGcmPacketCipher.TotalOverheadBytes];

        for (int i = 0; i < 100; i++)
        {
            Assert.True(client.TryEncryptInPlace(buf, 64, out _));
            Assert.True(server.TryDecryptInPlace(buf, out _));
        }

        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 10_000; i++)
        {
            if (!client.TryEncryptInPlace(buf, 64, out _) || !server.TryDecryptInPlace(buf, out _))
            {
                Assert.Fail("Cipher round-trip failed.");
            }
        }

        long alloc = GC.GetAllocatedBytesForCurrentThread() - before;
        Assert.Equal(0L, alloc);
    }

    [Fact]
    public async Task EmptyPlaintext_BufferTooShort_And_ConcurrentDecryptVsDispose_AreSafe()
    {
        byte[] key = RandomNumberGenerator.GetBytes(32);
        byte[] salt = RandomNumberGenerator.GetBytes(12);

        using (var client = new DatagramAesGcmPacketCipher(key, salt, CipherEndpointRole.Client))
        using (var server = new DatagramAesGcmPacketCipher(key, salt, CipherEndpointRole.Server))
        {
            // Too-short buffer fails cleanly.
            byte[] tooShort = new byte[DatagramAesGcmPacketCipher.TotalOverheadBytes - 1];
            Assert.False(client.TryEncryptInPlace(tooShort, 0, out _));
            Assert.False(server.TryDecryptInPlace(tooShort, out _));

            // 0-byte plaintext round-trip succeeds cleanly.
            byte[] empty = new byte[DatagramAesGcmPacketCipher.TotalOverheadBytes];
            Assert.True(client.TryEncryptInPlace(empty, 0, out int encLen));
            Assert.Equal(DatagramAesGcmPacketCipher.TotalOverheadBytes, encLen);
            Assert.True(server.TryDecryptInPlace(empty, out int decLen));
            Assert.Equal(0, decLen);
        }

        // Hammer concurrent TryDecryptInPlace + TryEncryptInPlace against Dispose() across 200 iterations.
        for (int iter = 0; iter < 200; iter++)
        {
            var sender = new DatagramAesGcmPacketCipher(key, salt, CipherEndpointRole.Client);
            var target = new DatagramAesGcmPacketCipher(key, salt, CipherEndpointRole.Server);

            var prebuilt = new byte[8][];
            for (int i = 0; i < prebuilt.Length; i++)
            {
                prebuilt[i] = new byte[16 + DatagramAesGcmPacketCipher.TotalOverheadBytes];
                BinaryPrimitives.WriteInt32LittleEndian(prebuilt[i], i);
                Assert.True(sender.TryEncryptInPlace(prebuilt[i], 16, out _));
            }

            Task decryptors = Task.Run(() =>
            {
                for (int i = 0; i < prebuilt.Length; i++)
                {
                    target.TryDecryptInPlace(prebuilt[i], out _);
                }
            }, TestContext.Current.CancellationToken);

            Task encryptor = Task.Run(() =>
            {
                byte[] buf = new byte[16 + DatagramAesGcmPacketCipher.TotalOverheadBytes];
                for (int i = 0; i < 8; i++)
                {
                    target.TryEncryptInPlace(buf, 16, out _);
                }
            }, TestContext.Current.CancellationToken);

            target.Dispose();
            await Task.WhenAll(decryptors, encryptor);
            sender.Dispose();
        }
    }
}
