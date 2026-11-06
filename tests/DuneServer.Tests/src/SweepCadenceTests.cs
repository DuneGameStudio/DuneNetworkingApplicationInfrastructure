using System;
using System.Diagnostics;
using System.Reflection;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using DuneApplication.Peer.Interfaces;
using DuneApplication.RequestResponse;
using DuneApplication.RequestResponse.Interfaces;
using DuneApplication.Session;
using DuneApplication.Session.Interfaces;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer.Interfaces;
using DuneServer;
using DuneTestingHelpers;
using DuneTransport.BufferManager;
using Moq;
using Xunit;

namespace DuneServer.Tests
{
    public class SweepCadenceTests
    {
        private sealed class SweepTestPacket : IPacket, ICorrelatedPacket
        {
            public int CorrelationId { get; set; }
            public ushort PacketId => 0x0010;
            public Segment segment { get; set; }
            public int PacketSize { get; set; } = 16;
            public void WriteFieldsToBuffer(Span<byte> buffer, out int bytesWritten) => bytesWritten = 0;
            public bool ReadFieldsFromBuffer(ReadOnlySpan<byte> buffer, int length) => true;
        }

        private static object? GetPrivateField(object obj, string name) =>
            obj.GetType().GetField(name, BindingFlags.NonPublic | BindingFlags.Instance)?.GetValue(obj);

        private static DuneServerPipeline CreateStartedPipeline(DunePeerManager peerManager,
            out Mock<IManagedPeer> managed, out Mock<IPeer> ipPeer)
        {
            managed = TestFactory.CreateMockManagedPeer(connected: true);
            ipPeer = new Mock<IPeer>();
            ipPeer.Setup(p => p.IsConnected).Returns(true);
            managed.Setup(p => p.Peer).Returns(ipPeer.Object);
            ipPeer.Setup(p => p.SerializeAndEncrypt(It.IsAny<IPacket>()))
                .Returns((TestFactory.CreateSegment(new byte[64]), default(DunePresentation.Packet.PacketError)));
            managed.Setup(p => p.EnqueueSend(It.IsAny<IPacket>(), It.IsAny<Segment>(), It.IsAny<int>()))
                .Returns(true);
            peerManager.AddPeer(managed.Object);

            var pipeline = new DuneServerPipeline(peerManager, new DuneSessionManager(peerManager),
                new DuneSession("default"));
            pipeline.Start(TestFactory.CreatePeerServerWithMockConnector());
            return pipeline;
        }

        [Fact]
        public void RunLoop_IdleChannel_PendingRequestTimesOutWithoutAnyTraffic()
        {
            var pipeline = CreateStartedPipeline(new DunePeerManager(), out var managed, out _);

            var correlator = pipeline.GetOrCreateCorrelator(managed.Object.PeerId) as RequestCorrelator;
            Assert.NotNull(correlator);

            CorrelationResult<SweepTestPacket>? result = null;
            correlator!.SendRequest<SweepTestPacket, SweepTestPacket>(
                new SweepTestPacket(), TimeSpan.FromMilliseconds(300), r => result = r);

            var sw = Stopwatch.StartNew();
            while (result == null && sw.Elapsed < TimeSpan.FromSeconds(5))
                Thread.Sleep(20);

            Assert.NotNull(result);
            Assert.False(result!.Value.Success);
            Assert.Equal(CorrelationFailureReason.Timeout, result.Value.FailureReason);
            Assert.True(sw.Elapsed < TimeSpan.FromSeconds(2),
                $"timeout fired after {sw.Elapsed.TotalMilliseconds:F0}ms");

            pipeline.Stop();
            pipeline.Dispose();
        }

        [Fact]
        public void RunLoop_ContinuousTraffic_PendingRequestStillTimesOut()
        {
            var pipeline = CreateStartedPipeline(new DunePeerManager(), out var managed, out _);
            var processChannel = (Channel<ValueTuple<Guid, IPacket, Action<IPacket>>>?)GetPrivateField(pipeline, "_processChannel")!;

            var correlator = pipeline.GetOrCreateCorrelator(managed.Object.PeerId) as RequestCorrelator;
            Assert.NotNull(correlator);

            CorrelationResult<SweepTestPacket>? result = null;
            correlator!.SendRequest<SweepTestPacket, SweepTestPacket>(
                new SweepTestPacket(), TimeSpan.FromMilliseconds(300), r => result = r);

            var dummyPacket = TestFactory.CreateMockPacket(packetId: 99).Object;
            var feeder = Task.Run(async () =>
            {
                while (result == null)
                {
                    processChannel.Writer.TryWrite((managed.Object.PeerId, dummyPacket, _ => { }));
                    await Task.Delay(50).ConfigureAwait(false);
                }
            });

            var sw = Stopwatch.StartNew();
            while (result == null && sw.Elapsed < TimeSpan.FromSeconds(5))
                Thread.Sleep(20);

            feeder.Wait(2000);

            Assert.NotNull(result);
            Assert.False(result!.Value.Success);
            Assert.Equal(CorrelationFailureReason.Timeout, result.Value.FailureReason);
            Assert.True(sw.Elapsed < TimeSpan.FromSeconds(2),
                $"timeout fired after {sw.Elapsed.TotalMilliseconds:F0}ms");

            pipeline.Stop();
            pipeline.Dispose();
        }
    }
}
