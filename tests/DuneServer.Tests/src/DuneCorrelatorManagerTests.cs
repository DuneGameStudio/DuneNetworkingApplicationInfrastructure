using System;
using System.Collections.Generic;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneApplication.RequestResponse;
using DuneApplication.RequestResponse.Interfaces;
using DunePresentation.Packet;
using DunePresentation.Packet.Interfaces;
using DuneServer;
using DuneTransport.BufferManager;
using DuneTestingHelpers;
using Moq;
using Xunit;

namespace DuneServer.Tests
{
    public class DuneCorrelatorManagerTests
    {


        private DuneCorrelatorManager CreateManager(
            CancellationTokenSource? cts = null,
            IPeerManager? peerManager = null,
            Func<Guid, IPacket, CorrelationFailureReason?>? enqueueCallback = null)
        {
            return new DuneCorrelatorManager(
                cts ?? new CancellationTokenSource(),
                peerManager ?? new DunePeerManager(),
                enqueueCallback ?? ((_, _) => null));
        }


        [Fact]
        public void Constructor_NullShutdownCts_Throws()
        {
            var ex = Assert.Throws<ArgumentNullException>(() =>
                new DuneCorrelatorManager(null!, new DunePeerManager(), (_, _) => null));
            Assert.Equal("shutdownCts", ex.ParamName);
        }

        [Fact]
        public void Constructor_NullPeerManager_Throws()
        {
            var ex = Assert.Throws<ArgumentNullException>(() =>
                new DuneCorrelatorManager(new CancellationTokenSource(), null!, (_, _) => null));
            Assert.Equal("peerManager", ex.ParamName);
        }

        [Fact]
        public void Constructor_NullEnqueueCallback_Throws()
        {
            var ex = Assert.Throws<ArgumentNullException>(() =>
                new DuneCorrelatorManager(new CancellationTokenSource(), new DunePeerManager(), null!));
            Assert.Equal("enqueueSerialize", ex.ParamName);
        }


        [Fact]
        public void WirePeer_ConfiguresPeerWithShutdownToken()
        {
            var cts = new CancellationTokenSource();
            var manager = CreateManager(cts: cts);
            var peer = TestFactory.CreateManagedPeer();

            manager.WirePeer(peer);

            var peerTokenField = peer.GetType().GetField("_pipelineToken", BindingFlags.NonPublic | BindingFlags.Instance);
            Assert.NotNull(peerTokenField);

            var peerTokenValue = peerTokenField.GetValue(peer);
            Assert.NotNull(peerTokenValue);

            var peerToken = (CancellationToken)peerTokenValue!;
            Assert.Equal(cts.Token, peerToken);
        }


        [Fact]
        public void GetOrCreateCorrelator_CreatesAndCachesCorrelator()
        {
            var cts = new CancellationTokenSource();
            var peerManager = new DunePeerManager();
            var manager = CreateManager(cts: cts, peerManager: peerManager);

            var managed = TestFactory.CreateManagedPeer();
            peerManager.AddPeer(managed);

            var correlator1 = manager.GetOrCreateCorrelator(managed.PeerId);
            var correlator2 = manager.GetOrCreateCorrelator(managed.PeerId);

            Assert.NotNull(correlator1);
            Assert.Same(correlator1, correlator2);
        }

        [Fact]
        public void GetOrCreateCorrelator_WiresExternalSendCallback()
        {
            var cts = new CancellationTokenSource();
            var peerManager = new DunePeerManager();
            bool callbackInvoked = false;
            Func<Guid, IPacket, CorrelationFailureReason?> trackCallback = (_, _) => { callbackInvoked = true; return null; };
            var manager = CreateManager(cts: cts, peerManager: peerManager, enqueueCallback: trackCallback);

            var managed = TestFactory.CreateManagedPeer();
            peerManager.AddPeer(managed);

            var correlator = manager.GetOrCreateCorrelator(managed.PeerId) as RequestCorrelator;

            Assert.NotNull(correlator);
            Assert.NotNull(correlator!.ExternalSendCallback);

            var testPacket = TestFactory.CreateMockPacket();
            var failure = correlator!.ExternalSendCallback!(testPacket.Object);

            Assert.True(callbackInvoked, "ExternalSendCallback should invoke the provided enqueue callback");
            Assert.Null(failure); 
        }

        [Fact]
        public void GetOrCreateCorrelator_PeerNotInManager_ReturnsNull()
        {
            var manager = CreateManager();

            var result = manager.GetOrCreateCorrelator(Guid.NewGuid());

            Assert.Null(result);
        }

        [Fact]
        public void GetOrCreateCorrelator_PeerDisconnected_ReturnsNull()
        {
            var cts = new CancellationTokenSource();
            var peerManager = new DunePeerManager();
            var manager = CreateManager(cts: cts, peerManager: peerManager);

            var peer = TestFactory.CreateMockManagedPeer(connected: false);
            peerManager.AddPeer(peer.Object);

            var result = manager.GetOrCreateCorrelator(peer.Object.PeerId);

            Assert.Null(result);
        }

        [Fact]
        public void GetOrCreateCorrelator_AfterCancellation_ReturnsNull()
        {
            var cts = new CancellationTokenSource();
            var peerManager = new DunePeerManager();
            var manager = CreateManager(cts: cts, peerManager: peerManager);

            var managed = TestFactory.CreateManagedPeer();
            peerManager.AddPeer(managed);

            cts.Cancel();

            var result = manager.GetOrCreateCorrelator(managed.PeerId);

            Assert.Null(result);
        }


        [Fact]
        public void TryGetCorrelator_NonExistent_ReturnsNull()
        {
            var manager = CreateManager();

            Assert.Null(manager.TryGetCorrelator(Guid.NewGuid()));
        }

        [Fact]
        public void TryGetCorrelator_Existing_ReturnsCorrelator()
        {
            var cts = new CancellationTokenSource();
            var peerManager = new DunePeerManager();
            var manager = CreateManager(cts: cts, peerManager: peerManager);

            var managed = TestFactory.CreateManagedPeer();
            peerManager.AddPeer(managed);

            var correlator = manager.GetOrCreateCorrelator(managed.PeerId);
            Assert.NotNull(correlator);

            var result = manager.TryGetCorrelator(managed.PeerId);

            Assert.Same(correlator, result);
        }


        [Fact]
        public void SweepTimeouts_Empty_NoOp()
        {
            var manager = CreateManager();

            manager.SweepTimeouts(DateTimeOffset.UtcNow);
        }

        [Fact]
        public void SweepTimeouts_WithCorrelators_DoesNotThrow()
        {
            var cts = new CancellationTokenSource();
            var peerManager = new DunePeerManager();
            var manager = CreateManager(cts: cts, peerManager: peerManager);

            var peer1 = TestFactory.CreateManagedPeer();
            var peer2 = TestFactory.CreateManagedPeer();
            peerManager.AddPeer(peer1);
            peerManager.AddPeer(peer2);

            manager.GetOrCreateCorrelator(peer1.PeerId);
            manager.GetOrCreateCorrelator(peer2.PeerId);

            manager.SweepTimeouts(DateTimeOffset.UtcNow);
        }


        [Fact]
        public void RemoveCorrelator_RemovesAndDisposesCorrelator()
        {
            var cts = new CancellationTokenSource();
            var peerManager = new DunePeerManager();
            var manager = CreateManager(cts: cts, peerManager: peerManager);

            var managed = TestFactory.CreateManagedPeer();
            peerManager.AddPeer(managed);

            var correlator = manager.GetOrCreateCorrelator(managed.PeerId);
            Assert.NotNull(correlator);

            manager.RemoveCorrelator(managed.PeerId);

            Assert.Null(manager.TryGetCorrelator(managed.PeerId));
        }

        [Fact]
        public async Task RemoveCorrelator_FailsPendingRequestWithConnectionLost()
        {
            // The connection-lost teardown order (OnConnectionLost before Dispose) must
            // fail the in-flight request with the true reason — not Cancelled (a bare
            // Dispose). The manager's ExternalSendCallback reports "send succeeded"
            // (null), so the request is genuinely pending; no segment is ever touched.
            var cts = new CancellationTokenSource();
            var peerManager = new DunePeerManager();
            var manager = CreateManager(cts: cts, peerManager: peerManager);

            var managed = TestFactory.CreateManagedPeer();
            peerManager.AddPeer(managed);

            var correlator = manager.GetOrCreateCorrelator(managed.PeerId);
            Assert.NotNull(correlator);

            var tcs = new TaskCompletionSource<CorrelationFailureReason>(TaskCreationOptions.RunContinuationsAsynchronously);
            correlator!.SendRequest<ProbeRequest, ProbeResponse>(
                new ProbeRequest(),
                TimeSpan.FromSeconds(30),
                r => { if (!r.Success) tcs.TrySetResult(r.FailureReason!.Value); });
            Assert.Equal(1, correlator.PendingCount);

            manager.RemoveCorrelator(managed.PeerId);

            var finished = await Task.WhenAny(tcs.Task, Task.Delay(TimeSpan.FromSeconds(5)));
            Assert.True(finished == tcs.Task, "the pending request must be failed by the removal, not leak");
            Assert.Equal(CorrelationFailureReason.ConnectionLost, await tcs.Task);
            Assert.Null(manager.TryGetCorrelator(managed.PeerId));
            Assert.Equal(0, correlator.PendingCount);
        }

        [Fact]
        public void RemoveCorrelator_Idempotent()
        {
            var cts = new CancellationTokenSource();
            var peerManager = new DunePeerManager();
            var manager = CreateManager(cts: cts, peerManager: peerManager);

            var managed = TestFactory.CreateManagedPeer();
            peerManager.AddPeer(managed);

            manager.GetOrCreateCorrelator(managed.PeerId);

            manager.RemoveCorrelator(managed.PeerId);
            manager.RemoveCorrelator(managed.PeerId);
        }


        [Fact]
        public void CleanupAll_DisposesAllAndClears()
        {
            var cts = new CancellationTokenSource();
            var peerManager = new DunePeerManager();
            var manager = CreateManager(cts: cts, peerManager: peerManager);

            var peer1 = TestFactory.CreateManagedPeer();
            var peer2 = TestFactory.CreateManagedPeer();
            peerManager.AddPeer(peer1);
            peerManager.AddPeer(peer2);

            manager.GetOrCreateCorrelator(peer1.PeerId);
            manager.GetOrCreateCorrelator(peer2.PeerId);

            Assert.NotNull(manager.TryGetCorrelator(peer1.PeerId));
            Assert.NotNull(manager.TryGetCorrelator(peer2.PeerId));

            manager.CleanupAll();

            Assert.Null(manager.TryGetCorrelator(peer1.PeerId));
            Assert.Null(manager.TryGetCorrelator(peer2.PeerId));
        }

        [Fact]
        public void CleanupAll_Idempotent()
        {
            var cts = new CancellationTokenSource();
            var peerManager = new DunePeerManager();
            var manager = CreateManager(cts: cts, peerManager: peerManager);

            var managed = TestFactory.CreateManagedPeer();
            peerManager.AddPeer(managed);

            manager.GetOrCreateCorrelator(managed.PeerId);

            manager.CleanupAll();
            manager.CleanupAll();
        }

        [Fact]
        public void CleanupAll_AfterCancellation_CanStillRun()
        {
            var cts = new CancellationTokenSource();
            var peerManager = new DunePeerManager();
            var manager = CreateManager(cts: cts, peerManager: peerManager);

            var managed = TestFactory.CreateManagedPeer();
            peerManager.AddPeer(managed);

            manager.GetOrCreateCorrelator(managed.PeerId);
            Assert.NotNull(manager.TryGetCorrelator(managed.PeerId));

            cts.Cancel();

            manager.CleanupAll();
            Assert.Null(manager.TryGetCorrelator(managed.PeerId));
        }

        // Minimal correlated probe pair — DuneServer.Tests has no DemoPackets reference.
        // The correlator's ExternalSendCallback short-circuits before any serialization,
        // so the packet is only ever carried by reference; the IPacket shape exists to
        // satisfy the SendRequest constraints.
        private sealed class ProbeRequest : IPacket, ICorrelatedPacket
        {
            public Segment segment { get; set; }
            public int PacketSize { get; set; }
            public int CorrelationId { get; set; }
            public ushort PacketId => 0x00C1;

            public void WriteFieldsToBuffer(Span<byte> buffer, out int bytesWritten)
            {
                if (buffer.Length < 1)
                {
                    bytesWritten = 0;
                    return;
                }
                buffer[0] = 1;
                bytesWritten = 1;
            }

            public bool ReadFieldsFromBuffer(ReadOnlySpan<byte> buffer, int length) => length >= 1;
        }

        private sealed class ProbeResponse : IPacket, ICorrelatedPacket
        {
            public Segment segment { get; set; }
            public int PacketSize { get; set; }
            public int CorrelationId { get; set; }
            public ushort PacketId => 0x00C2;

            public void WriteFieldsToBuffer(Span<byte> buffer, out int bytesWritten)
            {
                if (buffer.Length < 1)
                {
                    bytesWritten = 0;
                    return;
                }
                buffer[0] = 1;
                bytesWritten = 1;
            }

            public bool ReadFieldsFromBuffer(ReadOnlySpan<byte> buffer, int length) => length >= 1;
        }
    }
}
