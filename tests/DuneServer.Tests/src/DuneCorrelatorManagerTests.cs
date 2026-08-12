using System;
using System.Collections.Generic;
using System.Reflection;
using System.Threading;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneApplication.RequestResponse;
using DuneApplication.RequestResponse.Interfaces;
using DunePresentation.Packet;
using DunePresentation.Packet.Interfaces;
using DuneServer;
using DuneTestingHelpers;
using Moq;
using Xunit;

namespace DuneServer.Tests
{
    /// <summary>
    /// Tests for <see cref="DuneCorrelatorManager"/> — the extracted correlator management entity.
    /// Tests the manager directly (via InternalsVisibleTo) rather than through the pipeline.
    /// </summary>
    public class DuneCorrelatorManagerTests
    {

        // ── Factory helper ────────────────────────────────────────────────

        private DuneCorrelatorManager CreateManager(
            CancellationTokenSource? cts = null,
            IPeerManager? peerManager = null,
            Action<Guid, IPacket>? enqueueCallback = null)
        {
            return new DuneCorrelatorManager(
                cts ?? new CancellationTokenSource(),
                peerManager ?? new DunePeerManager(),
                enqueueCallback ?? ((_, _) => { }));
        }

        // ── Constructor null-guards ───────────────────────────────────────

        [Fact]
        public void Constructor_NullShutdownCts_Throws()
        {
            // Act + Assert — call constructor directly (not through helper which coalesces nulls)
            var ex = Assert.Throws<ArgumentNullException>(() =>
                new DuneCorrelatorManager(null!, new DunePeerManager(), (_, _) => { }));
            Assert.Equal("shutdownCts", ex.ParamName);
        }

        [Fact]
        public void Constructor_NullPeerManager_Throws()
        {
            // Act + Assert
            var ex = Assert.Throws<ArgumentNullException>(() =>
                new DuneCorrelatorManager(new CancellationTokenSource(), null!, (_, _) => { }));
            Assert.Equal("peerManager", ex.ParamName);
        }

        [Fact]
        public void Constructor_NullEnqueueCallback_Throws()
        {
            // Act + Assert
            var ex = Assert.Throws<ArgumentNullException>(() =>
                new DuneCorrelatorManager(new CancellationTokenSource(), new DunePeerManager(), null!));
            Assert.Equal("enqueueSerialize", ex.ParamName);
        }

        // ── WirePeer ──────────────────────────────────────────────────────

        [Fact]
        public void WirePeer_ConfiguresPeerWithShutdownToken()
        {
            // Arrange
            var cts = new CancellationTokenSource();
            var manager = CreateManager(cts: cts);
            var peer = TestFactory.CreateManagedPeer();

            // Act
            manager.WirePeer(peer);

            // Assert — the managed peer's _pipelineToken should match the CTS token
            var peerTokenField = peer.GetType().GetField("_pipelineToken", BindingFlags.NonPublic | BindingFlags.Instance);
            Assert.NotNull(peerTokenField);

            var peerTokenValue = peerTokenField.GetValue(peer);
            Assert.NotNull(peerTokenValue);

            var peerToken = (CancellationToken)peerTokenValue!;
            Assert.Equal(cts.Token, peerToken);
        }

        // ── GetOrCreateCorrelator ─────────────────────────────────────────

        [Fact]
        public void GetOrCreateCorrelator_CreatesAndCachesCorrelator()
        {
            // Arrange
            var cts = new CancellationTokenSource();
            var peerManager = new DunePeerManager();
            var manager = CreateManager(cts: cts, peerManager: peerManager);

            var managed = TestFactory.CreateManagedPeer();
            peerManager.AddPeer(managed);

            // Act
            var correlator1 = manager.GetOrCreateCorrelator(managed.PeerId);
            var correlator2 = manager.GetOrCreateCorrelator(managed.PeerId);

            // Assert — non-null and same instance (cached)
            Assert.NotNull(correlator1);
            Assert.Same(correlator1, correlator2);
        }

        [Fact]
        public void GetOrCreateCorrelator_WiresExternalSendCallback()
        {
            // Arrange
            var cts = new CancellationTokenSource();
            var peerManager = new DunePeerManager();
            bool callbackInvoked = false;
            Action<Guid, IPacket> trackCallback = (_, _) => callbackInvoked = true;
            var manager = CreateManager(cts: cts, peerManager: peerManager, enqueueCallback: trackCallback);

            var managed = TestFactory.CreateManagedPeer();
            peerManager.AddPeer(managed);

            // Act
            var correlator = manager.GetOrCreateCorrelator(managed.PeerId) as RequestCorrelator;

            // Assert — ExternalSendCallback is wired; invoking it calls the tracker
            Assert.NotNull(correlator);
            Assert.NotNull(correlator!.ExternalSendCallback);

            var testPacket = TestFactory.CreateMockPacket();
            correlator!.ExternalSendCallback!(testPacket.Object);

            Assert.True(callbackInvoked, "ExternalSendCallback should invoke the provided enqueue callback");
        }

        [Fact]
        public void GetOrCreateCorrelator_PeerNotInManager_ReturnsNull()
        {
            // Arrange
            var manager = CreateManager();

            // Act — use arbitrary GUID not in the peer manager
            var result = manager.GetOrCreateCorrelator(Guid.NewGuid());

            // Assert
            Assert.Null(result);
        }

        [Fact]
        public void GetOrCreateCorrelator_PeerDisconnected_ReturnsNull()
        {
            // Arrange
            var cts = new CancellationTokenSource();
            var peerManager = new DunePeerManager();
            var manager = CreateManager(cts: cts, peerManager: peerManager);

            var peer = TestFactory.CreateMockManagedPeer(connected: false);
            peerManager.AddPeer(peer.Object);

            // Act
            var result = manager.GetOrCreateCorrelator(peer.Object.PeerId);

            // Assert
            Assert.Null(result);
        }

        [Fact]
        public void GetOrCreateCorrelator_AfterCancellation_ReturnsNull()
        {
            // Arrange — shutdown guard: cancellation requested prevents creation
            var cts = new CancellationTokenSource();
            var peerManager = new DunePeerManager();
            var manager = CreateManager(cts: cts, peerManager: peerManager);

            var managed = TestFactory.CreateManagedPeer();
            peerManager.AddPeer(managed);

            // Cancel before creation
            cts.Cancel();

            // Act
            var result = manager.GetOrCreateCorrelator(managed.PeerId);

            // Assert — shutdown guard prevents correlator creation
            Assert.Null(result);
        }

        // ── TryGetCorrelator ──────────────────────────────────────────────

        [Fact]
        public void TryGetCorrelator_NonExistent_ReturnsNull()
        {
            // Arrange
            var manager = CreateManager();

            // Act + Assert
            Assert.Null(manager.TryGetCorrelator(Guid.NewGuid()));
        }

        [Fact]
        public void TryGetCorrelator_Existing_ReturnsCorrelator()
        {
            // Arrange
            var cts = new CancellationTokenSource();
            var peerManager = new DunePeerManager();
            var manager = CreateManager(cts: cts, peerManager: peerManager);

            var managed = TestFactory.CreateManagedPeer();
            peerManager.AddPeer(managed);

            var correlator = manager.GetOrCreateCorrelator(managed.PeerId);
            Assert.NotNull(correlator);

            // Act
            var result = manager.TryGetCorrelator(managed.PeerId);

            // Assert — same instance
            Assert.Same(correlator, result);
        }

        // ── SweepTimeouts ─────────────────────────────────────────────────

        [Fact]
        public void SweepTimeouts_Empty_NoOp()
        {
            // Arrange
            var manager = CreateManager();

            // Act + Assert — no exception on empty sweep
            manager.SweepTimeouts(DateTimeOffset.UtcNow);
        }

        [Fact]
        public void SweepTimeouts_WithCorrelators_DoesNotThrow()
        {
            // Arrange — create multiple correlators and sweep
            var cts = new CancellationTokenSource();
            var peerManager = new DunePeerManager();
            var manager = CreateManager(cts: cts, peerManager: peerManager);

            var peer1 = TestFactory.CreateManagedPeer();
            var peer2 = TestFactory.CreateManagedPeer();
            peerManager.AddPeer(peer1);
            peerManager.AddPeer(peer2);

            manager.GetOrCreateCorrelator(peer1.PeerId);
            manager.GetOrCreateCorrelator(peer2.PeerId);

            // Act + Assert — sweep does not throw (no pending requests, so ProcessTimeouts is a no-op)
            manager.SweepTimeouts(DateTimeOffset.UtcNow);
        }

        // ── RemoveCorrelator ──────────────────────────────────────────────

        [Fact]
        public void RemoveCorrelator_RemovesAndDisposesCorrelator()
        {
            // Arrange
            var cts = new CancellationTokenSource();
            var peerManager = new DunePeerManager();
            var manager = CreateManager(cts: cts, peerManager: peerManager);

            var managed = TestFactory.CreateManagedPeer();
            peerManager.AddPeer(managed);

            var correlator = manager.GetOrCreateCorrelator(managed.PeerId);
            Assert.NotNull(correlator);

            // Act
            manager.RemoveCorrelator(managed.PeerId);

            // Assert — entry is removed
            Assert.Null(manager.TryGetCorrelator(managed.PeerId));
        }

        [Fact]
        public void RemoveCorrelator_Idempotent()
        {
            // Arrange
            var cts = new CancellationTokenSource();
            var peerManager = new DunePeerManager();
            var manager = CreateManager(cts: cts, peerManager: peerManager);

            var managed = TestFactory.CreateManagedPeer();
            peerManager.AddPeer(managed);

            manager.GetOrCreateCorrelator(managed.PeerId);

            // Act + Assert — calling twice does not throw
            manager.RemoveCorrelator(managed.PeerId);
            manager.RemoveCorrelator(managed.PeerId);
        }

        // ── CleanupAll ────────────────────────────────────────────────────

        [Fact]
        public void CleanupAll_DisposesAllAndClears()
        {
            // Arrange — create correlators for two peers
            var cts = new CancellationTokenSource();
            var peerManager = new DunePeerManager();
            var manager = CreateManager(cts: cts, peerManager: peerManager);

            var peer1 = TestFactory.CreateManagedPeer();
            var peer2 = TestFactory.CreateManagedPeer();
            peerManager.AddPeer(peer1);
            peerManager.AddPeer(peer2);

            manager.GetOrCreateCorrelator(peer1.PeerId);
            manager.GetOrCreateCorrelator(peer2.PeerId);

            // Assert pre-condition
            Assert.NotNull(manager.TryGetCorrelator(peer1.PeerId));
            Assert.NotNull(manager.TryGetCorrelator(peer2.PeerId));

            // Act
            manager.CleanupAll();

            // Assert — both correlators removed
            Assert.Null(manager.TryGetCorrelator(peer1.PeerId));
            Assert.Null(manager.TryGetCorrelator(peer2.PeerId));
        }

        [Fact]
        public void CleanupAll_Idempotent()
        {
            // Arrange
            var cts = new CancellationTokenSource();
            var peerManager = new DunePeerManager();
            var manager = CreateManager(cts: cts, peerManager: peerManager);

            var managed = TestFactory.CreateManagedPeer();
            peerManager.AddPeer(managed);

            manager.GetOrCreateCorrelator(managed.PeerId);

            // Act + Assert — calling twice does not throw
            manager.CleanupAll();
            manager.CleanupAll();
        }

        [Fact]
        public void CleanupAll_AfterCancellation_CanStillRun()
        {
            // Arrange — cancel CTS before cleanup (simulates Stop() sequence)
            var cts = new CancellationTokenSource();
            var peerManager = new DunePeerManager();
            var manager = CreateManager(cts: cts, peerManager: peerManager);

            var managed = TestFactory.CreateManagedPeer();
            peerManager.AddPeer(managed);

            manager.GetOrCreateCorrelator(managed.PeerId);
            Assert.NotNull(manager.TryGetCorrelator(managed.PeerId));

            // Cancel before cleanup (mirrors real Stop(): cancel → cleanup)
            cts.Cancel();

            // Act + Assert — cleanup proceeds despite cancellation
            manager.CleanupAll();
            Assert.Null(manager.TryGetCorrelator(managed.PeerId));
        }
    }
}
