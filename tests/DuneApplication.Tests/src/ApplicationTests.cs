using System;
using System.Collections.Generic;
using System.Threading;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneApplication.RequestResponse;
using DuneApplication.RequestResponse.Interfaces;
using DemoPackets;
using DunePresentation.Peer.Interfaces;
using DunePresentation.Packet;
using DunePresentation.Packet.Interfaces;
using DuneSession.SocketConnectors.Interface;
using DuneTransport.BufferManager;
using Xunit;

namespace DuneApplication.Tests
{
    public class ApplicationTests
    {
        // --- CorrelationStrategy Tests ---
        [Fact]
        public void CorrelationStrategy_GenerateCorrelationId_Unique()
        {
            var strategy = new CorrelationStrategy();
            var req = new PingRequest();
            var id1 = strategy.GenerateCorrelationId(req);
            var id2 = strategy.GenerateCorrelationId(req);

            Assert.NotEqual(id1, id2);
            Assert.NotEqual(Guid.Empty, id1);
            Assert.NotEqual(Guid.Empty, id2);
        }

        [Fact]
        public void CorrelationStrategy_Matches_SameIds()
        {
            var strategy = new CorrelationStrategy();
            var req = new PingRequest { CorrelationId = Guid.NewGuid() };
            var resp = new PongResponse { CorrelationId = req.CorrelationId };

            Assert.True(strategy.Matches(req, resp));
        }

        [Fact]
        public void CorrelationStrategy_Matches_DifferentIds()
        {
            var strategy = new CorrelationStrategy();
            var req = new PingRequest { CorrelationId = Guid.NewGuid() };
            var resp = new PongResponse { CorrelationId = Guid.NewGuid() };

            Assert.False(strategy.Matches(req, resp));
        }

        /// <summary>
        /// Verifies that <c>CorrelationStrategy.Matches</c> works across different request/response type pairs.
        /// The strategy only compares correlation IDs, so it should work regardless of the specific packet types.
        /// </summary>
        [Fact]
        public void CorrelationStrategy_Matches_DifferentRequestResponseTypes()
        {
            var strategy = new CorrelationStrategy();
            var correlationId = Guid.NewGuid();

            // Test various packet type combinations - all implement ICorrelatedPacket
            var req1 = new PingRequest { CorrelationId = correlationId };
            var resp1 = new PongResponse { CorrelationId = correlationId };

            var req2 = new LoginRequest { CorrelationId = correlationId, Username = "user" };
            var resp2 = new LoginResponse { CorrelationId = correlationId, Accepted = true };

            var req3 = new SessionCommand { CorrelationId = correlationId, Command = "test" };
            var resp3 = new SessionCommand { CorrelationId = correlationId, Command = "test" }; // Using same type for response

            Assert.True(strategy.Matches(req1, resp1));
            Assert.True(strategy.Matches(req2, resp2));
            Assert.True(strategy.Matches(req3, resp3));

            // Mismatched correlation IDs should fail regardless of type
            var otherResp = new PongResponse { CorrelationId = Guid.NewGuid() };
            Assert.False(strategy.Matches(req1, otherResp));
        }

        /// <summary>
        /// Verifies that <c>CorrelationStrategy.GenerateCorrelationId</c> produces unique IDs
        /// for different request instances, even of different types.
        /// </summary>
        [Fact]
        public void CorrelationStrategy_GenerateCorrelationId_UniqueAcrossTypes()
        {
            var strategy = new CorrelationStrategy();

            var ids = new HashSet<Guid>();
            for (int i = 0; i < 100; i++)
            {
                var req1 = new PingRequest();
                var req2 = new LoginRequest { Username = "user" + i };
                var req3 = new SessionCommand { Command = "cmd" + i };

                ids.Add(strategy.GenerateCorrelationId(req1));
                ids.Add(strategy.GenerateCorrelationId(req2));
                ids.Add(strategy.GenerateCorrelationId(req3));
            }

            // All 300 IDs should be unique
            Assert.Equal(300, ids.Count);
        }

        // --- CorrelatedPacketBase Tests ---
        [Fact]
        public void CorrelatedPacketBase_TryWriteCorrelationId_TooSmall()
        {
            var pkt = new PingRequest { CorrelationId = Guid.NewGuid() };
            Assert.False(pkt.TryWriteCorrelationId(stackalloc byte[15], out _));
        }

        [Fact]
        public void CorrelatedPacketBase_TryWriteCorrelationId_Success()
        {
            var guid = Guid.NewGuid();
            var pkt = new PingRequest { CorrelationId = guid };
            var buffer = new byte[32];

            Assert.True(pkt.TryWriteCorrelationId(buffer.AsSpan(), out var written));
            Assert.Equal(16, written);
        }

        [Fact]
        public void CorrelatedPacketBase_TryReadCorrelationId_TooSmall()
        {
            var pkt = new PingRequest();
            Assert.False(pkt.TryReadCorrelationId(new byte[15], out _));
        }

        [Fact]
        public void CorrelatedPacketBase_TryReadCorrelationId_Success()
        {
            var guid = Guid.NewGuid();
            var pkt = new PingRequest();
            var buffer = guid.ToByteArray();
            Array.Resize(ref buffer, 32);

            Assert.True(pkt.TryReadCorrelationId(buffer, out var read));
            Assert.Equal(guid, read);
        }

        [Fact]
        public void CorrelatedPacketBase_RoundTrip()
        {
            var guid = Guid.NewGuid();
            var pkt = new PingRequest { CorrelationId = guid };
            var buffer = new byte[32];

            pkt.TryWriteCorrelationId(buffer.AsSpan(), out _);
            pkt.TryReadCorrelationId(buffer, out var read);

            Assert.Equal(guid, read);
        }

        // --- CorrelationResult Tests ---
        [Fact]
        public void CorrelationResult_CreateSuccess()
        {
            var response = new PongResponse { Text = "pong" };
            var id = Guid.NewGuid();
            var result = CorrelationResult<PongResponse>.CreateSuccess(response, id, TimeSpan.Zero);

            Assert.True(result.Success);
            Assert.Same(response, result.Response);
            Assert.Equal(id, result.CorrelationId);
            Assert.Null(result.FailureReason);
        }

        [Fact]
        public void CorrelationResult_CreateFailure()
        {
            var id = Guid.NewGuid();
            var result = CorrelationResult<PongResponse>.CreateFailure(id, TimeSpan.Zero, CorrelationFailureReason.Timeout);

            Assert.False(result.Success);
            Assert.Null(result.Response);
            Assert.Equal(id, result.CorrelationId);
            Assert.Equal(CorrelationFailureReason.Timeout, result.FailureReason);
        }

        // --- ReconnectPolicy Tests ---
        [Fact]
        public void ReconnectPolicy_DefaultConstructor()
        {
            // Struct default initialization zeros all fields
            var policy = new ReconnectPolicy();
            Assert.False(policy.Enabled);
            Assert.Equal(0, policy.MaxAttempts);
            Assert.Equal(TimeSpan.Zero, policy.InitialDelay);
            Assert.Equal(TimeSpan.Zero, policy.MaxDelay);
            Assert.Equal(0.0, policy.BackoffMultiplier);
        }

        [Fact]
        public void ReconnectPolicy_MaxAttempts_ClampedToOne()
        {
            var policy = new ReconnectPolicy(maxAttempts: 0);
            Assert.Equal(1, policy.MaxAttempts);
        }

        [Fact]
        public void ReconnectPolicy_InitialDelay_ClampedToDefault()
        {
            var policy = new ReconnectPolicy(initialDelay: TimeSpan.Zero);
            Assert.Equal(TimeSpan.FromSeconds(1), policy.InitialDelay);
        }

        [Fact]
        public void ReconnectPolicy_MaxDelay_ClampedToDefault()
        {
            var policy = new ReconnectPolicy(maxDelay: TimeSpan.Zero);
            Assert.Equal(TimeSpan.FromSeconds(30), policy.MaxDelay);
        }

        [Fact]
        public void ReconnectPolicy_BackoffMultiplier_Clamped_Low()
        {
            var policy = new ReconnectPolicy(backoffMultiplier: 0.01);
            Assert.Equal(0.1, policy.BackoffMultiplier);
        }

        [Fact]
        public void ReconnectPolicy_BackoffMultiplier_Clamped_High()
        {
            var policy = new ReconnectPolicy(backoffMultiplier: 100);
            Assert.Equal(10.0, policy.BackoffMultiplier);
        }

        // --- DuneManagedPeer Tests ---
        [Fact]
        public void DuneManagedPeer_Construction_NullPeer_Throws()
        {
            Assert.Throws<ArgumentNullException>(() => new DuneManagedPeer(null!));
        }

        [Fact]
        public void DuneManagedPeer_Construction_UniquePeerId()
        {
            var peer = new MockPeerImpl();
            var managed = new DuneManagedPeer(peer);

            Assert.NotEqual(Guid.Empty, managed.PeerId);
            Assert.NotEqual(Guid.Empty, new DuneManagedPeer(new MockPeerImpl()).PeerId);
            managed.Dispose();
        }

        [Fact]
        public void DuneManagedPeer_ConnectedAt_Set()
        {
            var peer = new MockPeerImpl();
            var managed = new DuneManagedPeer(peer);

            Assert.True((DateTime.UtcNow - managed.ConnectedAt).TotalMilliseconds < 100);
            managed.Dispose();
        }

        [Fact]
        public void DuneManagedPeer_Uptime_WhenConnected()
        {
            var peer = new MockPeerImpl();
            var managed = new DuneManagedPeer(peer);

            Assert.True(managed.Uptime.TotalMilliseconds >= 0);
            managed.Dispose();
        }

        [Fact]
        public void DuneManagedPeer_Uptime_WhenDisconnected()
        {
            var peer = new MockPeerImpl { IsConnected = false };
            var managed = new DuneManagedPeer(peer);

            Assert.Equal(TimeSpan.Zero, managed.Uptime);
            managed.Dispose();
        }

        [Fact]
        public void DuneManagedPeer_Dispose_Idempotent()
        {
            var peer = new MockPeerImpl();
            var managed = new DuneManagedPeer(peer);
            managed.Dispose();
            managed.Dispose(); // should not throw
        }

        [Fact]
        public void DuneManagedPeer_Metadata_ReadWrite()
        {
            var peer = new MockPeerImpl();
            var managed = new DuneManagedPeer(peer);

            managed.Metadata["key"] = "value";
            Assert.Equal("value", managed.Metadata["key"]);
            managed.Dispose();
        }

        // --- Minimal IPeer stub for DuneManagedPeer tests ---
        private class MockPeerImpl : IPeer
        {
            public bool IsConnected { get; set; } = true;
            public IConnection Connection => throw new NotImplementedException();
            public event Action<PacketError>? OnSerializeFailed;
            public event Action<PacketError>? OnDeserializeFailed;

            public Segment SerializeAndEncrypt<T>(T packet) where T : IPacket => default;
            public (IPacket Packet, Action<IPacket> Handler)? DecryptAndDeserialize(Segment segment) => null;
            public void Send(Segment segment, int packetSize) { }
            public void DisconnectAsync() { IsConnected = false; }
            public void Dispose() { }
        }
    }
}