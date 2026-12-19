using System;
using System.Net;
using System.Net.Sockets;
using System.Reflection;
using DunePresentation.Packet;
using DunePresentation.Peer;
using Xunit;

namespace DuneServer.Tests
{
    /// <summary>
    /// The accept backlog: the one capacity here that is about how fast connections ARRIVE rather
    /// than how many there are.
    /// </summary>
    /// <remarks>
    /// <para>
    /// It matters because of how it fails. A full accept queue does not refuse anyone — the kernel
    /// drops the SYN and the client retransmits, so every connection still succeeds, roughly a second
    /// later. At 20 000 connections that turned a 1.6-second ramp into 9.6 seconds and a 38 ms p99
    /// into 1081 ms, with 3629 TCP segments retransmitted to no purpose, all while reporting nothing
    /// at all (<c>docs/reports/Scale-Measurement.md</c>).
    /// </para>
    /// <para>
    /// What these tests can pin is the plumbing and the number, which is where a regression would
    /// live: the effect itself needs a ramp of thousands of connections and a kernel counter to read,
    /// which is the harness's job, not a unit test's. The third test is the one that would catch the
    /// realistic regression — a future edit that goes back to letting <c>PeerServer</c> build its own
    /// connector, leaving the argument doing nothing.
    /// </para>
    /// </remarks>
    public class ListenBacklogTests
    {
        private sealed class BacklogServer : DuneServer
        {
            public BacklogServer(int listenBacklog)
                : base(new PacketRegistry(), encryptorFactory: null, maxPeers: int.MaxValue, options: null, listenBacklog: listenBacklog)
            {
            }
        }

        private static int GetFreePort()
        {
            var probe = new TcpListener(IPAddress.Loopback, 0);
            probe.Start();
            var port = ((IPEndPoint)probe.LocalEndpoint).Port;
            probe.Stop();
            return port;
        }

        // The connector is the thing that calls Listen(), and it lives behind PeerServer's private
        // field. Reaching for it by name is deliberate: the alternative is a test that reads the
        // property the constructor just set, which would still pass after the value stopped being
        // handed to anybody.
        private static int ConnectorBacklog(DuneServer server)
        {
            var peerServer = typeof(DuneServer).GetProperty("PeerServer", BindingFlags.Public | BindingFlags.Instance)!
                .GetValue(server);
            var connector = typeof(PeerServer).GetField("_serverConnector", BindingFlags.NonPublic | BindingFlags.Instance)!
                .GetValue(peerServer);
            return (int)connector!.GetType()
                .GetField("_listenBacklog", BindingFlags.NonPublic | BindingFlags.Instance)!
                .GetValue(connector)!;
        }

        [Fact]
        public void ListenBacklog_Default_IsTheNumberTheScaleMeasurementChose()
        {
            using var server = new TestableServerWithDefaults();

            Assert.Equal(2048, DuneServer.DefaultListenBacklog);
            Assert.Equal(DuneServer.DefaultListenBacklog, server.ListenBacklog);
        }

        [Fact]
        public void ListenBacklog_ReportsWhatTheConstructorWasGiven()
        {
            using var narrow = new BacklogServer(1);
            using var wide = new BacklogServer(4096);

            Assert.Equal(1, narrow.ListenBacklog);
            Assert.Equal(4096, wide.ListenBacklog);
        }

        [Fact]
        public void ListenBacklog_ReachesTheConnectorThatCallsListen()
        {
            using var server = new BacklogServer(77);

            Assert.Equal(77, ConnectorBacklog(server));
        }

        /// <summary>
        /// The backlog is the listener's, from before it opens to after it closes.
        /// </summary>
        /// <remarks>
        /// The second half asserts the refusal rather than a restart. A stopped connector marks
        /// itself dead on purpose — the comment in <c>ServerConnector.StopListening</c> says a bare
        /// clear to "never started" would let a late start bind a socket that has already died — so
        /// "listen again on the same server" is not a thing this library offers, and a test that
        /// pretended it was would be asserting a contract the code deliberately does not have. What
        /// is worth pinning is that the decided capacity is still the reported one after the
        /// listener is gone, because that is the number an operator reads when deciding whether to
        /// build a new server or raise the value next time.
        /// </remarks>
        [Fact]
        public void ListenBacklog_IsTheListeners_FromBeforeItOpensToAfterItCloses()
        {
            using var server = new BacklogServer(9);
            var port = GetFreePort();

            // The pipeline first, exactly as every other listener in this suite is started: the
            // accept pump is what consumes the connector's one permission to arm.
            server.StartPipeline();

            Assert.True(server.TryStartListening("127.0.0.1", port, out var error), $"listen failed: {error}");
            Assert.Equal(9, ConnectorBacklog(server));

            server.StopListening();

            Assert.False(server.TryStartListening("127.0.0.1", GetFreePort(), out error),
                "a stopped listener must not be re-openable on the same connector — that is the dead-mark rule");
            Assert.Equal(9, server.ListenBacklog);
            Assert.Equal(9, ConnectorBacklog(server));
        }

        [Fact]
        public void ListenBacklog_BelowOne_IsRefusedAtConstruction()
        {
            // ServerConnector refuses these too, but refusing them here is what names DuneServer as
            // the thing that was given a nonsense capacity, rather than a NullReferenceException from
            // three objects further down.
            Assert.Throws<ArgumentOutOfRangeException>(() => new BacklogServer(0));
            Assert.Throws<ArgumentOutOfRangeException>(() => new BacklogServer(-5));
        }

        private sealed class TestableServerWithDefaults : DuneServer
        {
            public TestableServerWithDefaults() : base(new PacketRegistry())
            {
            }
        }
    }
}
