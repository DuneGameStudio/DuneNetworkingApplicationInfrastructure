using System;
using System.Net;
using System.Net.Sockets;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneClient;
using DunePresentation.Packet;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer.Interfaces;
using DuneTransport.BufferManager;
using DuneTransport.Transport;
using DuneTestingHelpers;
using Xunit;

namespace DuneClient.Tests
{
    public class DuneClientLifecycleTests
    {
        private static async Task<(DuneClient client, DuneManagedPeer managed, int port, TcpListener listener, TcpClient accepted)>
            CreateConnectedClientAsync()
        {
            var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;

            var client = new DuneClient();
            var pipeline = new DuneClientPipeline();
            client.Pipeline = pipeline;

            var tcs = new TaskCompletionSource<IManagedPeer>(TaskCreationOptions.RunContinuationsAsynchronously);
            client.PeerConnected += peer => tcs.TrySetResult(peer);

            client.Connect("127.0.0.1", port);
            var connected = await tcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var managed = Assert.IsType<DuneManagedPeer>(connected);

            var accepted = await listener.AcceptTcpClientAsync().WaitAsync(TimeSpan.FromSeconds(5));
            return (client, managed, port, listener, accepted);
        }

        private static bool IsDisposed(DuneManagedPeer managed)
        {
            var field = typeof(DuneManagedPeer).GetField("_disposed", BindingFlags.NonPublic | BindingFlags.Instance)!;
            return (int)field.GetValue(managed)! == 1;
        }

        private static async Task WaitUntilAsync(Func<bool> condition, TimeSpan timeout)
        {
            var sw = System.Diagnostics.Stopwatch.StartNew();
            while (!condition() && sw.Elapsed < timeout)
                await Task.Delay(50).ConfigureAwait(false);
        }

        private static object? GetField(object obj, string name) =>
            obj.GetType().GetField(name, BindingFlags.NonPublic | BindingFlags.Instance)?.GetValue(obj);

        private static void InvokeOnPeerConnected(DuneClient client, IPeer peer) =>
            typeof(DuneClient).GetMethod("OnPeerConnected", BindingFlags.NonPublic | BindingFlags.Instance)!
                .Invoke(client, new object[] { peer });

        [Fact]
        public async Task NaturalDisconnect_DisposesManagedPeer_ConnectorSurvives()
        {
            var (client, managed, _, listener, accepted) = await CreateConnectedClientAsync();
            Assert.False(IsDisposed(managed));

            var disconnects = 0;
            client.PeerDisconnected += _ => disconnects++;

            accepted.Close();

            await WaitUntilAsync(() => IsDisposed(managed), TimeSpan.FromSeconds(5));
            Assert.True(IsDisposed(managed), "a naturally-disconnected peer must be explicitly disposed (F-8)");
            Assert.Single(new[] { disconnects });
            Assert.Null(client.CurrentPeer);
            Assert.Equal(ConnectionState.Disconnected, client.State);

            var listener2 = new TcpListener(IPAddress.Loopback, 0);
            listener2.Start();
            var port2 = ((IPEndPoint)listener2.LocalEndpoint).Port;

            var tcs = new TaskCompletionSource<IManagedPeer>(TaskCreationOptions.RunContinuationsAsynchronously);
            client.PeerConnected += peer => tcs.TrySetResult(peer);
            client.Connect("127.0.0.1", port2);
            var reconnected = await tcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.IsType<DuneManagedPeer>(reconnected);
            Assert.Equal(ConnectionState.Connected, client.State);
            Assert.NotSame(managed, client.CurrentPeer);

            client.Dispose();
            listener.Stop();
            listener2.Stop();
        }

        [Fact]
        public void StaleDisconnect_LateFinFromOldConnection_DoesNotTouchCurrentPeer()
        {
            var client = new DuneClient();
            var pipeline = new DuneClientPipeline();
            client.Pipeline = pipeline;

            // Keep the transport mock so its receive-failed report can be raised on demand.
            var transport1 = TestFactory.CreateMockTransport(true);
            var conn1 = TestFactory.CreateMockConnection(transport1.Object);
            var mock1 = new Moq.Mock<IPeer>();
            mock1.Setup(p => p.IsConnected).Returns(true);
            mock1.Setup(p => p.Connection).Returns(conn1.Object);
            var mock2 = TestFactory.CreateMockPeer(connected: true);

            var disconnects = 0;
            client.PeerDisconnected += _ => disconnects++;

            InvokeOnPeerConnected(client, mock1.Object);
            var managed1 = (DuneManagedPeer)client.CurrentPeer!;
            InvokeOnPeerConnected(client, mock2.Object);
            var managed2 = (DuneManagedPeer)client.CurrentPeer!;
            Assert.NotSame(managed1, managed2);
            Assert.Equal(ConnectionState.Connected, client.State);

            // The first connection's FIN lands after the second connection is
            // established (e.g. a user Disconnect whose async completion arrives late).
            // Its transport's report may clean up its own dead peer — nothing else.
            transport1.Raise(t => t.OnPacketReceiveFailed += null, transport1.Object, TransportError.SocketDisconnected);

            Assert.True(IsDisposed(managed1), "the stale peer must be cleaned up");
            Assert.Same(managed2, client.CurrentPeer);
            Assert.False(IsDisposed(managed2), "the current peer must survive a stale disconnect");
            Assert.Equal(ConnectionState.Connected, client.State);
            Assert.Equal(0, disconnects);
            Assert.NotNull(client.Correlator);

            // The pipeline is still running and bound to the new peer.
            Assert.Same(managed2, GetField(pipeline, "_managedPeer"));
            Assert.Equal(0, (int)GetField(pipeline, "_stopped")!);

            client.Dispose();
        }

        [Fact]
        public async Task FastFin_ConnectionClosedOnAccept_NeverEndsConnected()
        {
            // The designed fast-FIN flow: the server accepts, then closes immediately
            // (also the max-peers rejection path). The first client read completes on
            // the buffered FIN — inline, or after, or during the connect tail. Every
            // ordering must end Disconnected with no zombie: no Connected state on a
            // dead peer, no leaked correlator, balanced events.
            const int rounds = 20;
            for (int round = 1; round <= rounds; round++)
            {
                var listener = new TcpListener(IPAddress.Loopback, 0);
                listener.Start();
                var port = ((IPEndPoint)listener.LocalEndpoint).Port;
                _ = Task.Run(async () =>
                {
                    try
                    {
                        var accepted = await listener.AcceptTcpClientAsync().WaitAsync(TimeSpan.FromSeconds(5));
                        accepted.Close();
                    }
                    catch { }
                });

                var client = new DuneClient();
                var pipeline = new DuneClientPipeline();
                client.Pipeline = pipeline;

                int connected = 0, disconnected = 0, failed = 0;
                DuneManagedPeer? lastConnected = null;
                var terminal = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                client.PeerConnected += p => { Interlocked.Increment(ref connected); lastConnected = (DuneManagedPeer)p; };
                client.PeerDisconnected += _ => { Interlocked.Increment(ref disconnected); terminal.TrySetResult(true); };
                client.ConnectFailed += _ => { Interlocked.Increment(ref failed); terminal.TrySetResult(true); };

                client.Connect("127.0.0.1", port);

                var finished = await Task.WhenAny(terminal.Task, Task.Delay(TimeSpan.FromSeconds(5)));
                Assert.True(finished == terminal.Task,
                    $"round {round}: no terminal event — zombie (State={client.State}, connected={connected}, disconnected={disconnected}, failed={failed})");

                Assert.True(connected <= 1 && disconnected <= 1 && failed <= 1,
                    $"round {round}: event counts connected={connected} disconnected={disconnected} failed={failed}");
                Assert.True(client.State != ConnectionState.Connected,
                    $"round {round}: zombie — State is Connected on a dead connection");
                Assert.True(client.State != ConnectionState.Reconnecting,
                    $"round {round}: stuck in Reconnecting (reconnect policy is disabled)");
                Assert.Null(client.Correlator);
                if (lastConnected != null)
                    Assert.True(IsDisposed(lastConnected), $"round {round}: a connected peer was never disposed");

                client.Dispose();
                listener.Stop();
            }
        }

        [Fact]
        public void Disconnect_WithReason_CarriesThatReason()
        {
            var client = new DuneClient();
            var pipeline = new DuneClientPipeline();
            client.Pipeline = pipeline;

            var conn = TestFactory.CreateMockConnection(TestFactory.CreateMockTransport(true).Object);
            var mock = new Moq.Mock<IPeer>();
            mock.Setup(p => p.IsConnected).Returns(true);
            mock.Setup(p => p.Connection).Returns(conn.Object);

            DisconnectReason? seen = null;
            client.PeerDisconnected += r => seen = r;

            InvokeOnPeerConnected(client, mock.Object);
            client.Disconnect(DisconnectReason.Kick); // local disconnect with a chosen reason

            Assert.Equal(DisconnectReason.Kick, seen);
            client.Dispose();
        }

        [Fact]
        public void RemoteFin_CarriesRemoteDisconnect()
        {
            var client = new DuneClient();
            var pipeline = new DuneClientPipeline();
            client.Pipeline = pipeline;

            var transport = TestFactory.CreateMockTransport(true);
            var conn = TestFactory.CreateMockConnection(transport.Object);
            var mock = new Moq.Mock<IPeer>();
            mock.Setup(p => p.IsConnected).Returns(true);
            mock.Setup(p => p.Connection).Returns(conn.Object);

            DisconnectReason? seen = null;
            client.PeerDisconnected += r => seen = r;

            InvokeOnPeerConnected(client, mock.Object);
            // The peer left: its transport's receive-failed report (graceful close) drives
            // the teardown, which must deliver RemoteDisconnect.
            transport.Raise(t => t.OnPacketReceiveFailed += null, transport.Object, TransportError.SocketDisconnected);

            Assert.Equal(DisconnectReason.RemoteDisconnect, seen);
            client.Dispose();
        }

        [Fact]
        public async Task GracefulClose_TransportReport_TearsDownPeerWithRemoteDisconnect()
        {
            // Real loopback: the server side closes gracefully (FIN). The client's transport
            // reports SocketDisconnected on its in-flight read and the teardown runs from that
            // report: exactly one PeerDisconnected with RemoteDisconnect, the peer removed
            // and disposed, state Disconnected.
            var (client, managed, _, listener, accepted) = await CreateConnectedClientAsync();

            var tcs = new TaskCompletionSource<DisconnectReason>(TaskCreationOptions.RunContinuationsAsynchronously);
            client.PeerDisconnected += r => tcs.TrySetResult(r);

            accepted.Client.Shutdown(SocketShutdown.Both);
            accepted.Close();

            var reason = await tcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(DisconnectReason.RemoteDisconnect, reason);
            Assert.Null(client.CurrentPeer);
            Assert.Equal(ConnectionState.Disconnected, client.State);
            Assert.True(IsDisposed(managed), "the torn-down peer must be disposed");

            client.Dispose();
            listener.Stop();
        }

        [Fact]
        public async Task HardReset_TransportReport_TearsDownPeerWithRemoteDisconnect()
        {
            // Real loopback: the server side aborts with an RST (it closes while unread data
            // is buffered). The client's transport reports SocketError on its in-flight read
            // and the same teardown runs: exactly one PeerDisconnected with RemoteDisconnect,
            // the peer removed and disposed, state Disconnected.
            var registry = new PacketRegistry();
            registry.RegisterHandler<ResetProbePacket>(0x009A, null!, _ => _ => { });
            var client = new DuneClient(registry);
            var pipeline = new DuneClientPipeline();
            client.Pipeline = pipeline;

            var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;

            var tcs = new TaskCompletionSource<IManagedPeer>(TaskCreationOptions.RunContinuationsAsynchronously);
            client.PeerConnected += peer => tcs.TrySetResult(peer);
            client.Connect("127.0.0.1", port);
            var managed = Assert.IsType<DuneManagedPeer>(await tcs.Task.WaitAsync(TimeSpan.FromSeconds(5)));
            var accepted = await listener.AcceptTcpClientAsync().WaitAsync(TimeSpan.FromSeconds(5));

            // Subscribe BEFORE triggering the disconnect: on loopback the RST can arrive
            // and the whole teardown (including the single PeerDisconnected) can complete
            // before this thread reaches the next statement — a late subscription would
            // miss the event and time out.
            var reasonTcs = new TaskCompletionSource<DisconnectReason>(TaskCreationOptions.RunContinuationsAsynchronously);
            client.PeerDisconnected += r => reasonTcs.TrySetResult(r);

            // Send a packet the server will never read, then abort: closing a socket with
            // unread data in its receive buffer makes the TCP stack send RST (an abort)
            // instead of a graceful FIN.
            var probe = new ResetProbePacket();
            var (segment, _) = managed.Peer.SerializeAndEncrypt(probe);
            managed.EnqueueSend(probe, segment.Value, probe.PacketSize);
            await Task.Delay(200); // ensure the bytes are buffered at the server before it aborts
            accepted.Close();

            var reason = await reasonTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(DisconnectReason.RemoteDisconnect, reason);
            Assert.Null(client.CurrentPeer);
            Assert.Equal(ConnectionState.Disconnected, client.State);
            Assert.True(IsDisposed(managed), "the torn-down peer must be disposed");

            client.Dispose();
            listener.Stop();
        }

        [Fact(Timeout = 30000)]
        public async Task Disconnect_RealListener_PeerObservesTermination()
        {
            // Client-initiated close against a real socket: the peer must observe
            // termination. The close kind is deliberately NOT asserted — whether
            // Close() delivers a FIN or an RST depends on whether a read happens to be
            // in flight, which is nondeterministic (dotnet/runtime#43385). Both
            // outcomes are accepted: 0 bytes (orderly FIN -> EOF) or a socket error
            // (abortive RST). The existing GracefulClose/HardReset pair demonstrates
            // both modes are observable; this is the client-initiated complement.
            var (client, _, _, listener, accepted) = await CreateConnectedClientAsync();

            // Arm the read BEFORE the disconnect so the observation covers both
            // orderings of read-start vs close.
            var buffer = new byte[64];
            var read = Task.Run(async () =>
            {
                try
                {
                    return await accepted.GetStream().ReadAsync(buffer.AsMemory()); // 0 == FIN -> EOF
                }
                catch (Exception)
                {
                    return -1; // abortive RST surfaces as a socket error
                }
            });

            int disconnects = 0;
            DisconnectReason? reason = null;
            client.PeerDisconnected += r => { Interlocked.Increment(ref disconnects); reason = r; };

            client.Disconnect();

            var observed = await read.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(observed == 0 || observed == -1, $"expected EOF (0) or abortive close (-1), observed {observed}");

            Assert.Equal(DisconnectReason.None, reason);
            Assert.Single(new[] { disconnects });
            Assert.Null(client.CurrentPeer);
            Assert.Equal(ConnectionState.Disconnected, client.State);

            accepted.Close();
            client.Dispose();
            listener.Stop();
        }

        // Minimal fire-and-forget packet for the hard-reset test (DuneClient.Tests has no
        // DemoPackets reference). Its only job is to put unread bytes in the server's
        // receive buffer before the abort.
        private sealed class ResetProbePacket : IPacket
        {
            public Segment segment { get; set; }
            public int PacketSize { get; set; }
            public ushort PacketId => 0x009A;

            public void WriteFieldsToBuffer(Span<byte> buffer, out int bytesWritten)
            {
                if (buffer.Length < 3)
                {
                    bytesWritten = 0;
                    return;
                }
                buffer[0] = 1;
                buffer[1] = 2;
                buffer[2] = 3;
                bytesWritten = 3;
            }

            public bool ReadFieldsFromBuffer(ReadOnlySpan<byte> buffer, int length) => length >= 3;
        }
    }
}
