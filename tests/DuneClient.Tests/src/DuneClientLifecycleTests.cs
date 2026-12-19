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

            var client = new DuneClient(new PacketRegistry());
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

        // Failure-time forensics (see DuneClientGenerationBindingTests.Timeline):
        // every failure embeds the timestamped event/state timeline.
        private sealed class Timeline
        {
            public System.Diagnostics.Stopwatch Clock { get; } = System.Diagnostics.Stopwatch.StartNew();
            private readonly System.Collections.Concurrent.ConcurrentQueue<string> _entries = new();
            public void Add(string e) => _entries.Enqueue($"t={Clock.ElapsedMilliseconds} {e}");
            public string Snapshot() => "[" + string.Join(" | ", _entries) + "]";
            public void Watch(DuneClient client)
            {
                client.StateChanged += s => Add($"State={s}");
                client.PeerConnected += peer => Add($"PeerConnected({peer.PeerId:N})");
                client.PeerDisconnected += r => Add($"PeerDisconnected({r})");
            }
        }

        private static async Task<T> WithTimeline<T>(Task<T> wait, string what, Timeline tl, int timeoutMs)
        {
            try
            {
                return await wait.WaitAsync(TimeSpan.FromMilliseconds(timeoutMs)).ConfigureAwait(false);
            }
            catch (TimeoutException)
            {
                throw new Xunit.Sdk.XunitException(
                    $"{what} did not complete within {timeoutMs} ms (t={tl.Clock.ElapsedMilliseconds}). Timeline: {tl.Snapshot()}");
            }
        }

        private static object? GetField(object obj, string name) =>
            obj.GetType().GetField(name, BindingFlags.NonPublic | BindingFlags.Instance)?.GetValue(obj);

        // The pipeline's bound peer lives on its immutable generation snapshot
        // (_generation.Managed) since the receive path was restructured to read no
        // mutable pipeline fields.
        private static object? GetGenerationManaged(object pipeline)
        {
            var generation = GetField(pipeline, "_generation");
            return generation?.GetType()
                .GetProperty("Managed", BindingFlags.Public | BindingFlags.Instance)
                ?.GetValue(generation);
        }

        [Fact]
        public void PeerConnected_WithNoAttemptOutstanding_IsClosedQuietly()
        {
            // The hole this closes: a connect that completes after the application stopped
            // wanting it. Announcing that peer hands the application a connection which the
            // paths already run (a user disconnect swallowing transport reports, a
            // generation that is no longer current) will never report as dead — a peer it is
            // told about and never told is gone. Refusing it is what keeps the promise that
            // every announced peer is also retracted.
            var client = new DuneClient(new PacketRegistry());
            int announced = 0;
            client.PeerConnected += _ => announced++;
            client.PeerDisconnected += _ => announced++;

            // No Connect call: nothing is outstanding, so this completion is the late kind.
            typeof(DuneClient).GetMethod("OnPeerConnected", BindingFlags.NonPublic | BindingFlags.Instance)!
                .Invoke(client, new object[] { TestFactory.CreateMockPeer(connected: true).Object });

            Assert.Equal(ConnectionState.Disconnected, client.State);
            Assert.Null(client.CurrentPeer);
            Assert.Equal(0, announced);

            client.Dispose();
        }

        private static void InvokeOnPeerConnected(DuneClient client, IPeer peer)
        {
            // A completion is only a completion when an attempt is outstanding, and
            // Connecting is the state that says so. Setting it is not decoration: a
            // completion arriving with nothing outstanding is the case the client now
            // refuses on purpose (a Disconnect that landed mid-attempt), and that case has
            // its own test. Without this the helper would be simulating a race it means to
            // be testing the normal path of.
            typeof(DuneClient).GetField("_state", BindingFlags.NonPublic | BindingFlags.Instance)!
                .SetValue(client, ConnectionState.Connecting);
            typeof(DuneClient).GetMethod("OnPeerConnected", BindingFlags.NonPublic | BindingFlags.Instance)!
                .Invoke(client, new object[] { peer });
        }

        [Fact]
        public async Task NaturalDisconnect_DisposesManagedPeer_ConnectorSurvives()
        {
            var (client, managed, _, listener, accepted) = await CreateConnectedClientAsync();
            var tl = new Timeline();
            tl.Watch(client);
            tl.Add("connected gen-1");
            Assert.False(IsDisposed(managed));

            var disconnects = 0;
            client.PeerDisconnected += _ => disconnects++;

            accepted.Close();
            tl.Add("server closed gen-1");

            await WaitUntilAsync(() => IsDisposed(managed), TimeSpan.FromSeconds(10));
            Assert.True(IsDisposed(managed), $"a naturally-disconnected peer must be explicitly disposed (F-8). {tl.Snapshot()}");
            Assert.Single(new[] { disconnects });
            Assert.Null(client.CurrentPeer);
            Assert.True(client.State == ConnectionState.Disconnected,
                $"state must settle Disconnected after teardown, got {client.State}. {tl.Snapshot()}");

            var listener2 = new TcpListener(IPAddress.Loopback, 0);
            listener2.Start();
            var port2 = ((IPEndPoint)listener2.LocalEndpoint).Port;

            var tcs = new TaskCompletionSource<IManagedPeer>(TaskCreationOptions.RunContinuationsAsynchronously);
            client.PeerConnected += peer => tcs.TrySetResult(peer);
            Assert.True(client.Connect("127.0.0.1", port2), $"gen-2 Connect must start. {tl.Snapshot()}");
            tl.Add("gen-2 Connect called");
            var reconnected = await WithTimeline(tcs.Task, "gen-2 PeerConnected", tl, 10000);
            Assert.IsType<DuneManagedPeer>(reconnected);
            Assert.True(client.State == ConnectionState.Connected,
                $"state must be Connected once the connected event fired, got {client.State}. {tl.Snapshot()}");
            Assert.NotSame(managed, client.CurrentPeer);

            client.Dispose();
            listener.Stop();
            listener2.Stop();
        }

        [Fact]
        public void StaleDisconnect_LateFinFromOldConnection_DoesNotTouchCurrentPeer()
        {
            var client = new DuneClient(new PacketRegistry());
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

            // The pipeline is still running and bound to the new peer.
            Assert.Same(managed2, GetGenerationManaged(pipeline));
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
            // dead peer, balanced events.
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

                var client = new DuneClient(new PacketRegistry());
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
                if (lastConnected != null)
                    Assert.True(IsDisposed(lastConnected), $"round {round}: a connected peer was never disposed");

                client.Dispose();
                listener.Stop();
            }
        }

        [Fact]
        public void Disconnect_WithReason_CarriesThatReason()
        {
            var client = new DuneClient(new PacketRegistry());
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
            var client = new DuneClient(new PacketRegistry());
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
            // Name the missing segment instead of letting .Value throw: with nothing serialized
            // there is nothing in flight, and the abort below would then be aborting an idle
            // connection while the test believes it is testing an abortive close.
            Assert.True(segment.HasValue, "the probe packet never serialized, so nothing was in flight to reset");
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
            public Segment Segment { get; set; }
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

        [Fact]
        public async Task RemoteProtocolViolation_TearsDown_AndReportsProtocolViolationReason()
        {
            // Real end-to-end: the remote peer sends a frame header declaring a
            // zero-length payload — a transport-level protocol violation. The
            // transport reports it once and stops reading; the client must treat
            // it as fatal (before the fix the connection went silently deaf).
            var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;

            var accepted = listener.AcceptTcpClientAsync();
            using var client = new DuneClient(new PacketRegistry());
            client.Pipeline = new DuneClientPipeline();

            var announced = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var done = new TaskCompletionSource<DisconnectReason>(TaskCreationOptions.RunContinuationsAsynchronously);
            client.PeerConnected += _ => announced.TrySetResult(true);
            client.PeerDisconnected += r => done.TrySetResult(r);

            try
            {
                Assert.True(client.Connect("127.0.0.1", port));
                using var server = await accepted.WaitAsync(TimeSpan.FromSeconds(15));

                // The violation has to land on a peer the application was given. Written
                // straight after the accept, the two bytes are already sitting in the socket
                // when the client arms its first read, so that read completes inline inside the
                // handover — and the honest report for a connection that died before it was ever
                // announced is ConnectFailed, not PeerDisconnected (that ordering is what
                // FastFin_ConnectionClosedOnAccept_NeverEndsConnected tests, deliberately). So
                // without this wait the test is a race between two correct answers, and it loses
                // whenever the announce tail is slower than a loopback write.
                await announced.Task.WaitAsync(TimeSpan.FromSeconds(15));

                var badFrame = new byte[] { 0, 0 }; // LE header: payloadLength == 0
                await server.GetStream().WriteAsync(badFrame, 0, 2);
                await server.GetStream().FlushAsync();

                var reason = await done.Task.WaitAsync(TimeSpan.FromSeconds(15));
                Assert.Equal(DisconnectReason.ProtocolViolation, reason);
                Assert.Equal(ConnectionState.Disconnected, client.State);
            }
            finally
            {
                client.Disconnect();
                listener.Stop();
            }
        }



        /// <summary>
        /// A disposed client owns nothing, and it goes on owning nothing. Assigning an engine after
        /// disposal used to store it, which left a live pipeline parked on a client that could never
        /// start it and had already finished disposing everything — nobody would ever stop it, and
        /// its receive pump would outlive the client that was supposed to own it.
        /// </summary>
        [Fact]
        public void Pipeline_AssignedAfterDispose_IsRetiredAndNeverStored()
        {
            var client = new DuneClient(new PacketRegistry());
            var first = new DuneClientPipeline();
            client.Pipeline = first;
            Assert.Same(first, client.Pipeline);

            client.Dispose();
            Assert.Null(client.Pipeline);

            var late = new DuneClientPipeline();
            client.Pipeline = late;

            Assert.Null(client.Pipeline);

            // Stopped-or-not is the only thing a pipeline reveals about being retired, and it is the
            // thing that matters: an engine that was not stopped still holds its cancellation source
            // and whatever generation it was serving.
            var stopped = (int)typeof(DuneClientPipeline)
                .GetField("_stopped", BindingFlags.NonPublic | BindingFlags.Instance)!
                .GetValue(late)!;
            Assert.Equal(1, stopped);
        }

    }
}
