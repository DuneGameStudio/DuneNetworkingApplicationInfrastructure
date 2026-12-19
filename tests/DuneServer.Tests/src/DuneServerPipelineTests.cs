using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneApplication.Pipeline;
using DuneApplication.Session;
using DuneApplication.Session.Interfaces;
using DunePresentation.Packet;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer;
using DuneServer;
using DuneTestingHelpers;
using DuneTransport.BufferManager;
using Moq;
using Xunit;

namespace DuneServer.Tests
{
    public class DuneServerPipelineTests
    {
        private DuneServerPipeline CreatePipeline(
            IPeerManager? peerManager = null,
            ISessionManager? sessionManager = null,
            ISession? session = null,
            Func<Guid, IPacket, bool>? packetHandler = null)
        {
            peerManager ??= new DunePeerManager();
            sessionManager ??= new DuneSessionManager((DunePeerManager)peerManager);
            session ??= new DuneSession("default");
            return new DuneServerPipeline(peerManager, sessionManager, session, packetHandler);
        }

        private static object GetPrivateField(object obj, string fieldName)
        {
            var type = obj.GetType();
            while (type != null)
            {
                var field = type.GetField(fieldName, BindingFlags.NonPublic | BindingFlags.Instance);
                if (field != null)
                    return field.GetValue(obj)!;
                type = type.BaseType;
            }
            throw new MissingFieldException(obj.GetType().Name, fieldName);
        }


        [Fact]
        public void Constructor_CreatesChannels()
        {
            var pipeline = CreatePipeline();

            var deserializeChannel = GetPrivateField(pipeline, "_deserializeChannel") as Channel<ValueTuple<Guid, Segment>>;
            var processChannel = GetPrivateField(pipeline, "_processChannel") as Channel<ValueTuple<Guid, IPacket, Action<IPacket>>>;
            var serializeChannel = GetPrivateField(pipeline, "_serializeChannel") as Channel<ValueTuple<Guid, IPacket>>;

            Assert.NotNull(deserializeChannel);
            Assert.NotNull(processChannel);
            Assert.NotNull(serializeChannel);
        }

        [Fact]
        public void Constructor_TaskArrayInitialized()
        {
            var pipeline = CreatePipeline();

            var tasks = GetPrivateField(pipeline, "_pipelineTasks") as Task[];
            Assert.NotNull(tasks);
            Assert.Equal(4, tasks.Length);
            Assert.All(tasks, t => Assert.Null(t));
        }


        /// <summary>
        /// Four loops must be running and stay running: a task that faults out
        /// immediately is exactly what the old <c>Assert.False(t.IsCompleted)</c>
        /// could not see (read right after Start, nothing has had time to fail yet).
        /// The verdict is taken after Stop — each loop must have ended, and ended by
        /// cancellation, not by throwing.
        /// </summary>
        [Fact]
        public async Task Start_LaunchesFourLoops_AndTheyStayHealthy()
        {
            var pipeline = CreatePipeline();
            var peerServer = TestFactory.CreatePeerServerWithMockConnector();

            pipeline.Start(peerServer);

            var tasks = GetPrivateField(pipeline, "_pipelineTasks") as Task[];
            Assert.NotNull(tasks);
            Assert.Equal(4, tasks!.Length);
            Assert.All(tasks, t => Assert.NotNull(t));

            pipeline.Stop();
            pipeline.Dispose();

            for (int i = 0; i < tasks.Length; i++)
            {
                var t = tasks[i];
                // The same five seconds each loop had before, and losing that race is the failure:
                // all four come out on their own once Stop closes the queues, so a loop still
                // running is a loop that ignored the stop.
                await Task.WhenAny(t, Task.Delay(TimeSpan.FromSeconds(5)));
                Assert.True(t.IsCompleted, $"loop {i} did not exit on Stop");
                Assert.False(t.IsFaulted, $"loop {i} ended by throwing: {t.Exception?.GetBaseException().Message}");
            }
        }

        [Fact]
        public void Start_WiresPeerServerEvents_TheAcceptPumpKeepsRunning()
        {
            // Storing the reference is the least of the claim: the wiring must make
            // the connection event feed the accept pump, or the server accepts one
            // client and then stops answering the phone.
            var connector = TestFactory.CreateMockServerConnector();
            connector.Setup(c => c.IsListening).Returns(true);
            var peerServer = TestFactory.CreatePeerServerWithMockConnector(connector: connector);
            var pipeline = CreatePipeline();

            int AcceptsArmed() => connector.Invocations
                .Count(i => i.Method.Name == "AcceptConnection");

            pipeline.Start(peerServer);
            pipeline.ArmAccept(); // the listener opened

            Assert.True(WaitUntil(() => AcceptsArmed() >= 1), "the accept pump never armed the first accept");

            // A client arrives (through the connector, as in production).
            var transport = TestFactory.CreateMockTransport();
            var connection = TestFactory.CreateMockConnection(transport.Object);
            connector.Raise(c => c.OnClientConnected += null, connection.Object);

            Assert.True(WaitUntil(() => AcceptsArmed() >= 2, 5000),
                "the accept pump did not re-arm after a connection — the second client would never be accepted");

            var storedPeerServer = GetPrivateField(pipeline, "_peerServer");
            Assert.Same(peerServer, storedPeerServer);

            pipeline.Stop();
            pipeline.Dispose();
        }

        /// <summary>
        /// A second <see cref="DuneServerPipeline.Start"/> is refused. "Refused" has to mean the
        /// pipeline was left exactly as it was: the assignment of the listener used to happen
        /// BEFORE the once-only check, so a second Start carrying a different PeerServer re-pointed
        /// the field at a listener its loops were never hooked to. Stop() then detached the handlers
        /// of a listener that had never fed this pipeline, and left the handlers of the one that had
        /// attached permanently. A null listener is a bug in the caller and says so even when the
        /// Start is refused.
        /// </summary>
        [Fact]
        public void Start_WhenAlreadyStarted_LeavesTheFirstListenerInPlace()
        {
            var pipeline = CreatePipeline();
            var first = TestFactory.CreatePeerServerWithMockConnector();
            var second = TestFactory.CreatePeerServerWithMockConnector();

            pipeline.Start(first);
            pipeline.Start(second);
            Assert.Throws<ArgumentNullException>(() => pipeline.Start(null!));

            Assert.Same(first, GetPrivateField(pipeline, "_peerServer"));

            pipeline.Stop();
            pipeline.Dispose();
        }

        /// <summary>
        /// <see cref="DuneServerPipeline.ArmAccept"/> promises one permission to the accept pump and
        /// idempotence on top of it. Two callers granting at the same instant used to be able to
        /// both read an empty semaphore and both release into it, and a one-permit semaphore THROWS
        /// at the second (SemaphoreFullException) — on the accept-completion thread, inside the
        /// server. The grants are hammered from several threads to walk that window; the assertion is
        /// that nothing throws and that the semaphore never ends up holding more than the one
        /// permission it models.
        /// </summary>
        [Fact]
        public void ArmAccept_GrantedFromSeveralThreads_NeverThrows_AndGrantsOne()
        {
            var pipeline = CreatePipeline();
            var semaphore = (SemaphoreSlim)GetPrivateField(pipeline, "_acceptSemaphore");

            // No Start here on purpose: a running pump would take each permission as it arrived and
            // the window this walks would never open. Unstarted, every grant is this test's to make.
            //
            // The callers are a standing crew crossing a barrier twice per round, which is the only
            // way to get sixteen threads inside the window between reading the count and releasing:
            // the window is tens of nanoseconds, and a thread that has to be started, woken or
            // scheduled is microseconds away from it. The barrier also makes a double lap impossible,
            // so the test always knows exactly whose grants it is counting.
            const int threads = 16;
            const int rounds = 20000;
            var syncWindow = TimeSpan.FromSeconds(5);
            var failures = new ConcurrentQueue<Exception>();
            using var barrier = new Barrier(threads + 1);

            var crew = new Thread[threads];
            for (int i = 0; i < threads; i++)
            {
                crew[i] = new Thread(() =>
                {
                    for (int round = 0; round < rounds; round++)
                    {
                        if (!barrier.SignalAndWait(syncWindow)) return;
                        try { pipeline.ArmAccept(); }
                        catch (Exception ex) { failures.Enqueue(ex); }
                        if (!barrier.SignalAndWait(syncWindow)) return;
                    }
                }) { IsBackground = true };
                crew[i].Start();
            }

            try
            {
                for (int round = 0; round < rounds; round++)
                {
                    Assert.False(semaphore.Wait(0),
                        "a permission was already outstanding before the round began, so this round "
                        + "would be granting into a semaphore the test does not control");

                    Assert.True(barrier.SignalAndWait(TimeSpan.FromSeconds(30)), "the crew never started the round");
                    Assert.True(barrier.SignalAndWait(TimeSpan.FromSeconds(30)), "a caller never finished its grant");

                    // Drained into the failure text, which also keeps the text from being built when
                    // there is nothing to report: xUnit evaluates the message argument whether or not
                    // the assertion fails.
                    while (failures.TryDequeue(out var leaked))
                        Assert.Fail($"round {round}: ArmAccept threw "
                            + $"{leaked.GetType().Name}: {leaked.Message}");

                    Assert.True(semaphore.CurrentCount <= 1,
                        $"round {round}: {semaphore.CurrentCount} permissions outstanding — the pump "
                        + "would run that many accepts off one opened listener");

                    // Back to the empty semaphore the next round starts from.
                    while (semaphore.Wait(0)) { }
                }
            }
            finally
            {
                foreach (var caller in crew) caller.Join(TimeSpan.FromSeconds(30));
                pipeline.Dispose();
            }
        }

        private static bool WaitUntil(Func<bool> condition, int timeoutMs = 2000)
        {
            var deadline = DateTime.UtcNow.AddMilliseconds(timeoutMs);
            while (!condition())
            {
                if (DateTime.UtcNow >= deadline) return false;
                Thread.Sleep(1);
            }
            return true;
        }


        [Fact]
        public void StopAsync_CancelsTokenAndCompletesChannels()
        {
            var pipeline = CreatePipeline();
            var peerServer = TestFactory.CreatePeerServerWithMockConnector();
            pipeline.Start(peerServer);

            var stopTask = pipeline.StopAsync();

            var shutdownCts = GetPrivateField(pipeline, "_pipelineShutdownCts") as CancellationTokenSource;
            Assert.NotNull(shutdownCts);
            Assert.True(shutdownCts.Token.IsCancellationRequested);

            foreach (var fieldName in new[] { "_deserializeChannel", "_processChannel", "_serializeChannel" })
            {
                var channel = GetPrivateField(pipeline, fieldName);
                var writer = channel!.GetType().GetProperty("Writer")?.GetValue(channel);
                var tryWriteMethod = writer!.GetType().GetMethod("TryWrite");
                var elemType = writer.GetType().GetGenericArguments()[0];
                var dummyValue = elemType.IsValueType ? Activator.CreateInstance(elemType)! : null!;
#pragma warning disable CS8600, CS8604
                var result = tryWriteMethod!.Invoke(writer, new object[] { dummyValue });
#pragma warning restore CS8600, CS8604
                // `is false` rather than an unbox: reflection hands back a boxed bool or null, and a
                // null here means the reflection walked off the shape — worth saying in the message
                // instead of failing with an InvalidCastException that mentions neither.
                Assert.True(result is false,
                    $"Channel '{fieldName}' writer should be completed after Stop() (TryWrite returned {(result is null ? "null — reflection did not find a real TryWrite" : result.ToString())})");
            }

            pipeline.Dispose();
        }

        [Fact]
        public async Task StopAsync_WaitsForAllTasks()
        {
            var pipeline = CreatePipeline();
            var peerServer = TestFactory.CreatePeerServerWithMockConnector();
            pipeline.Start(peerServer);

            var stopTask = pipeline.StopAsync();

            await Task.WhenAny(stopTask, Task.Delay(TimeSpan.FromSeconds(5)));
            Assert.True(stopTask.IsCompleted, "StopAsync did not finish within 5 s");
            Assert.False(stopTask.IsFaulted, $"StopAsync threw: {stopTask.Exception?.GetBaseException().Message}");

            pipeline.Dispose();
        }

        [Fact]
        public void Stop_PreservesPeerServerReference()
        {
            var pipeline = CreatePipeline();
            var peerServer = TestFactory.CreatePeerServerWithMockConnector();
            pipeline.Start(peerServer);

            pipeline.Stop();

            var storedPeerServer = GetPrivateField(pipeline, "_peerServer");
            Assert.Same(peerServer, storedPeerServer);

            pipeline.Dispose();
        }

        [Fact]
        public void Stop_Idempotent()
        {
            var pipeline = CreatePipeline();
            var peerServer = TestFactory.CreatePeerServerWithMockConnector();
            pipeline.Start(peerServer);

            pipeline.Stop();
            pipeline.Stop();

            var stopRequested = GetPrivateField(pipeline, "_stopRequested");
            Assert.Equal(1, stopRequested);

            pipeline.Dispose();
        }


        [Fact]
        public void EnqueueDeserialize_WritesToDeserializeChannel()
        {
            var pipeline = CreatePipeline();
            var segment = TestFactory.CreateSegment(new byte[100], new bool[1]);
            var peerId = Guid.NewGuid();

            pipeline.EnqueueDeserialize(peerId, segment);

            var deserializeChannel = GetPrivateField(pipeline, "_deserializeChannel") as Channel<ValueTuple<Guid, Segment>>;
            Assert.NotNull(deserializeChannel);
            Assert.True(deserializeChannel.Reader.TryRead(out var item));
            Assert.Equal(peerId, item.Item1);
            Assert.Equal(segment, item.Item2);

            pipeline.Dispose();
        }

        [Fact]
        public void EnqueueDeserialize_ChannelCompleted_ReleasesSegment()
        {
            var pipeline = CreatePipeline();
            var peerServer = TestFactory.CreatePeerServerWithMockConnector();
            pipeline.Start(peerServer);
            pipeline.Stop(); 

            var tracker = new bool[1];
            var segment = TestFactory.CreateSegment(new byte[100], tracker);

            pipeline.EnqueueDeserialize(Guid.NewGuid(), segment);

            Assert.True(tracker[0]);

            pipeline.Dispose();
        }

        [Fact]
        public void EnqueueSerialize_WritesToSerializeChannel()
        {
            var pipeline = CreatePipeline();
            var packet = TestFactory.CreateMockPacket();
            var peerId = Guid.NewGuid();

            pipeline.EnqueueSerialize(peerId, packet.Object);

            var serializeChannel = GetPrivateField(pipeline, "_serializeChannel") as Channel<ValueTuple<Guid, IPacket>>;
            Assert.NotNull(serializeChannel);
            Assert.True(serializeChannel.Reader.TryRead(out var item));
            Assert.Equal(peerId, item.Item1);
            Assert.Same(packet.Object, item.Item2);

            pipeline.Dispose();
        }


        [Fact]
        public void WirePeer_ConfiguresPeerWithToken()
        {
            var peerManager = new DunePeerManager();
            var sessionManager = new DuneSessionManager(peerManager);
            var session = new DuneSession("default");
            var pipeline = new DuneServerPipeline(peerManager, sessionManager, session);
            var peer = TestFactory.CreateManagedPeer();

            pipeline.WirePeer(peer);

            var shutdownCts = GetPrivateField(pipeline, "_pipelineShutdownCts") as CancellationTokenSource;
            Assert.NotNull(shutdownCts);

            var peerTokenField = peer.GetType().GetField("_pipelineToken", BindingFlags.NonPublic | BindingFlags.Instance);
            Assert.NotNull(peerTokenField);
            var peerTokenValue = peerTokenField.GetValue(peer);
            Assert.NotNull(peerTokenValue);
            var peerToken = (CancellationToken)peerTokenValue;

            Assert.Equal(shutdownCts.Token, peerToken);

            pipeline.Dispose();
        }

        [Fact]
        public void Dispose_CancelsAndDisposesCts()
        {
            var pipeline = CreatePipeline();
            var shutdownCts = GetPrivateField(pipeline, "_pipelineShutdownCts") as CancellationTokenSource;
            Assert.NotNull(shutdownCts);

            var token = shutdownCts.Token;

            pipeline.Dispose();

            Assert.True(token.IsCancellationRequested);

            pipeline.Dispose();
        }

        [Fact]
        public void Dispose_Idempotent()
        {
            var pipeline = CreatePipeline();

            pipeline.Dispose();
            pipeline.Dispose();

            var disposed = GetPrivateField(pipeline, "_disposed");
            Assert.Equal(1, disposed);
        }


        [Fact]
        public void ReportDrop_SurfacesOnThePipelinesDropEvent()
        {
            // The pipeline's drop event is the application's only view of lost traffic, and the send
            // engine reports into it from outside these loops. The forwarding entry point is what
            // makes one view out of both places, so it has to actually raise.
            var pipeline = CreatePipeline();
            var captured = new List<PacketDropInfo>();
            pipeline.PacketDropped += info => captured.Add(info);

            var packet = new Mock<IPacket>();
            var peerId = Guid.NewGuid();
            pipeline.ReportDrop(new PacketDropInfo(peerId, packet.Object, PacketDropDirection.Outbound,
                PacketDropReason.SendDeclined, transportFailure: DuneTransport.Transport.TransportError.PacketTooLarge));

            var drop = Assert.Single(captured);
            Assert.Equal(peerId, drop.PeerId);
            Assert.Equal(PacketDropReason.SendDeclined, drop.Reason);
            Assert.Equal(DuneTransport.Transport.TransportError.PacketTooLarge, drop.TransportFailure);
            Assert.Same(packet.Object, drop.Packet);

            pipeline.Dispose();
        }
    }
}
