using System;
using System.Collections.Generic;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Pipeline;
using DuneApplication.Peer.Interfaces;
using DuneClient;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer.Interfaces;
using DuneTransport.BufferManager;
using DuneTransport.Transport;
using DuneTransport.Transport.Interface;
using DuneTestingHelpers;
using Moq;
using Xunit;

namespace DuneClient.Tests
{
    public class DuneClientPipelineTests
    {
        // (Most of the tests in this file used to have no assertion at all: they
        // called Start/Stop/Dispose and relied on "it did not throw". Their names
        // claimed wiring, arming, detaching and token behaviour, none of which was
        // observed. Each one now asserts the thing its name says, against the mock
        // transport the managed peer wraps.)

        private sealed class Rig : IDisposable
        {
            public readonly Mock<ITransport> Transport;
            public readonly Mock<IPeer> Peer;
            public readonly DuneManagedPeer Managed;

            public Rig(bool connected = true)
            {
                Transport = TestFactory.CreateMockTransport(connected);
                var connection = TestFactory.CreateMockConnection(Transport.Object);
                Peer = new Mock<IPeer>();
                Peer.Setup(p => p.IsConnected).Returns(connected);
                Peer.Setup(p => p.Connection).Returns(connection.Object);
                Managed = new DuneManagedPeer(Peer.Object);
            }

            public void Dispose() => Managed.Dispose();
        }

        private static object? GetField(object obj, string name)
        {
            var type = obj.GetType();
            while (type != null)
            {
                var field = type.GetField(name, BindingFlags.NonPublic | BindingFlags.Instance);
                if (field != null) return field.GetValue(obj);
                type = type.BaseType;
            }
            return null;
        }

        /// <summary>Draining happens on the loop's thread, so waiting for it is part
        /// of the assertion — sleeping a fixed amount would only look deterministic.</summary>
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

        private static Task? ProcessTaskOf(DuneClientPipeline pipeline) => GetField(pipeline, "_processTask") as Task;

        private static CancellationToken TokenOf(DuneClientPipeline pipeline)
        {
            var generation = GetField(pipeline, "_generation");
            var tokenProperty = generation!.GetType().GetProperty("Token");
            return (CancellationToken)tokenProperty!.GetValue(generation)!;
        }

        [Fact]
        public void Start_WiresTheTransport_QueuesPacketsAndReArms()
        {
            using var rig = new Rig();
            var pipeline = new DuneClientPipeline();

            var drops = new System.Collections.Concurrent.ConcurrentQueue<PacketDropInfo>();
            pipeline.PacketDropped += d => drops.Enqueue(d);

            pipeline.Start(rig.Managed);
            rig.Transport.Verify(t => t.ReceiveAsync(), Times.Once); // the initial arm

            var segment = TestFactory.CreateSegment(new byte[8], new bool[1]);
            rig.Transport.Raise(t => t.OnPacketReceived += null, rig.Transport.Object, segment);

            // Delivery re-arms the receive so the next packet can arrive.
            rig.Transport.Verify(t => t.ReceiveAsync(), Times.Exactly(2));

            // And the segment travelled the rest of the way: it was queued, read by
            // the processing loop and decoded — this mock peer decrypts nothing, so
            // the honest outcome is an inbound Rejected report for THIS peer.
            Assert.True(WaitUntil(() => !drops.IsEmpty), "the queued packet never reached the processing loop");
            var drop = drops.ToArray()[0];
            Assert.Equal(PacketDropDirection.Inbound, drop.Direction);
            Assert.Equal(PacketDropReason.Rejected, drop.Reason);
            Assert.Equal(rig.Managed.PeerId, drop.PeerId);

            pipeline.Stop();
            pipeline.Dispose();
        }

        [Fact]
        public void Start_ConfiguresTheManagedPeerWithTheGenerationToken()
        {
            using var rig = new Rig();
            var pipeline = new DuneClientPipeline();

            pipeline.Start(rig.Managed);

            var peerToken = (CancellationToken)GetField(rig.Managed, "_pipelineToken")!;
            Assert.True(peerToken.CanBeCanceled, "Start must hand the peer a cancellable token");
            Assert.Equal(TokenOf(pipeline), peerToken); // the same token the generation runs on

            pipeline.Stop();

            Assert.True(peerToken.IsCancellationRequested,
                "Stop must cancel the token the peer was configured with");
            pipeline.Dispose();
        }

        [Fact]
        public void Start_ArmsTheInitialReceive()
        {
            using var rig = new Rig();
            var pipeline = new DuneClientPipeline();

            pipeline.Start(rig.Managed);

            rig.Transport.Verify(t => t.ReceiveAsync(), Times.Once); // exactly one initial arm

            pipeline.Stop();
            pipeline.Dispose();
        }

        [Fact]
        public void Start_RetiresThePreviousGeneration_OldTransportCannotTouchThePipeline()
        {
            using var oldRig = new Rig();
            using var newRig = new Rig();
            var pipeline = new DuneClientPipeline();

            var drops = new List<PacketDropInfo>();
            pipeline.PacketDropped += info => { lock (drops) drops.Add(info); };

            pipeline.Start(oldRig.Managed);
            pipeline.Start(newRig.Managed); // reconnect

            var released = new bool[1];
            var staleSegment = TestFactory.CreateSegment(new byte[8], released);

            // A callback from the retired connection: its delegates were detached, so
            // it reaches neither the live pipeline nor its own queue.
            oldRig.Transport.Raise(t => t.OnPacketReceived += null, oldRig.Transport.Object, staleSegment);

            Assert.False(released[0]);          // nothing was consumed by the old generation
            Assert.Empty(drops);                     // and nothing is reported against it either
            newRig.Transport.Verify(t => t.ReceiveAsync(), Times.Once); // the live one is untouched
            oldRig.Transport.Verify(t => t.ReceiveAsync(), Times.Once); // the retired one was not re-armed

            pipeline.Stop();
            pipeline.Dispose();
        }

        [Fact]
        public void Start_AfterDispose_IsIgnored()
        {
            // (Named "Start_ThrowsWhenDisposed" while calling Start with no
            // Assert.Throws at all — the opposite of what it claimed. The contract is
            // the other way round: a disposed pipeline ignores Start.)
            using var rig = new Rig();
            var pipeline = new DuneClientPipeline();
            pipeline.Dispose();

            pipeline.Start(rig.Managed);

            rig.Transport.Verify(t => t.ReceiveAsync(), Times.Never);
            Assert.Null(ProcessTaskOf(pipeline)); // no loop was started
        }

        [Fact]
        public async Task PacketHandler_ReceivesDeliveredPackets()
        {
            using var rig = new Rig();
            var pipeline = new DuneClientPipeline();

            var packet = TestFactory.CreateMockPacket(packetId: 7).Object;
            rig.Peer.Setup(p => p.DecryptAndDeserialize(It.IsAny<Segment>()))
                .Returns((((packet, (Action<IPacket>)(_ => { })), DunePresentation.Packet.PacketError.None)));

            var delivered = new TaskCompletionSource<IPacket>(TaskCreationOptions.RunContinuationsAsynchronously);
            pipeline.PacketHandler = p => delivered.TrySetResult(p);

            pipeline.Start(rig.Managed);

            var released = new bool[1];
            var segment = TestFactory.CreateSegment(new byte[8], released);
            rig.Transport.Raise(t => t.OnPacketReceived += null, rig.Transport.Object, segment);

            // Awaited, with the deadline kept as the assertion. Reading the handler's argument
            // with an await rather than .Result is not ceremony: .Result on a task that had not
            // finished would block this thread, which is the thing the whole test shape avoids.
            await Task.WhenAny(delivered.Task, Task.Delay(TimeSpan.FromSeconds(5)));
            Assert.True(delivered.Task.IsCompleted, "the handler never saw the packet");
            Assert.Same(packet, await delivered.Task);

            // A decoded packet's segment was already returned inside the library's
            // Deserialize — so the pipeline must NOT release it a second time (a
            // double release puts a live slot back in the pool). This mock peer does
            // not release anything itself, so the flag is the pipeline's doing only.
            Assert.False(WaitUntil(() => released[0], 200), "the pipeline double-released a decoded segment");

            pipeline.Stop();
            pipeline.Dispose();
        }

        [Fact]
        public async Task Stop_Idempotent()
        {
            using var rig = new Rig();
            var pipeline = new DuneClientPipeline();
            pipeline.Start(rig.Managed);

            var processTask = ProcessTaskOf(pipeline);
            Assert.NotNull(processTask);

            pipeline.Stop();
            pipeline.Stop(); // the second is a no-op, not a throw

            await Task.WhenAny(processTask!, Task.Delay(TimeSpan.FromSeconds(5)));
            Assert.True(processTask!.IsCompleted, "the loop did not exit after Stop");
            Assert.False(processTask.IsFaulted, $"the loop ended by throwing: {processTask.Exception?.GetBaseException().Message}");
            pipeline.Dispose();
        }

        [Fact]
        public void Stop_UnwiresTransportEvents()
        {
            using var rig = new Rig();
            var pipeline = new DuneClientPipeline();
            pipeline.Start(rig.Managed);

            pipeline.Stop();

            var released = new bool[1];
            var segment = TestFactory.CreateSegment(new byte[8], released);
            var handlerRan = false;
            pipeline.PacketHandler = _ => handlerRan = true;

            rig.Transport.Raise(t => t.OnPacketReceived += null, rig.Transport.Object, segment);

            Assert.False(handlerRan, "a stopped pipeline still delivered");
            // The detached callback owns its segment: the pipeline never took it.
            Assert.False(released[0]);
            // Only the initial arm was ever issued.
            rig.Transport.Verify(t => t.ReceiveAsync(), Times.Once);

            pipeline.Dispose();
        }


        [Fact]
        public async Task Dispose_StopsThePipeline()
        {
            using var rig = new Rig();
            var pipeline = new DuneClientPipeline();
            pipeline.Start(rig.Managed);

            var processTask = ProcessTaskOf(pipeline);
            var token = TokenOf(pipeline);
            Assert.NotNull(processTask);

            pipeline.Dispose();

            await Task.WhenAny(processTask!, Task.Delay(TimeSpan.FromSeconds(5)));
            Assert.True(processTask!.IsCompleted, "Dispose must end the loop");
            Assert.False(processTask.IsFaulted, $"the loop ended by throwing: {processTask.Exception?.GetBaseException().Message}");
            Assert.True(token.IsCancellationRequested, "Dispose must cancel the generation token");
            pipeline.Stop(); // still safe afterwards
        }

        [Fact]
        public void Dispose_Idempotent()
        {
            var pipeline = new DuneClientPipeline();
            pipeline.Dispose();
            pipeline.Dispose(); 
        }

        [Fact]
        public void Dispose_WithoutStart_NoException()
        {
            var pipeline = new DuneClientPipeline();
            pipeline.Dispose();
        }


        [Fact]
        public async Task Start_AfterStop_RestartsAndSecondStopStopsIt()
        {
            var pipeline = new DuneClientPipeline();
            var peer1 = TestFactory.CreateManagedPeer(connected: true);
            var peer2 = TestFactory.CreateManagedPeer(connected: true);

            pipeline.Start(peer1);
            await pipeline.StopAsync().WaitAsync(TimeSpan.FromSeconds(3));

            pipeline.Start(peer2);

            // Start/Stop is a re-entrant pair: Start must reset the one-shot stop flag,
            // or the second Stop is a no-op and this await hangs on the restarted loop.
            await pipeline.StopAsync().WaitAsync(TimeSpan.FromSeconds(3));

            var processTask = GetField(pipeline, "_processTask") as Task;
            Assert.NotNull(processTask);
            Assert.True(processTask!.IsCompleted, "the restarted process loop must have exited");

            pipeline.Dispose();
            peer1.Dispose();
            peer2.Dispose();
        }

        [Fact]
        public void StartStop_ConcurrentFromTwoThreads_NoExceptions()
        {
            var managed = TestFactory.CreateManagedPeer(connected: true);
            var pipeline = new DuneClientPipeline();
            var exceptions = new List<Exception>();
            const int iterations = 500;

            var startThread = new Thread(() =>
            {
                try
                {
                    for (int i = 0; i < iterations; i++) pipeline.Start(managed);
                }
                catch (Exception ex) { lock (exceptions) exceptions.Add(ex); }
            }) { IsBackground = true };

            var stopThread = new Thread(() =>
            {
                try
                {
                    for (int i = 0; i < iterations; i++) pipeline.Stop();
                }
                catch (Exception ex) { lock (exceptions) exceptions.Add(ex); }
            }) { IsBackground = true };

            startThread.Start();
            stopThread.Start();
            Assert.True(startThread.Join(TimeSpan.FromSeconds(30)));
            Assert.True(stopThread.Join(TimeSpan.FromSeconds(30)));

            // Start swaps the CTS (Dispose + new) and Stop cancels the field's CTS.
            // Without mutual exclusion a Stop reads the old reference between the swap
            // and throws ObjectDisposedException on a raw thread.
            Assert.Empty(exceptions);

            pipeline.Dispose();
            managed.Dispose();
        }
    }
}
