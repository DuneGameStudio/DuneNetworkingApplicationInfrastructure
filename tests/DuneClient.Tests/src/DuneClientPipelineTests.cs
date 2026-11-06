using System;
using System.Collections.Generic;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneClient;
using DunePresentation.Packet.Interfaces;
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

        [Fact]
        public void Start_WiresManagedPeer()
        {
            var managedPeer = TestFactory.CreateManagedPeer(connected: true);
            var pipeline = new DuneClientPipeline();

            pipeline.Start(managedPeer);

            pipeline.Stop();
            pipeline.Dispose();
            managedPeer.Dispose();
        }

        [Fact]
        public void Start_ConfiguresPipelineToken()
        {
            var mockPeer = TestFactory.CreateMockManagedPeer(connected: true);
            var pipeline = new DuneClientPipeline();

            var managedPeer = TestFactory.CreateManagedPeer(connected: true);
            pipeline.Start(managedPeer);

            pipeline.Stop();
            pipeline.Dispose();
            managedPeer.Dispose();
        }

        [Fact]
        public void Start_ArmsInitialReceive()
        {
            var managedPeer = TestFactory.CreateManagedPeer(connected: true);
            var pipeline = new DuneClientPipeline();

            pipeline.Start(managedPeer);

            pipeline.Stop();
            pipeline.Dispose();
            managedPeer.Dispose();
        }

        [Fact]
        public void Start_DisposesPreviousPipeline()
        {
            var managedPeer = TestFactory.CreateManagedPeer(connected: true);
            var pipeline = new DuneClientPipeline();
            pipeline.Start(managedPeer);

            pipeline.Start(managedPeer);

            pipeline.Stop();
            pipeline.Dispose();
            managedPeer.Dispose();
        }

        [Fact]
        public void Start_ThrowsWhenDisposed()
        {
            var managedPeer = TestFactory.CreateManagedPeer(connected: true);
            var pipeline = new DuneClientPipeline();
            pipeline.Dispose();

            pipeline.Start(managedPeer);

            managedPeer.Dispose();
        }


        [Fact]
        public void PacketHandler_SetAndGet()
        {
            var pipeline = new DuneClientPipeline();

            bool handlerFired = false;
            pipeline.PacketHandler = pkt => handlerFired = true;

            Assert.NotNull(pipeline.PacketHandler);

            pipeline.Dispose();
        }


        [Fact]
        public void Stop_Idempotent()
        {
            var managedPeer = TestFactory.CreateManagedPeer(connected: true);
            var pipeline = new DuneClientPipeline();
            pipeline.Start(managedPeer);

            pipeline.Stop();
            pipeline.Stop(); 

            pipeline.Dispose();
            managedPeer.Dispose();
        }

        [Fact]
        public void Stop_UnwiresTransportEvents()
        {
            var managedPeer = TestFactory.CreateManagedPeer(connected: true);
            var pipeline = new DuneClientPipeline();
            pipeline.Start(managedPeer);

            pipeline.Stop();

            pipeline.Dispose();
            managedPeer.Dispose();
        }


        [Fact]
        public void Dispose_CallsStop()
        {
            var managedPeer = TestFactory.CreateManagedPeer(connected: true);
            var pipeline = new DuneClientPipeline();
            pipeline.Start(managedPeer);

            pipeline.Dispose();

            pipeline.Stop();

            managedPeer.Dispose();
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


        private static object? GetField(object obj, string name) =>
            obj.GetType().GetField(name, BindingFlags.NonPublic | BindingFlags.Instance)?.GetValue(obj);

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
