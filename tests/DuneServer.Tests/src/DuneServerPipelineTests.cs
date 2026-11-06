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
using DuneApplication.RequestResponse;
using DuneApplication.RequestResponse.Interfaces;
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


        [Fact]
        public void Start_LaunchesFourTasks()
        {
            var pipeline = CreatePipeline();
            var peerServer = TestFactory.CreatePeerServerWithMockConnector();

            pipeline.Start(peerServer);

            var tasks = GetPrivateField(pipeline, "_pipelineTasks") as Task[];
            Assert.NotNull(tasks);
            Assert.All(tasks, t =>
            {
                Assert.NotNull(t);
                Assert.False(t.IsCompleted);
            });

            pipeline.Stop();
            pipeline.Dispose();
        }

        [Fact]
        public void Start_WiresPeerServerEvents()
        {
            var pipeline = CreatePipeline();
            var peerServer = TestFactory.CreatePeerServerWithMockConnector();

            pipeline.Start(peerServer);

            var storedPeerServer = GetPrivateField(pipeline, "_peerServer");
            Assert.Same(peerServer, storedPeerServer);

            pipeline.Stop();
            pipeline.Dispose();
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
                Assert.False((bool)result, $"Channel '{fieldName}' writer should be completed after Stop()");
            }

            pipeline.Dispose();
        }

        [Fact]
        public void StopAsync_WaitsForAllTasks()
        {
            var pipeline = CreatePipeline();
            var peerServer = TestFactory.CreatePeerServerWithMockConnector();
            pipeline.Start(peerServer);

            var stopTask = pipeline.StopAsync();

            Assert.True(stopTask.Wait(TimeSpan.FromSeconds(5)));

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
        public void Stop_CleanupAllCorrelators()
        {
            var peerManager = new DunePeerManager();
            var sessionManager = new DuneSessionManager(peerManager);
            var session = new DuneSession("default");
            var pipeline = new DuneServerPipeline(peerManager, sessionManager, session);
            var peerServer = TestFactory.CreatePeerServerWithMockConnector();

            var managed = TestFactory.CreateManagedPeer();
            peerManager.AddPeer(managed);

            var correlator = pipeline.GetOrCreateCorrelator(managed.PeerId);
            Assert.NotNull(correlator);

            pipeline.Stop();

            var manager = GetPrivateField(pipeline, "_correlatorManager") as DuneCorrelatorManager;
            Assert.NotNull(manager);
            Assert.Null(manager.TryGetCorrelator(managed.PeerId));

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
        public void GetOrCreateCorrelator_CreatesCorrelatorForPeer()
        {
            var peerManager = new DunePeerManager();
            var sessionManager = new DuneSessionManager(peerManager);
            var session = new DuneSession("default");
            var pipeline = new DuneServerPipeline(peerManager, sessionManager, session);

            var managed = TestFactory.CreateManagedPeer();
            peerManager.AddPeer(managed);

            var correlator = pipeline.GetOrCreateCorrelator(managed.PeerId);

            Assert.NotNull(correlator);
            pipeline.Dispose();
        }

        [Fact]
        public void GetOrCreateCorrelator_ReturnsExistingCorrelator()
        {
            var peerManager = new DunePeerManager();
            var sessionManager = new DuneSessionManager(peerManager);
            var session = new DuneSession("default");
            var pipeline = new DuneServerPipeline(peerManager, sessionManager, session);

            var managed = TestFactory.CreateManagedPeer();
            peerManager.AddPeer(managed);

            var correlator1 = pipeline.GetOrCreateCorrelator(managed.PeerId);
            var correlator2 = pipeline.GetOrCreateCorrelator(managed.PeerId);

            Assert.Same(correlator1, correlator2);
            pipeline.Dispose();
        }

        [Fact]
        public void GetOrCreateCorrelator_WiresExternalSendCallback()
        {
            var peerManager = new DunePeerManager();
            var sessionManager = new DuneSessionManager(peerManager);
            var session = new DuneSession("default");
            var pipeline = new DuneServerPipeline(peerManager, sessionManager, session);

            var managed = TestFactory.CreateManagedPeer();
            peerManager.AddPeer(managed);

            var correlator = pipeline.GetOrCreateCorrelator(managed.PeerId) as RequestCorrelator;

            Assert.NotNull(correlator);
            Assert.NotNull(correlator!.ExternalSendCallback);

            pipeline.Dispose();
        }

        [Fact]
        public void GetOrCreateCorrelator_PeerNotConnected_ReturnsNull()
        {
            var peerManager = new DunePeerManager();
            var sessionManager = new DuneSessionManager(peerManager);
            var session = new DuneSession("default");
            var pipeline = new DuneServerPipeline(peerManager, sessionManager, session);

            var peer = TestFactory.CreateMockManagedPeer(connected: false);
            peerManager.AddPeer(peer.Object);

            var correlator = pipeline.GetOrCreateCorrelator(peer.Object.PeerId);

            Assert.Null(correlator);

            pipeline.Dispose();
        }

        [Fact]
        public void RemoveCorrelator_RemovesAndDisposesCorrelator()
        {
            var peerManager = new DunePeerManager();
            var sessionManager = new DuneSessionManager(peerManager);
            var session = new DuneSession("default");
            var pipeline = new DuneServerPipeline(peerManager, sessionManager, session);

            var managed = TestFactory.CreateManagedPeer();
            peerManager.AddPeer(managed);

            var correlator = pipeline.GetOrCreateCorrelator(managed.PeerId);
            Assert.NotNull(correlator);

            pipeline.RemoveCorrelator(managed.PeerId);

            var manager = GetPrivateField(pipeline, "_correlatorManager") as DuneCorrelatorManager;
            Assert.NotNull(manager);
            Assert.Null(manager.TryGetCorrelator(managed.PeerId));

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
    }
}
