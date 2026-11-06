using System;
using System.Collections.Generic;
using System.Reflection;
using System.Threading.Channels;
using DuneApplication.Pipeline;
using DuneTransport.BufferManager;
using DuneTransport.Transport.Interface;
using DuneTestingHelpers;
using Xunit;

namespace DuneClient.Tests
{
    public class DuneClientPipelineDropTests
    {
        private static void SetField(object obj, string name, object? value)
        {
            var field = obj.GetType().GetField(name, BindingFlags.NonPublic | BindingFlags.Instance)
                ?? throw new InvalidOperationException($"{name} not found");
            field.SetValue(obj, value);
        }

        private static void InvokeOnPacketReceived(DuneClientPipeline pipeline, ITransport transport, Segment segment)
        {
            var method = pipeline.GetType().GetMethod("OnPacketReceived", BindingFlags.NonPublic | BindingFlags.Instance)
                ?? throw new InvalidOperationException("OnPacketReceived not found");
            method.Invoke(pipeline, new object[] { transport, segment });
        }

        [Fact]
        public void OnPacketReceived_ProcessChannelFull_ReleasesSegment_RaisesQueueFullEvent()
        {
            var managed = TestFactory.CreateManagedPeer(connected: true);
            var pipeline = new DuneClientPipeline();

            var channel = Channel.CreateBounded<Segment>(new BoundedChannelOptions(1)
            { SingleReader = true, SingleWriter = false, FullMode = BoundedChannelFullMode.Wait });
            Assert.True(channel.Writer.TryWrite(TestFactory.CreateSegment(new byte[64]))); 
            SetField(pipeline, "_processChannel", channel);
            SetField(pipeline, "_managedPeer", managed);

            var drops = new List<PacketDropInfo>();
            pipeline.PacketDropped += d => drops.Add(d);

            var tracker = new bool[1];
            var segment = TestFactory.CreateSegment(new byte[64], tracker);

            InvokeOnPacketReceived(pipeline, managed.Peer.Connection.Transport, segment);

            Assert.True(tracker[0]);
            Assert.Single(drops);
            Assert.Equal(PacketDropDirection.Inbound, drops[0].Direction);
            Assert.Equal(PacketDropReason.QueueFull, drops[0].Reason);
            Assert.Equal(managed.PeerId, drops[0].PeerId);
            Assert.Null(drops[0].Packet);

            pipeline.Stop();
            pipeline.Dispose();
            managed.Dispose();
        }

        [Fact]
        public void OnPacketReceived_ChannelNull_RaisesPipelineStoppedEvent()
        {
            var managed = TestFactory.CreateManagedPeer(connected: true);
            var pipeline = new DuneClientPipeline();
            SetField(pipeline, "_managedPeer", managed);

            var drops = new List<PacketDropInfo>();
            pipeline.PacketDropped += d => drops.Add(d);

            var tracker = new bool[1];

            InvokeOnPacketReceived(pipeline, managed.Peer.Connection.Transport, TestFactory.CreateSegment(new byte[64], tracker));

            Assert.True(tracker[0]);
            Assert.Single(drops);
            Assert.Equal(PacketDropDirection.Inbound, drops[0].Direction);
            Assert.Equal(PacketDropReason.PipelineStopped, drops[0].Reason);
            Assert.Equal(managed.PeerId, drops[0].PeerId);

            pipeline.Dispose();
            managed.Dispose();
        }
    }
}
