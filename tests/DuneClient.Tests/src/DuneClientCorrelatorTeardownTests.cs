using System;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneApplication.RequestResponse;
using DuneApplication.RequestResponse.Interfaces;
using DuneClient;
using DunePresentation.Packet.Interfaces;
using DuneTransport.BufferManager;
using Xunit;

namespace DuneClient.Tests
{
    // Terminal dispose of a connected client must fail in-flight requests with the true
    // reason (ConnectionLost) through the canonical OnConnectionLost order — not
    // Cancelled (a bare Dispose). Real loopback is required: a mocked IPeer cannot
    // create the state under test (its SerializeAndEncrypt returns a null segment, so
    // SendRequest fails before the request ever becomes pending). The server side never
    // replies and never reads, so the request is genuinely in flight.
    public class DuneClientCorrelatorTeardownTests
    {
        private static async Task<(DuneClient client, TcpListener listener, TcpClient accepted)> CreateConnectedClientAsync()
        {
            var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;

            var client = new DuneClient();
            client.Pipeline = new DuneClientPipeline();

            var tcs = new TaskCompletionSource<IManagedPeer>(TaskCreationOptions.RunContinuationsAsynchronously);
            client.PeerConnected += peer => tcs.TrySetResult(peer);
            client.Connect("127.0.0.1", port);
            await tcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var accepted = await listener.AcceptTcpClientAsync().WaitAsync(TimeSpan.FromSeconds(5));
            return (client, listener, accepted);
        }

        [Fact(Timeout = 30000)]
        public async Task Dispose_FailsPendingRequestWithConnectionLost()
        {
            var (client, listener, accepted) = await CreateConnectedClientAsync();

            var correlator = client.Correlator;
            Assert.NotNull(correlator);

            var tcs = new TaskCompletionSource<CorrelationFailureReason>(TaskCreationOptions.RunContinuationsAsynchronously);
            correlator!.SendRequest<ProbeRequest, ProbeResponse>(
                new ProbeRequest(),
                TimeSpan.FromSeconds(10),
                r => { if (!r.Success) tcs.TrySetResult(r.FailureReason!.Value); });
            Assert.Equal(1, correlator.PendingCount);

            client.Dispose();

            var finished = await Task.WhenAny(tcs.Task, Task.Delay(TimeSpan.FromSeconds(10)));
            Assert.True(finished == tcs.Task, "the in-flight request must be failed by the dispose, not leak until the 10s timeout");
            Assert.Equal(CorrelationFailureReason.ConnectionLost, await tcs.Task);

            Assert.Null(client.CurrentPeer);
            Assert.Equal(ConnectionState.Disconnected, client.State);
            Assert.Equal(0, correlator.PendingCount);

            accepted.Close();
            listener.Stop();
        }

        [Fact(Timeout = 30000)]
        public async Task DisposeAsync_FailsPendingRequestWithConnectionLost()
        {
            var (client, listener, accepted) = await CreateConnectedClientAsync();

            var correlator = client.Correlator;
            Assert.NotNull(correlator);

            var tcs = new TaskCompletionSource<CorrelationFailureReason>(TaskCreationOptions.RunContinuationsAsynchronously);
            correlator!.SendRequest<ProbeRequest, ProbeResponse>(
                new ProbeRequest(),
                TimeSpan.FromSeconds(10),
                r => { if (!r.Success) tcs.TrySetResult(r.FailureReason!.Value); });
            Assert.Equal(1, correlator.PendingCount);

            await client.DisposeAsync();

            var finished = await Task.WhenAny(tcs.Task, Task.Delay(TimeSpan.FromSeconds(10)));
            Assert.True(finished == tcs.Task, "the in-flight request must be failed by the dispose, not leak until the 10s timeout");
            Assert.Equal(CorrelationFailureReason.ConnectionLost, await tcs.Task);

            Assert.Null(client.CurrentPeer);
            Assert.Equal(ConnectionState.Disconnected, client.State);
            Assert.Equal(0, correlator.PendingCount);

            accepted.Close();
            listener.Stop();
        }

        // Minimal correlated probe pair — DuneClient.Tests has no DemoPackets reference.
        // ProbeRequest is serialized over the real connection (its PacketId is never
        // registered: it is only ever sent, never received); ProbeResponse satisfies the
        // SendRequest constraint only — the server never responds, so it is never
        // deserialized.
        private sealed class ProbeRequest : IPacket, ICorrelatedPacket
        {
            public Segment segment { get; set; }
            public int PacketSize { get; set; }
            public int CorrelationId { get; set; }
            public ushort PacketId => 0x00C1;

            public void WriteFieldsToBuffer(Span<byte> buffer, out int bytesWritten)
            {
                if (buffer.Length < 1)
                {
                    bytesWritten = 0;
                    return;
                }
                buffer[0] = 1;
                bytesWritten = 1;
            }

            public bool ReadFieldsFromBuffer(ReadOnlySpan<byte> buffer, int length) => length >= 1;
        }

        private sealed class ProbeResponse : IPacket, ICorrelatedPacket
        {
            public Segment segment { get; set; }
            public int PacketSize { get; set; }
            public int CorrelationId { get; set; }
            public ushort PacketId => 0x00C2;

            public void WriteFieldsToBuffer(Span<byte> buffer, out int bytesWritten)
            {
                if (buffer.Length < 1)
                {
                    bytesWritten = 0;
                    return;
                }
                buffer[0] = 1;
                bytesWritten = 1;
            }

            public bool ReadFieldsFromBuffer(ReadOnlySpan<byte> buffer, int length) => length >= 1;
        }
    }
}
