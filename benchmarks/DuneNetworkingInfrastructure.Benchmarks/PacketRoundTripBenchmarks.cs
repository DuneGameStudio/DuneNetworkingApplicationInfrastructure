using System.Net;
using System.Security.Cryptography;
using BenchmarkDotNet.Attributes;
using DuneNetworking;
using DuneNetworkingInfrastructure.Correlation;
using DuneNetworkingInfrastructure.Dispatch;
using DuneNetworkingInfrastructure.Packets;
using DuneNetworkingInfrastructure.Peers;
using DuneNetworkingInfrastructure.Security;

namespace DuneNetworkingInfrastructure.Benchmarks;

[MemoryDiagnoser]
public class PacketRoundTripBenchmarks : IDisposable
{
    private const int RoundTrips = 1_000;

    private ShardedWorkerDispatcher<EmptyApp> _plainServerDisp = null!;
    private DuneServer<EmptyApp> _plainServer = null!;
    private ShardedWorkerDispatcher<BenchClientState> _plainClientDisp = null!;
    private BenchClientState _plainState = null!;
    private DuneClient<BenchClientState> _plainClient = null!;

    private ShardedWorkerDispatcher<EmptyApp> _encServerDisp = null!;
    private DuneServer<EmptyApp> _encServer = null!;
    private ShardedWorkerDispatcher<BenchClientState> _encClientDisp = null!;
    private BenchClientState _encState = null!;
    private DuneClient<BenchClientState> _encClient = null!;

    private sealed class BenchClientState : IDisposable
    {
        public readonly AutoResetEvent Signal = new(false);
        public void Dispose() => Signal.Dispose();
    }

    private struct PingPacket : IPacket<PingPacket, EmptyApp>
    {
        public static ushort PacketId => 0x0001;
        public long Value;
        public int GetMaxByteCount() => 8;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt64(Value);
        public static bool TryRead(ref PacketReader reader, out PingPacket packet)
        {
            packet = default;
            return reader.TryReadInt64(out packet.Value);
        }
        public void Execute(DunePeer<EmptyApp> peer) => peer.Send(new PongPacket { Value = Value });
    }

    private struct PongPacket : IPacket<PongPacket, BenchClientState>
    {
        public static ushort PacketId => 0x0002;
        public long Value;
        public int GetMaxByteCount() => 8;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt64(Value);
        public static bool TryRead(ref PacketReader reader, out PongPacket packet)
        {
            packet = default;
            return reader.TryReadInt64(out packet.Value);
        }
        public void Execute(DunePeer<BenchClientState> peer) => peer.App.Signal.Set();
    }

    private struct CorrReq : ICorrelatedPacket<CorrReq, EmptyApp>
    {
        public static ushort PacketId => 0x0003;
        public int CorrelationId { get; set; }
        public long Value;
        public int GetMaxByteCount() => 8;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt64(Value);
        public static bool TryRead(ref PacketReader reader, out CorrReq packet)
        {
            packet = default;
            return reader.TryReadInt64(out packet.Value);
        }
        public void Execute(DunePeer<EmptyApp> peer) => peer.Reply(in this, new CorrResp { Value = Value });
    }

    private struct CorrResp : ICorrelatedPacketData<CorrResp>
    {
        public static ushort PacketId => 0x0004;
        public int CorrelationId { get; set; }
        public long Value;
        public int GetMaxByteCount() => 8;
        public bool TryWrite(ref PacketWriter writer) => writer.TryWriteInt64(Value);
        public static bool TryRead(ref PacketReader reader, out CorrResp packet)
        {
            packet = default;
            return reader.TryReadInt64(out packet.Value);
        }
    }

    [GlobalSetup]
    public void Setup()
    {
        var plainServerReg = new PacketRegistry<EmptyApp>().Register<PingPacket>().RegisterCorrelated<CorrReq>();
        _plainServerDisp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        _plainServer = new DuneServer<EmptyApp>(EmptyApp.Instance, plainServerReg, _plainServerDisp, new DuneServerOptions<EmptyApp>
        {
            BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
            Transport = new NetworkHostOptions { MaxConnections = 4, ReaperInterval = TimeSpan.Zero },
            CorrelationSweepInterval = TimeSpan.Zero,
        });
        _plainServer.Start();

        _plainState = new BenchClientState();
        _plainClientDisp = new ShardedWorkerDispatcher<BenchClientState>(workerCount: 1);
        var plainClientReg = new PacketRegistry<BenchClientState>().Register<PongPacket>().RegisterResponse<CorrResp>();
        _plainClient = new DuneClient<BenchClientState>(_plainState, plainClientReg, _plainClientDisp, new DuneClientOptions<BenchClientState>
        {
            RemoteEndPoint = _plainServer.BoundEndPoint!,
            Transport = new NetworkHostOptions { MaxConnections = 1, PreAllocatedConnections = 1, ReaperInterval = TimeSpan.Zero },
            CorrelationSweepInterval = TimeSpan.Zero,
            Reconnect = new ReconnectPolicy { Enabled = false },
        });
        _plainClient.ConnectAsync().GetAwaiter().GetResult();

        byte[] key = RandomNumberGenerator.GetBytes(32);
        byte[] salt = RandomNumberGenerator.GetBytes(12);
        var encServerReg = new PacketRegistry<EmptyApp>().Register<PingPacket>().RegisterCorrelated<CorrReq>();
        _encServerDisp = new ShardedWorkerDispatcher<EmptyApp>(workerCount: 1);
        _encServer = new DuneServer<EmptyApp>(EmptyApp.Instance, encServerReg, _encServerDisp, new DuneServerOptions<EmptyApp>
        {
            BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
            Transport = new NetworkHostOptions { MaxConnections = 4, ReaperInterval = TimeSpan.Zero },
            CipherFactory = (_, role) => new AesGcmPacketCipher(key, salt, role),
            CorrelationSweepInterval = TimeSpan.Zero,
        });
        _encServer.Start();

        _encState = new BenchClientState();
        _encClientDisp = new ShardedWorkerDispatcher<BenchClientState>(workerCount: 1);
        var encClientReg = new PacketRegistry<BenchClientState>().Register<PongPacket>().RegisterResponse<CorrResp>();
        _encClient = new DuneClient<BenchClientState>(_encState, encClientReg, _encClientDisp, new DuneClientOptions<BenchClientState>
        {
            RemoteEndPoint = _encServer.BoundEndPoint!,
            Transport = new NetworkHostOptions { MaxConnections = 1, PreAllocatedConnections = 1, ReaperInterval = TimeSpan.Zero },
            CipherFactory = (_, role) => new AesGcmPacketCipher(key, salt, role),
            CorrelationSweepInterval = TimeSpan.Zero,
            Reconnect = new ReconnectPolicy { Enabled = false },
        });
        _encClient.ConnectAsync().GetAwaiter().GetResult();
    }

    [GlobalCleanup]
    public void Cleanup() => Dispose();

    public void Dispose()
    {
        Dispose(disposing: true);
        GC.SuppressFinalize(this);
    }

    protected virtual void Dispose(bool disposing)
    {
        if (disposing)
        {
            _plainClient?.Dispose();
            _plainServer?.Dispose();
            _plainClientDisp?.Dispose();
            _plainServerDisp?.Dispose();
            _plainState?.Dispose();

            _encClient?.Dispose();
            _encServer?.Dispose();
            _encClientDisp?.Dispose();
            _encServerDisp?.Dispose();
            _encState?.Dispose();
        }
    }

    [Benchmark(Baseline = true, OperationsPerInvoke = RoundTrips)]
    public void PlaintextPingPong()
    {
        DunePeer<BenchClientState> peer = _plainClient.Peer!;
        for (int i = 0; i < RoundTrips; i++)
        {
            peer.Send(new PingPacket { Value = i });
            _plainState.Signal.WaitOne();
        }
    }

    [Benchmark(OperationsPerInvoke = RoundTrips)]
    public void AesGcmPingPong()
    {
        DunePeer<BenchClientState> peer = _encClient.Peer!;
        for (int i = 0; i < RoundTrips; i++)
        {
            peer.Send(new PingPacket { Value = i });
            _encState.Signal.WaitOne();
        }
    }

    [Benchmark(OperationsPerInvoke = RoundTrips)]
    public async Task AesGcmCorrelatedRequestAsync()
    {
        DunePeer<BenchClientState> peer = _encClient.Peer!;
        for (int i = 0; i < RoundTrips; i++)
        {
            await peer.SendRequestAsync<CorrReq, CorrResp>(new CorrReq { Value = i }, TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        }
    }
}
