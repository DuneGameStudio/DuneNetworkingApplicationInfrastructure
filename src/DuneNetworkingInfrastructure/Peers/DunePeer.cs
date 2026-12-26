using System.Diagnostics;
using System.Net;
using DuneNetworking;
using DuneNetworkingInfrastructure.Correlation;
using DuneNetworkingInfrastructure.Packets;
using DuneNetworkingInfrastructure.Security;

namespace DuneNetworkingInfrastructure.Peers;

/// <summary>
/// Application-facing handle for a connected peer, providing zero-copy sends, typed replies,
/// bidirectional request/response correlation, mid-connection encryption upgrade, and session membership.
/// </summary>
/// <typeparam name="TApp">Application state/context type.</typeparam>
public sealed class DunePeer<TApp>
{
    private const int CipherNone = 0;
    private const int CipherActivating = 1;
    private const int CipherActive = 2;
    private const int CipherDisposed = 3;

    private readonly NetworkHost? _host;
    private readonly int _maxPayloadLength;
    private readonly int _maxPendingRequests;
    private readonly int _maxConsecutiveSendDrops;
    private readonly bool _disconnectOnInvalidInbound;
    private readonly Action<DunePeer<TApp>>? _onPeerConnected;
    private readonly Action<DunePeer<TApp>, DisconnectReason>? _onPeerDisconnected;
    private readonly Action<PacketDropInfo>? _onPacketDropped;
    private readonly long _connectedTicks;
    private readonly Lock _sendLock = new();

    private IPacketCipher? _inboundCipher;
    private IPacketCipher? _outboundCipher;
    private int _cipherState;
    private RequestCorrelator? _correlator;
    private PeerSession<TApp>? _currentSession;
    private int _consecutiveSendDrops;
    private int _isConnected;
    private int _disconnectRequested;
    private int _connectedEnqueued;

    internal DunePeer(
        NetworkHost? host,
        ConnectionHandle handle,
        EndPoint? remoteEndPoint,
        TApp app,
        int maxPayloadLength,
        int maxPendingRequests,
        int maxConsecutiveSendDrops,
        bool disconnectOnInvalidInbound,
        IPacketCipher? initialCipher,
        Action<DunePeer<TApp>>? onPeerConnected,
        Action<DunePeer<TApp>, DisconnectReason>? onPeerDisconnected,
        Action<PacketDropInfo>? onPacketDropped)
    {
        _host = host;
        Handle = handle;
        RemoteEndPoint = remoteEndPoint;
        App = app;
        _maxPayloadLength = maxPayloadLength;
        _maxPendingRequests = maxPendingRequests;
        _maxConsecutiveSendDrops = maxConsecutiveSendDrops;
        _disconnectOnInvalidInbound = disconnectOnInvalidInbound;
        _onPeerConnected = onPeerConnected;
        _onPeerDisconnected = onPeerDisconnected;
        _onPacketDropped = onPacketDropped;
        _connectedTicks = Stopwatch.GetTimestamp();
        _isConnected = 1;

        if (initialCipher is not null)
        {
            _inboundCipher = initialCipher;
            _outboundCipher = initialCipher;
            _cipherState = CipherActive;
        }
    }

    /// <summary>Gets the ABA-safe Layer 1 connection handle.</summary>
    public ConnectionHandle Handle { get; }

    /// <summary>Gets the shared application context.</summary>
    public TApp App { get; }

    /// <summary>Gets or sets user-owned per-peer state (lock-free when accessed only from per-peer sequential handlers).</summary>
    public object? UserState { get; set; }

    /// <summary>Gets the remote endpoint of this peer, if available.</summary>
    public EndPoint? RemoteEndPoint { get; }

    /// <summary>Gets how long this peer has been connected.</summary>
    public TimeSpan Uptime => Stopwatch.GetElapsedTime(_connectedTicks);

    /// <summary>Gets a value indicating whether the underlying transport connection is still active.</summary>
    public bool IsConnected => Volatile.Read(ref _isConnected) != 0;

    internal bool IsDisconnectRequested => Volatile.Read(ref _disconnectRequested) != 0;

    internal bool ConnectedEnqueued => Volatile.Read(ref _connectedEnqueued) != 0;

    internal void MarkConnectedEnqueued() => Volatile.Write(ref _connectedEnqueued, 1);

    internal void ClearConnectedEnqueued() => Volatile.Write(ref _connectedEnqueued, 0);

    /// <summary>Gets a value indicating whether an <see cref="IPacketCipher"/> is currently active on this peer.</summary>
    public bool IsEncrypted => Volatile.Read(ref _cipherState) == CipherActive;

    /// <summary>Gets the session/room this peer currently belongs to, if any.</summary>
    public PeerSession<TApp>? CurrentSession => Volatile.Read(ref _currentSession);

    internal IPacketCipher? InboundCipher => Volatile.Read(ref _inboundCipher);

    internal IPacketCipher? OutboundCipher => Volatile.Read(ref _outboundCipher);

    internal bool HasCorrelator => Volatile.Read(ref _correlator) is not null;

    /// <summary>
    /// Serializes (and encrypts, if active) a fire-and-forget packet directly into Layer 1's pinned outbound buffer.
    /// Thread-safe from any thread.
    /// </summary>
    public SendStatus Send<TPacket>(in TPacket packet)
        where TPacket : IPacketData<TPacket>
    {
        SendStatus status;
        bool serializeFailed;
        bool encryptFailed;
        bool disconnectForBackpressure = false;

        using (_sendLock.EnterScope())
        {
            if (_host is null || !IsConnected)
            {
                status = SendStatus.Closed;
                serializeFailed = false;
                encryptFailed = false;
            }
            else
            {
                IPacketCipher? cipher = Volatile.Read(ref _outboundCipher);
                int reserveBytes = ComputeReserveBytes(headerBytes: 2, packet.GetMaxByteCount(), cipher?.OverheadBytes ?? 0);

                var writer = new PacketFrameWriter<TPacket>(in packet, cipher);
                status = _host.TrySend(Handle, reserveBytes, ref writer);
                serializeFailed = writer.SerializeFailed;
                encryptFailed = writer.EncryptFailed;
                disconnectForBackpressure = UpdateConsecutiveSendDropsLocked(status);
            }
        }

        HandleSendOutcome(status, TPacket.PacketId, serializeFailed, encryptFailed, disconnectForBackpressure);
        return status;
    }

    /// <summary>
    /// Packs multiple outbound packets into a single framed message (and a single cipher call when encryption is active)
    /// directly inside the pinned outbound buffer with zero heap allocations when <paramref name="write"/> is a <see langword="static"/> lambda.
    /// Strict per-peer FIFO order is preserved relative to all other sends.
    /// </summary>
    public SendStatus SendBatch<TState>(
        int maxBatchBytes,
        ref TState state,
        PacketBatchAction<TState> write)
    {
        ArgumentNullException.ThrowIfNull(write);

        if (maxBatchBytes <= 0)
        {
            ReportDrop(PacketDirection.Outbound, PacketDropReason.SerializeFailed, PacketBatchWriter.BatchPacketId);
            return SendStatus.InvalidLength;
        }

        SendStatus status;
        bool serializeFailed;
        bool encryptFailed;
        bool disconnectForBackpressure = false;

        using (_sendLock.EnterScope())
        {
            if (_host is null || !IsConnected)
            {
                status = SendStatus.Closed;
                serializeFailed = false;
                encryptFailed = false;
            }
            else
            {
                IPacketCipher? cipher = Volatile.Read(ref _outboundCipher);
                int reserveBytes = ComputeReserveBytes(headerBytes: 4, maxBatchBytes, cipher?.OverheadBytes ?? 0);

                var writer = new PacketBatchFrameWriter<TState>(ref state, write, cipher);
                status = _host.TrySend(Handle, reserveBytes, ref writer);
                serializeFailed = writer.SerializeFailed;
                encryptFailed = writer.EncryptFailed;
                disconnectForBackpressure = UpdateConsecutiveSendDropsLocked(status);
            }
        }

        HandleSendOutcome(status, PacketBatchWriter.BatchPacketId, serializeFailed, encryptFailed, disconnectForBackpressure);
        return status;
    }

    /// <summary>
    /// Packs multiple outbound packets into a single framed message (and a single cipher call when encryption is active)
    /// directly inside the pinned outbound buffer. Strict per-peer FIFO order is preserved relative to all other sends.
    /// </summary>
    public SendStatus SendBatch(int maxBatchBytes, PacketBatchAction write)
    {
        ArgumentNullException.ThrowIfNull(write);

        if (maxBatchBytes <= 0)
        {
            ReportDrop(PacketDirection.Outbound, PacketDropReason.SerializeFailed, PacketBatchWriter.BatchPacketId);
            return SendStatus.InvalidLength;
        }

        SendStatus status;
        bool serializeFailed;
        bool encryptFailed;
        bool disconnectForBackpressure = false;

        using (_sendLock.EnterScope())
        {
            if (_host is null || !IsConnected)
            {
                status = SendStatus.Closed;
                serializeFailed = false;
                encryptFailed = false;
            }
            else
            {
                IPacketCipher? cipher = Volatile.Read(ref _outboundCipher);
                int reserveBytes = ComputeReserveBytes(headerBytes: 4, maxBatchBytes, cipher?.OverheadBytes ?? 0);

                var writer = new PacketBatchSimpleFrameWriter(write, cipher);
                status = _host.TrySend(Handle, reserveBytes, ref writer);
                serializeFailed = writer.SerializeFailed;
                encryptFailed = writer.EncryptFailed;
                disconnectForBackpressure = UpdateConsecutiveSendDropsLocked(status);
            }
        }

        HandleSendOutcome(status, PacketBatchWriter.BatchPacketId, serializeFailed, encryptFailed, disconnectForBackpressure);
        return status;
    }

    /// <summary>Replies to an incoming correlated request using the request's correlation ID.</summary>
    public SendStatus Reply<TRequest, TResponse>(in TRequest request, in TResponse response)
        where TRequest : ICorrelatedPacketData<TRequest>
        where TResponse : ICorrelatedPacketData<TResponse> =>
        Reply(request.CorrelationId, in response);

    /// <summary>Replies to an incoming correlated request using a captured correlation ID (ideal for async responders).</summary>
    public SendStatus Reply<TResponse>(int correlationId, in TResponse response)
        where TResponse : ICorrelatedPacketData<TResponse>
    {
        int wireCorrelationId = (correlationId & RequestCorrelator.IdMask) | RequestCorrelator.ReplyBit;
        SendStatus status;
        bool serializeFailed;
        bool encryptFailed;
        bool disconnectForBackpressure = false;

        using (_sendLock.EnterScope())
        {
            if (_host is null || !IsConnected)
            {
                status = SendStatus.Closed;
                serializeFailed = false;
                encryptFailed = false;
            }
            else
            {
                IPacketCipher? cipher = Volatile.Read(ref _outboundCipher);
                int reserveBytes = ComputeReserveBytes(headerBytes: 6, response.GetMaxByteCount(), cipher?.OverheadBytes ?? 0);

                var writer = new CorrelatedFrameWriter<TResponse>(in response, wireCorrelationId, cipher);
                status = _host.TrySend(Handle, reserveBytes, ref writer);
                serializeFailed = writer.SerializeFailed;
                encryptFailed = writer.EncryptFailed;
                disconnectForBackpressure = UpdateConsecutiveSendDropsLocked(status);
            }
        }

        HandleSendOutcome(status, TResponse.PacketId, serializeFailed, encryptFailed, disconnectForBackpressure);
        return status;
    }

    /// <summary>
    /// Server-side atomic handshake upgrade: enables inbound decryption BEFORE transmitting
    /// <paramref name="response"/> in plaintext, and switches outbound encryption atomically under the
    /// per-peer send lock so no concurrent send can leak plaintext after the upgrade response or use
    /// a rolled-back cipher on send failure.
    /// Ownership of <paramref name="cipher"/> transfers to this peer if and only if <see cref="SendStatus.Queued"/>
    /// is returned; on any other status or exception the peer rolls back and leaves disposal to the caller.
    /// </summary>
    public SendStatus ReplyAndEnableEncryption<TRequest, TResponse>(
        in TRequest request,
        in TResponse response,
        IPacketCipher cipher)
        where TRequest : ICorrelatedPacketData<TRequest>
        where TResponse : ICorrelatedPacketData<TResponse>
    {
        ArgumentNullException.ThrowIfNull(cipher);

        int wireCorrelationId = (request.CorrelationId & RequestCorrelator.IdMask) | RequestCorrelator.ReplyBit;
        SendStatus status = SendStatus.Closed;
        bool serializeFailed = false;
        bool encryptFailed = false;
        bool disconnectForBackpressure = false;
        bool disposeCipherOutsideLock = false;

        using (_sendLock.EnterScope())
        {
            if (_host is not null && IsConnected)
            {
                // Compute reserve size and construct the frame writer BEFORE transitioning _cipherState
                // so a throwing GetMaxByteCount() cannot wedge the peer in CipherActivating.
                int reserveBytes = ComputeReserveBytes(headerBytes: 6, response.GetMaxByteCount(), overheadBytes: 0);
                var writer = new CorrelatedFrameWriter<TResponse>(in response, wireCorrelationId, activeCipher: null);

                int prevCipherState = Interlocked.CompareExchange(ref _cipherState, CipherActivating, CipherNone);
                if (prevCipherState == CipherDisposed)
                {
                    status = SendStatus.Closed;
                }
                else if (prevCipherState != CipherNone)
                {
                    throw new InvalidOperationException("Encryption is already active or activating.");
                }
                else
                {
                    bool completed = false;
                    Volatile.Write(ref _inboundCipher, cipher);

                    try
                    {
                        status = _host.TrySend(Handle, reserveBytes, ref writer);
                        serializeFailed = writer.SerializeFailed;
                        encryptFailed = writer.EncryptFailed;
                        disconnectForBackpressure = UpdateConsecutiveSendDropsLocked(status);
                        completed = true;
                    }
                    finally
                    {
                        if (completed && status == SendStatus.Queued)
                        {
                            Volatile.Write(ref _outboundCipher, cipher);
                            if (Interlocked.CompareExchange(ref _cipherState, CipherActive, CipherActivating) != CipherActivating)
                            {
                                // Disconnect raced after the upgrade reply was queued; ownership transferred, so dispose here.
                                Volatile.Write(ref _inboundCipher, null);
                                Volatile.Write(ref _outboundCipher, null);
                                disposeCipherOutsideLock = true;
                            }
                        }
                        else
                        {
                            // Send failed or writer threw; ownership remains with caller, roll back cipher state cleanly.
                            Volatile.Write(ref _inboundCipher, null);
                            Interlocked.CompareExchange(ref _cipherState, CipherNone, CipherActivating);
                        }
                    }
                }
            }
        }

        if (disposeCipherOutsideLock)
        {
            cipher.Dispose();
        }

        HandleSendOutcome(status, TResponse.PacketId, serializeFailed, encryptFailed, disconnectForBackpressure);
        return status;
    }

    /// <summary>
    /// Client-side (or symmetric barrier) one-time encryption activation on a plaintext connection.
    /// Ownership of <paramref name="cipher"/> transfers to this peer if and only if <see langword="true"/> is returned;
    /// when <see langword="false"/> is returned the caller retains ownership.
    /// </summary>
    public bool EnableEncryption(IPacketCipher cipher)
    {
        ArgumentNullException.ThrowIfNull(cipher);

        using (_sendLock.EnterScope())
        {
            if (!IsConnected || IsDisconnectRequested)
            {
                return false;
            }

            int prevCipherState = Interlocked.CompareExchange(ref _cipherState, CipherActivating, CipherNone);
            if (prevCipherState == CipherDisposed)
            {
                return false;
            }

            if (prevCipherState != CipherNone)
            {
                throw new InvalidOperationException("Encryption is already active or activating.");
            }

            Volatile.Write(ref _inboundCipher, cipher);
            Volatile.Write(ref _outboundCipher, cipher);

            if (Interlocked.CompareExchange(ref _cipherState, CipherActive, CipherActivating) != CipherActivating)
            {
                Volatile.Write(ref _inboundCipher, null);
                Volatile.Write(ref _outboundCipher, null);
                return false;
            }

            return true;
        }
    }

    /// <summary>
    /// Sends a correlated request and returns a pooled zero-allocation <see cref="ValueTask{TResult}"/>
    /// that completes with the matching typed response or failure reason.
    /// </summary>
    public ValueTask<CorrelationResult<TResponse>> SendRequestAsync<TRequest, TResponse>(
        TRequest request,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
        where TRequest : ICorrelatedPacketData<TRequest>
        where TResponse : ICorrelatedPacketData<TResponse>
    {
        if (cancellationToken.IsCancellationRequested)
        {
            return ValueTask.FromResult(CorrelationResult<TResponse>.Failed(CorrelationFailure.Cancelled, TimeSpan.Zero));
        }

        if (_host is null || !IsConnected)
        {
            ReportDrop(PacketDirection.Outbound, PacketDropReason.PeerClosed, TRequest.PacketId);
            return ValueTask.FromResult(CorrelationResult<TResponse>.Failed(CorrelationFailure.ConnectionLost, TimeSpan.Zero, SendStatus.Closed));
        }

        RequestCorrelator correlator = GetOrCreateCorrelator();
        if (!correlator.TryRegisterValueTask<TResponse>(timeout, out int requestId, out PendingRequestNode<TResponse>? node, out CorrelationFailure failure))
        {
            return ValueTask.FromResult(CorrelationResult<TResponse>.Failed(failure, TimeSpan.Zero));
        }

        request.CorrelationId = requestId;
        if (cancellationToken.CanBeCanceled)
        {
            node!.AttachCancellation(cancellationToken);
            if (!node.IsPending)
            {
                return new ValueTask<CorrelationResult<TResponse>>(node, node.Version);
            }
        }

        SendStatus status;
        try
        {
            status = SendCorrelatedRequest(in request, requestId);
        }
        catch
        {
            node!.UnregisterCancellation();
            correlator.FailRegistration(requestId, node, CorrelationFailure.SendFailed, SendStatus.Closed);
            throw;
        }

        if (status != SendStatus.Queued)
        {
            correlator.FailRegistration(requestId, node!, CorrelationFailure.SendFailed, status);
        }

        return new ValueTask<CorrelationResult<TResponse>>(node!, node!.Version);
    }

    /// <summary>
    /// Sends a correlated request and invokes <paramref name="callback"/> when the response arrives or fails.
    /// </summary>
    public bool SendRequest<TRequest, TResponse>(
        TRequest request,
        TimeSpan timeout,
        Action<CorrelationResult<TResponse>> callback)
        where TRequest : ICorrelatedPacketData<TRequest>
        where TResponse : ICorrelatedPacketData<TResponse>
    {
        ArgumentNullException.ThrowIfNull(callback);

        if (_host is null || !IsConnected)
        {
            ReportDrop(PacketDirection.Outbound, PacketDropReason.PeerClosed, TRequest.PacketId);
            callback(CorrelationResult<TResponse>.Failed(CorrelationFailure.ConnectionLost, TimeSpan.Zero, SendStatus.Closed));
            return false;
        }

        RequestCorrelator correlator = GetOrCreateCorrelator();
        if (!correlator.TryRegisterCallback(timeout, callback, out int requestId, out CallbackPendingRequestNode<TResponse>? node, out CorrelationFailure failure))
        {
            callback(CorrelationResult<TResponse>.Failed(failure, TimeSpan.Zero));
            return false;
        }

        request.CorrelationId = requestId;
        SendStatus status;
        try
        {
            status = SendCorrelatedRequest(in request, requestId);
        }
        catch
        {
            correlator.FailRegistration(requestId, node!, CorrelationFailure.SendFailed, SendStatus.Closed);
            throw;
        }

        if (status != SendStatus.Queued)
        {
            correlator.FailRegistration(requestId, node!, CorrelationFailure.SendFailed, status);
            return false;
        }

        return true;
    }

    /// <summary>Aborts this peer connection immediately.</summary>
    public bool Disconnect(DisconnectReason reason = DisconnectReason.LocalDisconnect)
    {
        Volatile.Write(ref _disconnectRequested, 1);
        return _host is not null && _host.Disconnect(Handle, reason);
    }

    /// <summary>Drains all queued outbound frames before closing this peer connection cleanly.</summary>
    public bool DisconnectAfterFlush(DisconnectReason reason = DisconnectReason.LocalDisconnect)
    {
        Volatile.Write(ref _disconnectRequested, 1);
        return _host is not null && _host.DisconnectAfterFlush(Handle, reason);
    }

    internal void SetCurrentSession(PeerSession<TApp>? session) => Volatile.Write(ref _currentSession, session);

    internal void InvokeOnPeerConnected() => _onPeerConnected?.Invoke(this);

    internal void InvokeOnPeerDisconnected(DisconnectReason reason)
    {
        FailPendingCorrelations();
        _onPeerDisconnected?.Invoke(this, reason);
    }

    internal void FailPendingCorrelations() =>
        Volatile.Read(ref _correlator)?.FailAll(CorrelationFailure.ConnectionLost);

    internal void ReportDrop(PacketDirection direction, PacketDropReason reason, ushort packetId) =>
        _onPacketDropped?.Invoke(new PacketDropInfo(Handle, direction, reason, packetId));

    internal void ReportDeserializeFailed(ushort packetId)
    {
        ReportDrop(PacketDirection.Inbound, PacketDropReason.DeserializeFailed, packetId);
        if (_disconnectOnInvalidInbound)
        {
            Disconnect(DisconnectReason.ProtocolError);
        }
    }

    internal void CompleteCorrelatedResponse<TResponse>(int requestId, in TResponse response, ushort packetId)
    {
        RequestCorrelator? correlator = Volatile.Read(ref _correlator);
        if (correlator is null || !correlator.TryCompleteResponse(requestId, in response))
        {
            ReportDrop(PacketDirection.Inbound, PacketDropReason.UnmatchedCorrelation, packetId);
        }
    }

    internal void SweepCorrelator(long nowTicks) => Volatile.Read(ref _correlator)?.SweepExpired(nowTicks);

    internal void OnTransportDisconnected()
    {
        Volatile.Write(ref _isConnected, 0);

        int prevCipherState = Interlocked.Exchange(ref _cipherState, CipherDisposed);
        if (prevCipherState == CipherActive)
        {
            IPacketCipher? cipher = Interlocked.Exchange(ref _inboundCipher, null);
            Volatile.Write(ref _outboundCipher, null);
            cipher?.Dispose();
        }
    }

    private RequestCorrelator GetOrCreateCorrelator()
    {
        RequestCorrelator? existing = Volatile.Read(ref _correlator);
        if (existing is not null)
        {
            return existing;
        }

        var created = new RequestCorrelator(_maxPendingRequests);
        RequestCorrelator? prev = Interlocked.CompareExchange(ref _correlator, created, null);
        return prev ?? created;
    }

    private SendStatus SendCorrelatedRequest<TRequest>(in TRequest request, int requestId)
        where TRequest : ICorrelatedPacketData<TRequest>
    {
        SendStatus status;
        bool serializeFailed;
        bool encryptFailed;
        bool disconnectForBackpressure = false;

        using (_sendLock.EnterScope())
        {
            if (_host is null || !IsConnected)
            {
                status = SendStatus.Closed;
                serializeFailed = false;
                encryptFailed = false;
            }
            else
            {
                IPacketCipher? cipher = Volatile.Read(ref _outboundCipher);
                int reserveBytes = ComputeReserveBytes(headerBytes: 6, request.GetMaxByteCount(), cipher?.OverheadBytes ?? 0);

                var writer = new CorrelatedFrameWriter<TRequest>(in request, requestId & RequestCorrelator.IdMask, cipher);
                status = _host.TrySend(Handle, reserveBytes, ref writer);
                serializeFailed = writer.SerializeFailed;
                encryptFailed = writer.EncryptFailed;
                disconnectForBackpressure = UpdateConsecutiveSendDropsLocked(status);
            }
        }

        HandleSendOutcome(status, TRequest.PacketId, serializeFailed, encryptFailed, disconnectForBackpressure);
        return status;
    }

    private int ComputeReserveBytes(int headerBytes, int maxUserBytes, int overheadBytes)
    {
        long userBytes = maxUserBytes > 0 ? maxUserBytes : 0L;
        long raw = headerBytes + userBytes + overheadBytes;
        return (int)Math.Min(raw, _maxPayloadLength);
    }

    private bool UpdateConsecutiveSendDropsLocked(SendStatus status)
    {
        if (status == SendStatus.Queued)
        {
            _consecutiveSendDrops = 0;
            return false;
        }

        if (status == SendStatus.BufferFull && _maxConsecutiveSendDrops > 0)
        {
            _consecutiveSendDrops++;
            return _consecutiveSendDrops >= _maxConsecutiveSendDrops;
        }

        return false;
    }

    private void HandleSendOutcome(
        SendStatus status,
        ushort packetId,
        bool serializeFailed,
        bool encryptFailed,
        bool disconnectForBackpressure)
    {
        if (status == SendStatus.Queued)
        {
            return;
        }

        switch (status)
        {
            case SendStatus.BufferFull:
                ReportDrop(PacketDirection.Outbound, PacketDropReason.SendBufferFull, packetId);
                if (disconnectForBackpressure)
                {
                    Disconnect(DisconnectReason.SendBackpressure);
                }

                break;

            case SendStatus.Closed:
                ReportDrop(PacketDirection.Outbound, PacketDropReason.PeerClosed, packetId);
                break;

            case SendStatus.InvalidWriterLength:
                ReportDrop(
                    PacketDirection.Outbound,
                    encryptFailed ? PacketDropReason.EncryptFailed : PacketDropReason.SerializeFailed,
                    packetId);
                break;

            default:
                ReportDrop(
                    PacketDirection.Outbound,
                    encryptFailed ? PacketDropReason.EncryptFailed : PacketDropReason.SerializeFailed,
                    packetId);
                break;
        }
    }
}
