using System;
using System.Net.Sockets;

namespace DuneApplication.Peer.Interfaces
{
    // The client-side single-connection facade contract: DuneClient implements it.
    // DuneServer intentionally does NOT — it is a subclassable multi-peer engine,
    // not a single-connection manager, so it exposes its own surface instead.
    /// <summary>
    /// One outgoing connection that the application asks for and forgets about: connect,
    /// optionally reconnect with a policy, and hear about the outcome.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Everything here is a request, not a completion. <see cref="Connect"/> starts an
    /// attempt and says whether the attempt could be made at all; whether the peer was
    /// reached arrives later on <see cref="PeerConnected"/> or
    /// <see cref="ConnectFailed"/>. That split is the whole contract of the interface, and
    /// the reason <see cref="State"/> exists as a thing to watch rather than to assume.
    /// </para>
    /// <para>
    /// A connection the application stopped wanting is not reported as lost: an attempt
    /// that was already in flight when <see cref="Disconnect"/> was called is discarded
    /// quietly when it finishes, because announcing a peer that was never handed over (and
    /// then its loss) is noise the application cannot act on.
    /// </para>
    /// </remarks>
    public interface IConnectionManager : IDisposable
    {
        /// <summary>Where the connection stands now. Reads are safe from any thread.</summary>
        ConnectionState State { get; }

        /// <summary>
        /// The live peer, or <c>null</c> while connecting, reconnecting, or stopped. Set
        /// before <see cref="PeerConnected"/> fires and cleared before the disconnect
        /// report, so a handler on either event sees a consistent pair.
        /// </summary>
        IManagedPeer? CurrentPeer { get; }

        /// <summary>
        /// Retry cadence and ceiling for lost connections. Assignable at any time; the next
        /// decision reads whatever is set then, so a policy changed mid-reconnect applies to
        /// the waits that follow, not the wait in progress.
        /// </summary>
        ReconnectPolicy ReconnectPolicy { get; set; }

        /// <summary>Raised after the state has changed, with the state it changed to.</summary>
        event Action<ConnectionState>? StateChanged;

        /// <summary>
        /// Raised once per connection, with the peer to use, after <see cref="CurrentPeer"/>
        /// is set and the pipeline is serving it.
        /// </summary>
        event Action<IManagedPeer>? PeerConnected;

        /// <summary>
        /// Raised once for a peer that was announced — never for one that died before it
        /// was handed over — with the reason it ended. Whether a reconnect follows is not
        /// this event's business; watch <see cref="StateChanged"/> for that.
        /// </summary>
        event Action<DisconnectReason>? PeerDisconnected;

        /// <summary>
        /// Raised when an attempt reached the network and was refused or failed there. A
        /// caller error (an unparseable address, an out-of-range port) is answered by
        /// <see cref="Connect"/>'s return value instead, and fires nothing.
        /// </summary>
        event Action<SocketError>? ConnectFailed;

        /// <summary>
        /// Starts (or restarts) the connection, remembering the endpoint for any reconnect
        /// the policy decides later.
        /// </summary>
        /// <returns>
        /// <c>true</c> when an attempt was started — which is not a claim that it will
        /// succeed. <c>false</c> for a caller error or because an attempt is already in
        /// flight; both are answered synchronously and fire no event.
        /// </returns>
        bool Connect(string address, int port);

        /// <summary>
        /// Stops wanting this connection: the live peer is ended, an outstanding attempt is
        /// abandoned when it lands, and no reconnect is scheduled. Idempotent, and the
        /// reason is carried to the disconnect report of whatever was live.
        /// </summary>
        void Disconnect(DisconnectReason reason = DisconnectReason.None);
    }
}