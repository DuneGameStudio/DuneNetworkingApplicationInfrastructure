namespace DuneNetworkingInfrastructure.Dispatch;

/// <summary>
/// User-implemented (or built-in) queue bridge between Layer 2's I/O threads and the application's execution threads.
/// Layer 2 never invokes packet execution, <c>OnPeerConnected</c>, or <c>OnPeerDisconnected</c> on an I/O thread;
/// it only enqueues <see cref="NetworkWorkItem{TApp}"/> instances here.
/// </summary>
/// <typeparam name="TApp">Application state/context type.</typeparam>
public interface IPacketDispatcher<TApp>
{
    /// <summary>
    /// Invoked on the I/O thread to enqueue a work item for off-I/O-thread execution.
    /// Implementations must not block and must not invoke <see cref="NetworkWorkItem{TApp}.Execute"/> inline.
    /// Returning <see langword="false"/> causes Layer 2 to automatically call <see cref="NetworkWorkItem{TApp}.Discard"/>
    /// and report <see cref="PacketDropReason.DispatcherRejected"/>.
    /// </summary>
    bool TryEnqueue(NetworkWorkItem<TApp> item);
}
