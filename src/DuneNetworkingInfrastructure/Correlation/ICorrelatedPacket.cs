using DuneNetworkingInfrastructure.Peers;

namespace DuneNetworkingInfrastructure.Correlation;

/// <summary>
/// Self-contained correlated request packet combining serialization with responder execution logic.
/// </summary>
/// <typeparam name="TSelf">Concrete implementing packet type.</typeparam>
/// <typeparam name="TApp">Application state/context type.</typeparam>
public interface ICorrelatedPacket<TSelf, TApp> : ICorrelatedPacketData<TSelf>
    where TSelf : ICorrelatedPacket<TSelf, TApp>
{
    /// <summary>Executes responder logic for an incoming correlated request on the dispatcher thread.</summary>
    void Execute(DunePeer<TApp> peer);
}
