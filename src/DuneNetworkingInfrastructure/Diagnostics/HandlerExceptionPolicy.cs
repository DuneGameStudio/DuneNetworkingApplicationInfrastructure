namespace DuneNetworkingInfrastructure;

/// <summary>Action taken by <c>ShardedWorkerDispatcher</c> when a packet handler throws an unhandled exception.</summary>
public enum HandlerExceptionPolicy : byte
{
    /// <summary>Report the exception to <c>OnHandlerException</c> and continue processing subsequent items.</summary>
    Continue = 0,

    /// <summary>Report the exception to <c>OnHandlerException</c> and disconnect the offending peer.</summary>
    DisconnectPeer = 1,
}
