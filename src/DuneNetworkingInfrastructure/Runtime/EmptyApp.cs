namespace DuneNetworkingInfrastructure;

/// <summary>Convenience empty application context when a server or client needs no shared <c>TApp</c> state.</summary>
public sealed class EmptyApp
{
    /// <summary>Gets the shared singleton instance.</summary>
    public static EmptyApp Instance { get; } = new();

    private EmptyApp()
    {
    }
}
