namespace DuneNetworkingInfrastructure.Security;

/// <summary>Identifies which side of a connection owns a directional cipher instance.</summary>
public enum CipherEndpointRole : byte
{
    /// <summary>Client endpoint (encrypts with Client-&gt;Server nonce prefix, decrypts with Server-&gt;Client).</summary>
    Client = 1,

    /// <summary>Server endpoint (encrypts with Server-&gt;Client nonce prefix, decrypts with Client-&gt;Server).</summary>
    Server = 2,
}
