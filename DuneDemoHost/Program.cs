using System;
using System.Threading;
using DuneDemoServer;

class Program
{
    static void Main(string[] args)
    {
        string address = "127.0.0.1";
        int port = 5000;

        if (args.Length >= 2)
        {
            address = args[0];
            int.TryParse(args[1], out port);
        }

        var server = new DemoServer();

        server.OnLog += msg => Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] {msg}");
        server.OnPeerConnected += id => Console.WriteLine($"  >> Peer connected: {id}");
        server.OnPeerDisconnected += id => Console.WriteLine($"  >> Peer disconnected: {id}");

        try
        {
            server.Start(address, port);
            Console.WriteLine($"Demo server running on {address}:{port} — press Enter to stop.");

            // Block until Enter is pressed
            Console.ReadLine();

            server.Stop();
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Error: {ex.Message}");
            server.Dispose();
        }
    }
}