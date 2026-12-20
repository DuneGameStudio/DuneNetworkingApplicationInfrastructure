using System.Runtime.CompilerServices;
using System.Threading;

namespace DuneApplication.Tests
{
    internal static class TestBootstrap
    {
        [ModuleInitializer]
        internal static void ConfigureThreadPool()
        {
            ThreadPool.GetMinThreads(out var workers, out var iocp);
            if (workers < 64)
                ThreadPool.SetMinThreads(64, iocp < 64 ? 64 : iocp);
        }
    }
}
