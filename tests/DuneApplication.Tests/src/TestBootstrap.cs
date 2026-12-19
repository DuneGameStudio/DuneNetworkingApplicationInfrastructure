using System.Runtime.CompilerServices;
using System.Threading;

namespace DuneApplication.Tests
{
    // Full-suite runs park pool threads on purpose (gated pipeline loops, spin waits)
    // and three test hosts compete at once; with the default floor (CPU count) the
    // pool then throttles socket-completion and continuation delivery by seconds.
    // Raising the floor costs nothing idle and removes the machine-wide starvation
    // that made every timing-sensitive test flaky.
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
