using System.Threading;

namespace DuneApplication.RequestResponse
{
    internal sealed class CorrelationIdGenerator
    {
        private int _current;

        public int GetNext()
        {
            int next = Interlocked.Increment(ref _current);
            if (next <= 0)
            {
                Interlocked.Exchange(ref _current, 1);
                next = 1;
            }
            return next;
        }
    }
}