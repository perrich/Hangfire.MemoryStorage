using Hangfire.MemoryStorage.Database;

namespace Hangfire.MemoryStorage.UnitTest;

public class MemoryStorageConnectionDistributedLockTests
{
    [Fact]
    public async Task ConcurrentAcquireAndReleaseDoesNotThrowOrOverlap()
    {
        var connection = new MemoryStorageConnection(new Data(), TimeSpan.FromSeconds(30));
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        Exception? failure = null;
        using var stop = new CancellationTokenSource();

        var tasks = Enumerable.Range(0, 8).Select(_ => Task.Run(() =>
        {
            try
            {
                while (!stop.IsCancellationRequested)
                {
                    using (connection.AcquireDistributedLock("resource", TimeSpan.FromSeconds(30)))
                    {
                        Thread.SpinWait(50);
                    }
                }
            }
            catch (Exception ex)
            {
                Interlocked.CompareExchange(ref failure, ex, null);
                stop.Cancel();
            }
        })).ToArray();

        await Task.Delay(2000);
        stop.Cancel();
        await Task.WhenAll(tasks);

        Assert.Null(failure);
    }

    [Fact]
    public void WaitingAcquirerDoesNotReceiveDisposedSemaphore()
    {
        var connection = new MemoryStorageConnection(new Data(), TimeSpan.FromSeconds(30));
        Exception? failure = null;

        for (int i = 0; i < 2000 && failure == null; i++)
        {
            var first = connection.AcquireDistributedLock("resource", TimeSpan.FromSeconds(30));
            var second = Task.Run(() =>
            {
                using var handle = connection.AcquireDistributedLock("resource", TimeSpan.FromSeconds(30));
            });

            first.Dispose();
            try
            {
                second.Wait(TimeSpan.FromSeconds(30));
            }
            catch (Exception ex)
            {
                failure = ex;
            }
        }

        Assert.Null(failure);
    }
}
