/*
* Copyright (c) 2025 ADBC Drivers Contributors
*
* Licensed under the Apache License, Version 2.0 (the "License");
* you may not use this file except in compliance with the License.
* You may obtain a copy of the License at
*
*        http://www.apache.org/licenses/LICENSE-2.0
*
* Unless required by applicable law or agreed to in writing, software
* distributed under the License is distributed on an "AS IS" BASIS,
* WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
* See the License for the specific language governing permissions and
* limitations under the License.
*/

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using AdbcDrivers.Databricks.Reader.CloudFetch;
using Xunit;

namespace AdbcDrivers.Databricks.Tests.Unit.Reader.CloudFetch
{
    public class CloudFetchMemoryBufferManagerTests
    {
        private const long OneMB = 1024L * 1024L;

        [Fact]
        public void Constructor_DefaultMaxMemory_Is200MB()
        {
            CloudFetchMemoryBufferManager manager = new CloudFetchMemoryBufferManager();
            Assert.Equal(CloudFetchConfiguration.DefaultMemoryBufferSizeMB * OneMB, manager.MaxMemory);
            Assert.Equal(0, manager.UsedMemory);
        }

        [Fact]
        public void Constructor_InvalidMaxMemory_Throws()
        {
            Assert.Throws<ArgumentOutOfRangeException>(() => new CloudFetchMemoryBufferManager(0));
            Assert.Throws<ArgumentOutOfRangeException>(() => new CloudFetchMemoryBufferManager(-1));
        }

        [Fact]
        public void TryAcquireMemory_WithinLimit_Success()
        {
            CloudFetchMemoryBufferManager manager = new CloudFetchMemoryBufferManager(maxMemoryMB: 10);
            Assert.True(manager.TryAcquireMemory(1024));
            Assert.Equal(1024, manager.UsedMemory);
        }

        [Fact]
        public void TryAcquireMemory_ExceedingLimit_Fails()
        {
            CloudFetchMemoryBufferManager manager = new CloudFetchMemoryBufferManager(maxMemoryMB: 1);
            Assert.False(manager.TryAcquireMemory(2 * OneMB));
            Assert.Equal(0, manager.UsedMemory);
        }

        [Fact]
        public void TryAcquireMemory_OverflowSize_ReturnsFalseWithoutOverflow()
        {
            CloudFetchMemoryBufferManager manager = new CloudFetchMemoryBufferManager(maxMemoryMB: 10);
            Assert.True(manager.TryAcquireMemory(1024));
            Assert.False(manager.TryAcquireMemory(long.MaxValue));
            Assert.Equal(1024, manager.UsedMemory);
        }

        [Fact]
        public void TryAcquireMemory_InvalidSize_Throws()
        {
            CloudFetchMemoryBufferManager manager = new CloudFetchMemoryBufferManager();
            Assert.Throws<ArgumentOutOfRangeException>(() => manager.TryAcquireMemory(0));
            Assert.Throws<ArgumentOutOfRangeException>(() => manager.TryAcquireMemory(-1));
        }

        [Fact]
        public void ReleaseMemory_Success()
        {
            CloudFetchMemoryBufferManager manager = new CloudFetchMemoryBufferManager(maxMemoryMB: 10);
            manager.TryAcquireMemory(1024);
            manager.ReleaseMemory(1024);
            Assert.Equal(0, manager.UsedMemory);
        }

        [Fact]
        public void ReleaseMemory_MoreThanAcquired_ThrowsAndResetsToZero()
        {
            CloudFetchMemoryBufferManager manager = new CloudFetchMemoryBufferManager(maxMemoryMB: 10);
            manager.TryAcquireMemory(1024);
            Assert.Throws<InvalidOperationException>(() => manager.ReleaseMemory(2048));
            Assert.Equal(0, manager.UsedMemory);
        }

        [Fact]
        public void ReleaseMemory_InvalidSize_Throws()
        {
            CloudFetchMemoryBufferManager manager = new CloudFetchMemoryBufferManager();
            Assert.Throws<ArgumentOutOfRangeException>(() => manager.ReleaseMemory(0));
            Assert.Throws<ArgumentOutOfRangeException>(() => manager.ReleaseMemory(-1));
        }

        [Fact]
        public void MultipleAcquireRelease_TracksCorrectly()
        {
            CloudFetchMemoryBufferManager manager = new CloudFetchMemoryBufferManager(maxMemoryMB: 10);
            manager.TryAcquireMemory(1024);
            manager.TryAcquireMemory(2048);
            Assert.Equal(3072, manager.UsedMemory);
            manager.ReleaseMemory(1024);
            Assert.Equal(2048, manager.UsedMemory);
        }

        [Fact]
        public async Task AcquireMemoryAsync_Uncontended_CompletesSynchronously()
        {
            CloudFetchMemoryBufferManager manager = new CloudFetchMemoryBufferManager(maxMemoryMB: 10);
            Task task = manager.AcquireMemoryAsync(1024, CancellationToken.None);
            Assert.True(task.IsCompleted);
            await task;
            Assert.Equal(1024, manager.UsedMemory);
        }

        [Fact]
        public async Task AcquireMemoryAsync_InvalidSize_Throws()
        {
            CloudFetchMemoryBufferManager manager = new CloudFetchMemoryBufferManager(maxMemoryMB: 1);
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
                manager.AcquireMemoryAsync(0, CancellationToken.None));
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
                manager.AcquireMemoryAsync(-1, CancellationToken.None));
        }

        [Fact]
        public async Task AcquireMemoryAsync_ExceedingMax_Throws()
        {
            CloudFetchMemoryBufferManager manager = new CloudFetchMemoryBufferManager(maxMemoryMB: 1);
            ArgumentOutOfRangeException ex = await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
                manager.AcquireMemoryAsync(2 * OneMB, CancellationToken.None));
            Assert.Contains("exceeds maximum memory", ex.Message);
        }

        [Fact]
        public async Task AcquireMemoryAsync_ExactMaxMemory_SucceedsWhenAvailable()
        {
            CloudFetchMemoryBufferManager manager = new CloudFetchMemoryBufferManager(maxMemoryMB: 2);
            Assert.True(manager.TryAcquireMemory(OneMB));

            Task fullAcquire = manager.AcquireMemoryAsync(2 * OneMB, CancellationToken.None);
            Assert.False(fullAcquire.IsCompleted);

            manager.ReleaseMemory(OneMB);
            await fullAcquire;
            Assert.Equal(2 * OneMB, manager.UsedMemory);
        }

        [Fact]
        public async Task AcquireMemoryAsync_WaitsForRelease()
        {
            CloudFetchMemoryBufferManager manager = new CloudFetchMemoryBufferManager(maxMemoryMB: 1);
            long halfMax = 512 * 1024;
            manager.TryAcquireMemory(halfMax);

            Task acquireTask = manager.AcquireMemoryAsync(halfMax + 1, CancellationToken.None);
            Assert.False(acquireTask.IsCompleted);

            manager.ReleaseMemory(halfMax);
            await acquireTask;
            Assert.Equal(halfMax + 1, manager.UsedMemory);
        }

        [Fact]
        public async Task AcquireMemoryAsync_WakesImmediatelyOnRelease_WithoutPollingFloor()
        {
            CloudFetchMemoryBufferManager manager = new CloudFetchMemoryBufferManager(maxMemoryMB: 10);
            long chunkSize = 6 * OneMB;
            const int cycles = 30;

            // Warm up JIT/threadpool once.
            Assert.True(manager.TryAcquireMemory(chunkSize));
            Task warmupWaiter = manager.AcquireMemoryAsync(chunkSize, CancellationToken.None);
            manager.ReleaseMemory(chunkSize);
            await warmupWaiter;
            manager.ReleaseMemory(chunkSize);

            // With Task.Delay(10) polling, 30 sequential wait-release cycles take >= 300 ms.
            // With direct async signaling, 30 cycles complete in a few milliseconds.
            Stopwatch sw = Stopwatch.StartNew();
            for (int i = 0; i < cycles; i++)
            {
                Assert.True(manager.TryAcquireMemory(chunkSize));
                Task waiter = manager.AcquireMemoryAsync(chunkSize, CancellationToken.None);
                Assert.False(waiter.IsCompleted);

                manager.ReleaseMemory(chunkSize);
                await waiter;
                manager.ReleaseMemory(chunkSize);
            }
            sw.Stop();

            Assert.Equal(0, manager.UsedMemory);
            Assert.True(sw.ElapsedMilliseconds < 200,
                $"Expected {cycles} signaled wake-ups to complete well under 200 ms (10ms polling floor would be >= 300ms), took {sw.ElapsedMilliseconds} ms.");
        }

        [Fact]
        public async Task AcquireMemoryAsync_FifoOrdering_PreventsLargeRequestStarvation()
        {
            CloudFetchMemoryBufferManager manager = new CloudFetchMemoryBufferManager(maxMemoryMB: 10);
            Assert.True(manager.TryAcquireMemory(3 * OneMB));
            Assert.True(manager.TryAcquireMemory(3 * OneMB));
            // 6 MB used, 4 MB free.

            List<string> completionOrder = new List<string>();
            object orderLock = new object();

            // Large waiter (7 MB) cannot fit in 4 MB free and enters head of queue.
            Task largeWaiter = manager.AcquireMemoryAsync(7 * OneMB, CancellationToken.None).ContinueWith(t =>
            {
                t.GetAwaiter().GetResult();
                lock (orderLock) { completionOrder.Add("large"); }
            });

            // Small waiter (2 MB) would fit in 4 MB free, but must wait behind largeWaiter (FIFO).
            Task smallWaiter = manager.AcquireMemoryAsync(2 * OneMB, CancellationToken.None).ContinueWith(t =>
            {
                t.GetAwaiter().GetResult();
                lock (orderLock) { completionOrder.Add("small"); }
            });

            Assert.False(largeWaiter.IsCompleted);
            Assert.False(smallWaiter.IsCompleted);

            // TryAcquireMemory must also respect queued waiters to avoid starving them.
            Assert.False(manager.TryAcquireMemory(OneMB));

            // Releasing 3 MB leaves 7 MB free -> largeWaiter acquires 7 MB (10 MB used); smallWaiter still waits.
            manager.ReleaseMemory(3 * OneMB);
            await WaitWithTimeoutAsync(largeWaiter);
            Assert.Equal(10 * OneMB, manager.UsedMemory);
            Assert.False(smallWaiter.IsCompleted);

            // Releasing the remaining 3 MB leaves 3 MB free -> smallWaiter acquires 2 MB (9 MB used).
            manager.ReleaseMemory(3 * OneMB);
            await WaitWithTimeoutAsync(smallWaiter);
            Assert.Equal(9 * OneMB, manager.UsedMemory);
            Assert.Equal(new[] { "large", "small" }, completionOrder);
        }

        [Fact]
        public async Task ReleaseMemory_WakesMultipleWaitersThatFit()
        {
            CloudFetchMemoryBufferManager manager = new CloudFetchMemoryBufferManager(maxMemoryMB: 10);
            Assert.True(manager.TryAcquireMemory(10 * OneMB));

            Task[] waiters = new Task[4];
            for (int i = 0; i < waiters.Length; i++)
            {
                waiters[i] = manager.AcquireMemoryAsync(2 * OneMB, CancellationToken.None);
                Assert.False(waiters[i].IsCompleted);
            }

            // One 8 MB release must wake all four 2 MB waiters at once.
            manager.ReleaseMemory(8 * OneMB);
            await WaitWithTimeoutAsync(Task.WhenAll(waiters));
            Assert.Equal(10 * OneMB, manager.UsedMemory);
        }

        [Fact]
        public async Task AcquireMemoryAsync_AlreadyCanceledToken_ThrowsWithoutConsumingMemory()
        {
            CloudFetchMemoryBufferManager manager = new CloudFetchMemoryBufferManager(maxMemoryMB: 10);
            using CancellationTokenSource cts = new CancellationTokenSource();
            cts.Cancel();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                manager.AcquireMemoryAsync(OneMB, cts.Token));
            Assert.Equal(0, manager.UsedMemory);
        }

        [Fact]
        public async Task AcquireMemoryAsync_CancelHeadWaiter_UnblocksSmallerQueuedWaiter()
        {
            CloudFetchMemoryBufferManager manager = new CloudFetchMemoryBufferManager(maxMemoryMB: 10);
            Assert.True(manager.TryAcquireMemory(6 * OneMB));
            // 6 MB used, 4 MB free.

            using CancellationTokenSource headCts = new CancellationTokenSource();
            Task headWaiter = manager.AcquireMemoryAsync(8 * OneMB, headCts.Token);
            Task behindWaiter = manager.AcquireMemoryAsync(3 * OneMB, CancellationToken.None);

            Assert.False(headWaiter.IsCompleted);
            Assert.False(behindWaiter.IsCompleted);

            // Canceling the head waiter must immediately unblock behindWaiter (3 MB <= 4 MB free)
            // without requiring any ReleaseMemory call.
            headCts.Cancel();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => WaitWithTimeoutAsync(headWaiter));
            await WaitWithTimeoutAsync(behindWaiter);
            Assert.Equal(9 * OneMB, manager.UsedMemory);
        }

        [Fact]
        public async Task AcquireMemoryAsync_CancelMiddleAndTailWaiters_PreservesQueueIntegrity()
        {
            CloudFetchMemoryBufferManager manager = new CloudFetchMemoryBufferManager(maxMemoryMB: 12);
            Assert.True(manager.TryAcquireMemory(12 * OneMB));

            using CancellationTokenSource middleCts = new CancellationTokenSource();
            using CancellationTokenSource tailCts = new CancellationTokenSource();

            Task first = manager.AcquireMemoryAsync(4 * OneMB, CancellationToken.None);
            Task middle = manager.AcquireMemoryAsync(4 * OneMB, middleCts.Token);
            Task tail = manager.AcquireMemoryAsync(4 * OneMB, tailCts.Token);

            // Cancel middle, then cancel tail, then enqueue a new waiter to verify tail linkage.
            middleCts.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => WaitWithTimeoutAsync(middle));

            tailCts.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => WaitWithTimeoutAsync(tail));

            Task afterTail = manager.AcquireMemoryAsync(4 * OneMB, CancellationToken.None);
            Assert.False(first.IsCompleted);
            Assert.False(afterTail.IsCompleted);

            manager.ReleaseMemory(8 * OneMB);
            await WaitWithTimeoutAsync(Task.WhenAll(first, afterTail));
            Assert.Equal(12 * OneMB, manager.UsedMemory);
        }

        [Fact]
        public async Task AcquireMemoryAsync_SharedCancellationToken_CancelsAllWaitersWithoutLeakingMemory()
        {
            CloudFetchMemoryBufferManager manager = new CloudFetchMemoryBufferManager(maxMemoryMB: 10);
            Assert.True(manager.TryAcquireMemory(6 * OneMB));
            // 6 MB used, 4 MB free.

            using CancellationTokenSource sharedCts = new CancellationTokenSource();
            Task largeWaiter = manager.AcquireMemoryAsync(8 * OneMB, sharedCts.Token);
            Task smallWaiter = manager.AcquireMemoryAsync(2 * OneMB, sharedCts.Token);

            sharedCts.Cancel();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => largeWaiter);
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => smallWaiter);
            Assert.Equal(6 * OneMB, manager.UsedMemory);
        }

        [Fact]
        public async Task AcquireMemoryAsync_HighConcurrency_EnforcesStrictMemoryBound()
        {
            CloudFetchMemoryBufferManager manager = new CloudFetchMemoryBufferManager(maxMemoryMB: 10);
            const int workerCount = 32;
            const int iterationsPerWorker = 40;

            long currentInFlight = 0;
            long peakInFlight = 0;
            long peakUsedMemory = 0;
            Task[] workers = new Task[workerCount];

            for (int w = 0; w < workerCount; w++)
            {
                int workerId = w;
                workers[w] = Task.Run(async () =>
                {
                    for (int i = 0; i < iterationsPerWorker; i++)
                    {
                        long size = (((workerId + i) % 5) + 1) * OneMB; // 1..5 MB
                        await manager.AcquireMemoryAsync(size, CancellationToken.None);

                        long inFlight = Interlocked.Add(ref currentInFlight, size);
                        UpdateMax(ref peakInFlight, inFlight);
                        UpdateMax(ref peakUsedMemory, manager.UsedMemory);

                        if ((i & 3) == 0)
                        {
                            await Task.Yield();
                        }

                        Interlocked.Add(ref currentInFlight, -size);
                        manager.ReleaseMemory(size);
                    }
                });
            }

            await Task.WhenAll(workers);

            Assert.True(peakInFlight <= manager.MaxMemory,
                $"Peak in-flight memory ({peakInFlight}) exceeded MaxMemory ({manager.MaxMemory}).");
            Assert.True(peakUsedMemory <= manager.MaxMemory,
                $"Peak UsedMemory ({peakUsedMemory}) exceeded MaxMemory ({manager.MaxMemory}).");
            Assert.Equal(0, manager.UsedMemory);
        }

        [Fact]
        public async Task AcquireMemoryAsync_ConcurrentCancelAndReleaseRace_NeverLeaksOrDeadlocks()
        {
            CloudFetchMemoryBufferManager manager = new CloudFetchMemoryBufferManager(maxMemoryMB: 10);
            const int rounds = 200;

            for (int r = 0; r < rounds; r++)
            {
                Assert.True(manager.TryAcquireMemory(6 * OneMB));

                using CancellationTokenSource cts1 = new CancellationTokenSource();
                using CancellationTokenSource cts2 = new CancellationTokenSource();
                Task w1 = manager.AcquireMemoryAsync(6 * OneMB, cts1.Token);
                Task w2 = manager.AcquireMemoryAsync(4 * OneMB, cts2.Token);

                Task releaser = Task.Run(() => manager.ReleaseMemory(6 * OneMB));
                Task canceler = Task.Run(() =>
                {
                    if ((r & 1) == 0)
                    {
                        cts1.Cancel();
                    }
                    else
                    {
                        cts2.Cancel();
                    }
                });

                await Task.WhenAll(releaser, canceler);

                bool w1Acquired = await AwaitOrCanceledAsync(w1);
                bool w2Acquired = await AwaitOrCanceledAsync(w2);

                if (w1Acquired)
                {
                    manager.ReleaseMemory(6 * OneMB);
                }

                if (w2Acquired)
                {
                    manager.ReleaseMemory(4 * OneMB);
                }

                Assert.Equal(0, manager.UsedMemory);
            }
        }

        [Fact]
        public async Task ConcurrentOperations_ThreadSafe()
        {
            CloudFetchMemoryBufferManager manager = new CloudFetchMemoryBufferManager(maxMemoryMB: 100);
            Task<bool>[] tasks = new Task<bool>[10];
            for (int i = 0; i < 10; i++)
            {
                tasks[i] = Task.Run(() => manager.TryAcquireMemory(1024));
            }

            await Task.WhenAll(tasks);
            Assert.Equal(10 * 1024, manager.UsedMemory);
        }

        private static async Task WaitWithTimeoutAsync(Task task, int timeoutMs = 5000)
        {
            using CancellationTokenSource timeoutCts = new CancellationTokenSource();
            Task delayTask = Task.Delay(timeoutMs, timeoutCts.Token);
            Task completed = await Task.WhenAny(task, delayTask);
            if (completed == task)
            {
                timeoutCts.Cancel();
                await task;
                return;
            }

            Assert.Fail($"Timed out after {timeoutMs} ms waiting for task to complete.");
        }

        private static async Task<bool> AwaitOrCanceledAsync(Task task)
        {
            try
            {
                await task;
                return true;
            }
            catch (OperationCanceledException)
            {
                return false;
            }
        }

        private static void UpdateMax(ref long target, long value)
        {
            long current;
            do
            {
                current = Interlocked.Read(ref target);
                if (value <= current)
                {
                    return;
                }
            }
            while (Interlocked.CompareExchange(ref target, value, current) != current);
        }
    }
}
