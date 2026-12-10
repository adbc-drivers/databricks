/*
 * Copyright (c) 2026 ADBC Drivers Contributors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

using System;
using System.Buffers;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using AdbcDrivers.Databricks.Reader.CloudFetch;
using AdbcDrivers.Databricks.Reader.CloudFetch.StragglerDownload;
using AdbcDrivers.HiveServer2.Hive2;
using Apache.Arrow.Adbc.Tracing;
using K4os.Compression.LZ4.Streams;
using Microsoft.IO;
using Moq;
using Xunit;

namespace AdbcDrivers.Databricks.Tests.Unit.Reader.CloudFetch
{
    public class CloudFetchDownloaderSlotReleaseTests
    {
        [Fact]
        public async Task DownloadSlotReleasedBeforeDecompression_NextHttpTransferStartsWhileDecompressing()
        {
            byte[] expected0 = CreatePayload(200_000, seed: 1);
            byte[] expected1 = CreatePayload(200_000, seed: 2);
            byte[] compressed0 = CompressLz4(expected0);
            byte[] compressed1 = CompressLz4(expected1);

            var chunk0EnteredDecomp = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseChunk0Decomp = new ManualResetEventSlim(false);
            var chunk1HttpStarted = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

            // Pause only the first decoder rent (chunk 0) so chunk 0 stays inside LZ4 decompression.
            int rentCalls = 0;
            var gatingPool = new GatingArrayPool(onRent: () =>
            {
                if (Interlocked.Increment(ref rentCalls) == 1)
                {
                    chunk0EnteredDecomp.TrySetResult(true);
                    releaseChunk0Decomp.Wait(TimeSpan.FromSeconds(10));
                }
            });

            var handler = new DelegateHttpHandler((request, _) =>
            {
                if (request.RequestUri!.AbsolutePath.EndsWith("/0", StringComparison.Ordinal))
                {
                    return Task.FromResult(MakeOkResponse(compressed0));
                }

                chunk1HttpStarted.TrySetResult(true);
                return Task.FromResult(MakeOkResponse(compressed1));
            });

            using var harness = new PipelineHarness(handler, parallelDownloads: 1, memoryBufferSizeMB: 10, lz4BufferPool: gatingPool);
            await harness.StartAsync();

            try
            {
                harness.EnqueueChunk(0, compressed0.Length);
                harness.EnqueueChunk(1, compressed1.Length);
                harness.EnqueueEnd();

                // Wait for chunk 0 to enter decompression.
                await WithTimeout(chunk0EnteredDecomp.Task, "chunk 0 entering decompression");

                // With ParallelDownloads=1, chunk 1's HTTP request can only start while chunk 0 is still
                // decompressing if chunk 0 released its download slot at body EOF.
                await WithTimeout(chunk1HttpStarted.Task, "chunk 1 starting HTTP transfer while chunk 0 decompresses");
            }
            finally
            {
                releaseChunk0Decomp.Set();
            }

            using IDownloadResult? r0 = await harness.Downloader.GetNextDownloadedFileAsync(CancellationToken.None);
            Assert.NotNull(r0);
            await WithTimeout(r0!.DownloadCompletedTask, "chunk 0 completion");
            Assert.Equal(expected0, ReadAll(r0.DataStream));

            using IDownloadResult? r1 = await harness.Downloader.GetNextDownloadedFileAsync(CancellationToken.None);
            Assert.NotNull(r1);
            await WithTimeout(r1!.DownloadCompletedTask, "chunk 1 completion");
            Assert.Equal(expected1, ReadAll(r1.DataStream));

            IDownloadResult? end = await harness.Downloader.GetNextDownloadedFileAsync(CancellationToken.None);
            Assert.Null(end);

            r0.Dispose();
            r1.Dispose();
            await harness.Downloader.StopAsync();

            Assert.Equal(0, harness.MemoryManager.UsedMemory);
            Assert.Equal(0, harness.StreamManager.SmallPoolInUseSize);
        }

        [Fact]
        public async Task DecompressionConcurrencyIsBoundedWhileAllHttpSlotsStayActive()
        {
            const int totalChunks = 6;
            int expectedMaxDecomp = Math.Max(1, Math.Min(totalChunks, Math.Min(Environment.ProcessorCount, 4)));

            byte[] expected = CreatePayload(120_000, seed: 7);
            byte[] compressed = CompressLz4(expected);

            int httpStartedCount = 0;
            var allHttpStarted = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var decompCapReached = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseDecomp = new ManualResetEventSlim(false);

            int activeDecompressors = 0;
            int peakDecompressors = 0;
            var activeThreads = new ConcurrentDictionary<int, byte>();

            var gatingPool = new GatingArrayPool(
                onRent: () =>
                {
                    int tid = Environment.CurrentManagedThreadId;
                    if (activeThreads.TryAdd(tid, 0))
                    {
                        int cur = Interlocked.Increment(ref activeDecompressors);
                        UpdateMax(ref peakDecompressors, cur);
                        if (cur >= expectedMaxDecomp)
                        {
                            decompCapReached.TrySetResult(true);
                        }
                        releaseDecomp.Wait(TimeSpan.FromSeconds(10));
                    }
                },
                onReturn: () =>
                {
                    int tid = Environment.CurrentManagedThreadId;
                    if (activeThreads.TryRemove(tid, out _))
                    {
                        Interlocked.Decrement(ref activeDecompressors);
                    }
                });

            var handler = new DelegateHttpHandler((_, _) =>
            {
                if (Interlocked.Increment(ref httpStartedCount) == totalChunks)
                {
                    allHttpStarted.TrySetResult(true);
                }
                return Task.FromResult(MakeOkResponse(compressed));
            });

            using var harness = new PipelineHarness(handler, parallelDownloads: totalChunks, prefetchCount: totalChunks, memoryBufferSizeMB: 50, lz4BufferPool: gatingPool);
            await harness.StartAsync();

            try
            {
                for (int i = 0; i < totalChunks; i++)
                {
                    harness.EnqueueChunk(i, compressed.Length);
                }
                harness.EnqueueEnd();

                await WithTimeout(allHttpStarted.Task, "all 6 HTTP transfers starting");
                await WithTimeout(decompCapReached.Task, "decompression concurrency reaching cap");

                // Give any excess waiters a brief window so an uncapped mutant would exceed expectedMaxDecomp.
                await Task.Delay(50);

                Assert.Equal(expectedMaxDecomp, Volatile.Read(ref peakDecompressors));
                Assert.Equal(totalChunks * compressed.Length, harness.MemoryManager.UsedMemory);
            }
            finally
            {
                releaseDecomp.Set();
            }

            for (int i = 0; i < totalChunks; i++)
            {
                using IDownloadResult? result = await harness.Downloader.GetNextDownloadedFileAsync(CancellationToken.None);
                Assert.NotNull(result);
                await WithTimeout(result!.DownloadCompletedTask, $"chunk {i} completion");
                Assert.Equal(expected, ReadAll(result.DataStream));
            }

            Assert.Null(await harness.Downloader.GetNextDownloadedFileAsync(CancellationToken.None));
            await harness.Downloader.StopAsync();

            Assert.Equal(0, harness.MemoryManager.UsedMemory);
            Assert.Equal(0, harness.StreamManager.SmallPoolInUseSize);
        }

        [Fact]
        public async Task MemoryReservationRemainsHeldDuringDecompressionAndBoundsBuffering()
        {
            byte[] expected = CreatePayload(200_000, seed: 11);
            byte[] compressed = CompressLz4(expected);
            const long declaredSize = 600 * 1024; // 600 KB each: only 1 fits in 1 MB buffer

            var chunk0InDecomp = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseChunk0Decomp = new ManualResetEventSlim(false);
            var chunk1HttpStarted = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

            int rentCalls = 0;
            var gatingPool = new GatingArrayPool(onRent: () =>
            {
                if (Interlocked.Increment(ref rentCalls) == 1)
                {
                    chunk0InDecomp.TrySetResult(true);
                    releaseChunk0Decomp.Wait(TimeSpan.FromSeconds(10));
                }
            });

            var handler = new DelegateHttpHandler((request, _) =>
            {
                if (request.RequestUri!.AbsolutePath.EndsWith("/1", StringComparison.Ordinal))
                {
                    chunk1HttpStarted.TrySetResult(true);
                }
                return Task.FromResult(MakeOkResponse(compressed));
            });

            // ParallelDownloads=2 so a download slot is free, but MemoryBufferSizeMB=1 only fits one 600 KB chunk.
            using var harness = new PipelineHarness(handler, parallelDownloads: 2, memoryBufferSizeMB: 1, lz4BufferPool: gatingPool);
            await harness.StartAsync();

            try
            {
                harness.EnqueueChunk(0, declaredSize);
                harness.EnqueueChunk(1, declaredSize);
                harness.EnqueueEnd();

                await WithTimeout(chunk0InDecomp.Task, "chunk 0 entering decompression");
                await Task.Delay(50);

                // Even though chunk 0 released _downloadSemaphore, its memory reservation is still held.
                Assert.False(chunk1HttpStarted.Task.IsCompleted);
                Assert.Equal(declaredSize, harness.MemoryManager.UsedMemory);
            }
            finally
            {
                releaseChunk0Decomp.Set();
            }

            IDownloadResult? r0 = await harness.Downloader.GetNextDownloadedFileAsync(CancellationToken.None);
            Assert.NotNull(r0);
            await WithTimeout(r0!.DownloadCompletedTask, "chunk 0 completion");
            Assert.Equal(expected, ReadAll(r0.DataStream));

            // Disposing r0 frees the 600 KB memory reservation so chunk 1 can start.
            r0.Dispose();
            await WithTimeout(chunk1HttpStarted.Task, "chunk 1 starting after chunk 0 memory released");

            using IDownloadResult? r1 = await harness.Downloader.GetNextDownloadedFileAsync(CancellationToken.None);
            Assert.NotNull(r1);
            await WithTimeout(r1!.DownloadCompletedTask, "chunk 1 completion");
            Assert.Equal(expected, ReadAll(r1.DataStream));

            r1.Dispose();
            Assert.Null(await harness.Downloader.GetNextDownloadedFileAsync(CancellationToken.None));
            await harness.Downloader.StopAsync();

            Assert.Equal(0, harness.MemoryManager.UsedMemory);
            Assert.Equal(0, harness.StreamManager.SmallPoolInUseSize);
        }

        [Fact]
        public async Task CancelDuringDecompressionAndDecompressWait_ReleasesMemoryAndLogsNoErrors()
        {
            // Use a larger payload so CopyToAsync inside Lz4Utilities runs multiple iterations and observes cancellation.
            byte[] expected = CreatePayload(400_000, seed: 19);
            byte[] compressed = CompressLz4(expected);

            var chunk0InDecomp = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var chunk1HttpDone = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseChunk0Rent = new ManualResetEventSlim(false);

            int rentCalls = 0;
            var gatingPool = new GatingArrayPool(onRent: () =>
            {
                if (Interlocked.Increment(ref rentCalls) == 1)
                {
                    chunk0InDecomp.TrySetResult(true);
                    releaseChunk0Rent.Wait(TimeSpan.FromSeconds(10));
                }
            });

            var handler = new DelegateHttpHandler((request, _) =>
            {
                if (request.RequestUri!.AbsolutePath.EndsWith("/1", StringComparison.Ordinal))
                {
                    var stream = new NotifyOnEofStream(compressed, () => chunk1HttpDone.TrySetResult(true));
                    return Task.FromResult(MakeOkResponse(stream, compressed.Length));
                }
                return Task.FromResult(MakeOkResponse(compressed));
            });

            var recordedErrors = new ConcurrentBag<string>();
            using var listener = new ActivityListener
            {
                ShouldListenTo = source => source.Name == "SlotReleaseCancelTest",
                Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
                ActivityStopped = activity =>
                {
                    foreach (ActivityEvent ev in activity.Events)
                    {
                        if (ev.Name == "exception")
                        {
                            string? exType = null;
                            string? errorContext = null;
                            foreach (KeyValuePair<string, object?> tag in ev.Tags)
                            {
                                if (tag.Key == "exception.type") exType = tag.Value?.ToString();
                                else if (tag.Key == "error.context") errorContext = tag.Value?.ToString();
                            }

                            // TraceActivityAsync records the OperationCanceledException/TaskCanceledException
                            // that unwinds the canceled task; no decompression/download error may be recorded.
                            bool isExpectedCancel =
                                errorContext == null
                                && (exType == typeof(OperationCanceledException).FullName
                                    || exType == typeof(TaskCanceledException).FullName);
                            if (!isExpectedCancel)
                            {
                                recordedErrors.Add($"{errorContext}:{exType}");
                            }
                        }
                    }
                }
            };
            ActivitySource.AddActivityListener(listener);

            // ParallelDownloads=1 => _decompressSemaphore has 1 slot.
            // Chunk 0 holds _decompressSemaphore and releases _downloadSemaphore.
            // Chunk 1 completes HTTP and blocks in _decompressSemaphore.WaitAsync(cancellationToken).
            using var harness = new PipelineHarness(
                handler,
                parallelDownloads: 1,
                prefetchCount: 2,
                memoryBufferSizeMB: 20,
                lz4BufferPool: gatingPool,
                traceSourceName: "SlotReleaseCancelTest");

            await harness.StartAsync();

            try
            {
                harness.EnqueueChunk(0, compressed.Length);
                harness.EnqueueChunk(1, compressed.Length);

                await WithTimeout(chunk0InDecomp.Task, "chunk 0 entering decompression");
                await WithTimeout(chunk1HttpDone.Task, "chunk 1 finishing HTTP and waiting on decompress semaphore");

                // Give chunk 1 a moment to enter _decompressSemaphore.WaitAsync.
                await Task.Delay(30);

                Task stopTask = harness.Downloader.StopAsync();
                releaseChunk0Rent.Set();
                await WithTimeout(stopTask, "StopAsync completing");

                // Wait for both in-flight tasks' ContinueWith handlers to finish releasing memory.
                Assert.True(
                    SpinWait.SpinUntil(
                        () => harness.MemoryManager.UsedMemory == 0 && harness.StreamManager.SmallPoolInUseSize == 0,
                        TimeSpan.FromSeconds(5)),
                    $"Expected zero leaked memory/buffers after cancel; UsedMemory={harness.MemoryManager.UsedMemory}, SmallPoolInUseSize={harness.StreamManager.SmallPoolInUseSize}");

                Assert.False(harness.Downloader.HasError);
                Assert.Empty(recordedErrors);
            }
            finally
            {
                releaseChunk0Rent.Set();
            }
        }

        [Fact]
        public async Task DecompressionError_FailsResultAndReleasesMemoryWithoutDoubleReleasingSlot()
        {
            byte[] invalidLz4 = CreatePayload(50_000, seed: 23);
            var handler = new DelegateHttpHandler((_, _) => Task.FromResult(MakeOkResponse(invalidLz4)));

            using var harness = new PipelineHarness(handler, parallelDownloads: 1, memoryBufferSizeMB: 10);
            await harness.StartAsync();

            harness.EnqueueChunk(0, invalidLz4.Length);
            harness.EnqueueEnd();

            using IDownloadResult? result = await harness.Downloader.GetNextDownloadedFileAsync(CancellationToken.None);
            Assert.NotNull(result);

            InvalidOperationException ex = await Assert.ThrowsAsync<InvalidOperationException>(() =>
                WithTimeout(result!.DownloadCompletedTask, "corrupt chunk fault"));
            Assert.Contains("Error decompressing data", ex.Message);

            await harness.Downloader.StopAsync();

            Assert.True(harness.Downloader.HasError);
            Assert.Equal(0, harness.MemoryManager.UsedMemory);
            Assert.Equal(0, harness.StreamManager.SmallPoolInUseSize);
        }

        [Fact]
        public async Task HttpRetry_HoldsSlotAcrossRetryAndReleasesBeforeDecompressionOnSuccess()
        {
            byte[] expected0 = CreatePayload(150_000, seed: 31);
            byte[] expected1 = CreatePayload(150_000, seed: 37);
            byte[] compressed0 = CompressLz4(expected0);
            byte[] compressed1 = CompressLz4(expected1);

            int chunk0Attempts = 0;
            bool chunk1StartedDuringChunk0Retry = false;
            var chunk0InDecomp = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseChunk0Decomp = new ManualResetEventSlim(false);
            var chunk1Started = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

            int rentCalls = 0;
            var gatingPool = new GatingArrayPool(onRent: () =>
            {
                if (Interlocked.Increment(ref rentCalls) == 1)
                {
                    chunk0InDecomp.TrySetResult(true);
                    releaseChunk0Decomp.Wait(TimeSpan.FromSeconds(10));
                }
            });

            var handler = new DelegateHttpHandler((request, _) =>
            {
                if (request.RequestUri!.AbsolutePath.EndsWith("/0", StringComparison.Ordinal))
                {
                    if (Interlocked.Increment(ref chunk0Attempts) == 1)
                    {
                        return Task.FromResult(new HttpResponseMessage(HttpStatusCode.ServiceUnavailable));
                    }
                    return Task.FromResult(MakeOkResponse(compressed0));
                }

                if (Volatile.Read(ref chunk0Attempts) < 2)
                {
                    chunk1StartedDuringChunk0Retry = true;
                }
                chunk1Started.TrySetResult(true);
                return Task.FromResult(MakeOkResponse(compressed1));
            });

            using var harness = new PipelineHarness(handler, parallelDownloads: 1, memoryBufferSizeMB: 10, lz4BufferPool: gatingPool, retryDelayMs: 50);
            await harness.StartAsync();

            try
            {
                harness.EnqueueChunk(0, compressed0.Length);
                harness.EnqueueChunk(1, compressed1.Length);
                harness.EnqueueEnd();

                await WithTimeout(chunk0InDecomp.Task, "chunk 0 entering decompression after retry");
                await WithTimeout(chunk1Started.Task, "chunk 1 starting while chunk 0 decompresses");
            }
            finally
            {
                releaseChunk0Decomp.Set();
            }

            Assert.False(chunk1StartedDuringChunk0Retry);
            Assert.Equal(2, chunk0Attempts);

            using IDownloadResult? r0 = await harness.Downloader.GetNextDownloadedFileAsync(CancellationToken.None);
            using IDownloadResult? r1 = await harness.Downloader.GetNextDownloadedFileAsync(CancellationToken.None);
            Assert.NotNull(r0);
            Assert.NotNull(r1);
            await WithTimeout(r0!.DownloadCompletedTask, "chunk 0 completion");
            await WithTimeout(r1!.DownloadCompletedTask, "chunk 1 completion");
            Assert.Equal(expected0, ReadAll(r0.DataStream));
            Assert.Equal(expected1, ReadAll(r1.DataStream));
            r0.Dispose();
            r1.Dispose();

            Assert.Null(await harness.Downloader.GetNextDownloadedFileAsync(CancellationToken.None));
            await harness.Downloader.StopAsync();

            Assert.Equal(0, harness.MemoryManager.UsedMemory);
            Assert.Equal(0, harness.StreamManager.SmallPoolInUseSize);
        }

        [Fact]
        public async Task StragglerDetector_DoesNotCancelChunkAlreadyInDecompression()
        {
            byte[] expected = CreatePayload(100_000, seed: 41);
            byte[] compressed = CompressLz4(expected);

            var chunk1InDecomp = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseChunk1Decomp = new ManualResetEventSlim(false);

            int rentCalls = 0;
            var gatingPool = new GatingArrayPool(onRent: () =>
            {
                // Let chunk 0 complete quickly to establish fast median throughput; pause chunk 1 in decompression.
                if (Interlocked.Increment(ref rentCalls) == 2)
                {
                    chunk1InDecomp.TrySetResult(true);
                    releaseChunk1Decomp.Wait(TimeSpan.FromSeconds(10));
                }
            });

            int requestCount = 0;
            var handler = new DelegateHttpHandler((_, _) =>
            {
                Interlocked.Increment(ref requestCount);
                return Task.FromResult(MakeOkResponse(compressed));
            });

            var stragglerConfig = new CloudFetchStragglerMitigationConfig(
                enabled: true,
                multiplier: 1.5,
                quantile: 0.5,
                padding: TimeSpan.FromMilliseconds(100),
                maxStragglersBeforeFallback: 10);

            using var harness = new PipelineHarness(
                handler,
                parallelDownloads: 2,
                memoryBufferSizeMB: 10,
                lz4BufferPool: gatingPool,
                stragglerConfig: stragglerConfig);

            await harness.StartAsync();

            try
            {
                harness.EnqueueChunk(0, compressed.Length);
                harness.EnqueueChunk(1, compressed.Length);
                harness.EnqueueEnd();

                await WithTimeout(chunk1InDecomp.Task, "chunk 1 entering decompression");
                // Wait past one straggler monitoring tick (2s) while chunk 1 is only decompressing.
                await Task.Delay(TimeSpan.FromMilliseconds(2300));
            }
            finally
            {
                releaseChunk1Decomp.Set();
            }

            using IDownloadResult? r0 = await harness.Downloader.GetNextDownloadedFileAsync(CancellationToken.None);
            using IDownloadResult? r1 = await harness.Downloader.GetNextDownloadedFileAsync(CancellationToken.None);
            Assert.NotNull(r0);
            Assert.NotNull(r1);
            await WithTimeout(r0!.DownloadCompletedTask, "chunk 0 completion");
            await WithTimeout(r1!.DownloadCompletedTask, "chunk 1 completion");
            Assert.Equal(expected, ReadAll(r0.DataStream));
            Assert.Equal(expected, ReadAll(r1.DataStream));
            r0.Dispose();
            r1.Dispose();

            Assert.Null(await harness.Downloader.GetNextDownloadedFileAsync(CancellationToken.None));
            await harness.Downloader.StopAsync();

            // Neither chunk should have been retried as a straggler.
            Assert.Equal(2, requestCount);
            Assert.Equal(0, harness.MemoryManager.UsedMemory);
            Assert.Equal(0, harness.StreamManager.SmallPoolInUseSize);
        }

        private static byte[] CreatePayload(int length, int seed)
        {
            byte[] data = new byte[length];
            new Random(seed).NextBytes(data);
            return data;
        }

        private static byte[] CompressLz4(byte[] payload)
        {
            using var output = new MemoryStream();
            using (Stream encoder = LZ4Stream.Encode(output, leaveOpen: true))
            {
                encoder.Write(payload, 0, payload.Length);
            }
            return output.ToArray();
        }

        private static byte[] ReadAll(Stream stream)
        {
            using var ms = new MemoryStream();
            stream.CopyTo(ms);
            return ms.ToArray();
        }

        private static HttpResponseMessage MakeOkResponse(byte[] body)
        {
            var response = new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new ByteArrayContent(body)
            };
            response.Content.Headers.ContentLength = body.Length;
            return response;
        }

        private static HttpResponseMessage MakeOkResponse(Stream bodyStream, long length)
        {
            var response = new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new StreamContent(bodyStream)
            };
            response.Content.Headers.ContentLength = length;
            return response;
        }

        private static async Task WithTimeout(Task task, string description)
        {
            Task completed = await Task.WhenAny(task, Task.Delay(TimeSpan.FromSeconds(10)));
            Assert.True(ReferenceEquals(completed, task), $"Timed out waiting for {description}.");
            await task;
        }

        private static void UpdateMax(ref int target, int value)
        {
            int current;
            do
            {
                current = Volatile.Read(ref target);
                if (value <= current)
                {
                    return;
                }
            }
            while (Interlocked.CompareExchange(ref target, value, current) != current);
        }

        private sealed class PipelineHarness : IDisposable
        {
            private readonly HttpClient _httpClient;
            private readonly BlockingCollection<IDownloadResult> _downloadQueue;
            private readonly BlockingCollection<IDownloadResult> _resultQueue;

            public PipelineHarness(
                HttpMessageHandler handler,
                int parallelDownloads,
                int prefetchCount = 2,
                int memoryBufferSizeMB = 20,
                ArrayPool<byte>? lz4BufferPool = null,
                int retryDelayMs = 10,
                CloudFetchStragglerMitigationConfig? stragglerConfig = null,
                string traceSourceName = "CloudFetchSlotReleaseTests")
            {
                StreamManager = new RecyclableMemoryStreamManager();
                MemoryManager = new CloudFetchMemoryBufferManager(memoryBufferSizeMB);
                _downloadQueue = new BlockingCollection<IDownloadResult>(new ConcurrentQueue<IDownloadResult>(), prefetchCount * 2);
                _resultQueue = new BlockingCollection<IDownloadResult>(new ConcurrentQueue<IDownloadResult>(), prefetchCount * 2);
                _httpClient = new HttpClient(handler, disposeHandler: true);

                var tracer = new Mock<IHiveServer2Statement>();
                tracer.Setup(s => s.Trace).Returns(new ActivityTrace(traceSourceName));

                var config = new CloudFetchConfiguration
                {
                    ParallelDownloads = parallelDownloads,
                    PrefetchCount = prefetchCount,
                    MemoryBufferSizeMB = memoryBufferSizeMB,
                    IsLz4Compressed = true,
                    MaxRetries = 3,
                    RetryDelayMs = retryDelayMs,
                    MemoryStreamManager = StreamManager,
                    Lz4BufferPool = lz4BufferPool ?? ArrayPool<byte>.Create(4 * 1024 * 1024, 10),
                    StragglerMitigationConfig = stragglerConfig
                };

                Downloader = new CloudFetchDownloader(
                    tracer.Object,
                    _downloadQueue,
                    _resultQueue,
                    MemoryManager,
                    _httpClient,
                    new Mock<ICloudFetchResultFetcher>().Object,
                    config);
            }

            public RecyclableMemoryStreamManager StreamManager { get; }
            public CloudFetchMemoryBufferManager MemoryManager { get; }
            public CloudFetchDownloader Downloader { get; }

            public Task StartAsync() => Downloader.StartAsync(CancellationToken.None);

            public void EnqueueChunk(int index, long size)
            {
                _downloadQueue.Add(new DownloadResult(
                    chunkIndex: index,
                    fileUrl: $"https://test.invalid/chunk/{index}",
                    startRowOffset: index * 1000L,
                    rowCount: 1000,
                    byteCount: size,
                    expirationTime: DateTime.UtcNow.AddHours(1),
                    memoryManager: MemoryManager));
            }

            public void EnqueueEnd()
            {
                _downloadQueue.Add(EndOfResultsGuard.Instance);
                _downloadQueue.CompleteAdding();
            }

            public void Dispose()
            {
                Downloader.StopAsync().GetAwaiter().GetResult();
                while (_resultQueue.TryTake(out IDownloadResult? item))
                {
                    item.Dispose();
                }
                while (_downloadQueue.TryTake(out IDownloadResult? item))
                {
                    item.Dispose();
                }
                _httpClient.Dispose();
                _downloadQueue.Dispose();
                _resultQueue.Dispose();
            }
        }

        private sealed class DelegateHttpHandler : HttpMessageHandler
        {
            private readonly Func<HttpRequestMessage, CancellationToken, Task<HttpResponseMessage>> _send;

            public DelegateHttpHandler(Func<HttpRequestMessage, CancellationToken, Task<HttpResponseMessage>> send)
            {
                _send = send;
            }

            protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
            {
                await Task.Yield();
                return await _send(request, cancellationToken).ConfigureAwait(false);
            }
        }

        private sealed class GatingArrayPool : ArrayPool<byte>
        {
            private readonly ArrayPool<byte> _inner = ArrayPool<byte>.Create(4 * 1024 * 1024, 10);
            private readonly Action _onRent;
            private readonly Action? _onReturn;

            public GatingArrayPool(Action onRent, Action? onReturn = null)
            {
                _onRent = onRent;
                _onReturn = onReturn;
            }

            public override byte[] Rent(int minimumLength)
            {
                _onRent();
                return _inner.Rent(minimumLength);
            }

            public override void Return(byte[] array, bool clearArray = false)
            {
                _inner.Return(array, clearArray);
                _onReturn?.Invoke();
            }
        }

        private sealed class NotifyOnEofStream : Stream
        {
            private readonly MemoryStream _inner;
            private readonly Action _onEof;
            private int _notified;

            public NotifyOnEofStream(byte[] data, Action onEof)
            {
                _inner = new MemoryStream(data);
                _onEof = onEof;
            }

            public override bool CanRead => true;
            public override bool CanSeek => false;
            public override bool CanWrite => false;
            public override long Length => _inner.Length;
            public override long Position { get => _inner.Position; set => throw new NotSupportedException(); }
            public override void Flush() { }
            public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
            public override void SetLength(long value) => throw new NotSupportedException();
            public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
            public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();

            public override async Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
            {
                int read = await _inner.ReadAsync(buffer, offset, count, cancellationToken).ConfigureAwait(false);
                if (read == 0 && Interlocked.Exchange(ref _notified, 1) == 0)
                {
                    _onEof();
                }
                return read;
            }

            protected override void Dispose(bool disposing)
            {
                if (disposing)
                {
                    _inner.Dispose();
                }
                base.Dispose(disposing);
            }
        }
    }
}
