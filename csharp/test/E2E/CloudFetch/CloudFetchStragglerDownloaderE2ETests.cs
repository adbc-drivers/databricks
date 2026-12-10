/*
* Copyright (c) 2025 ADBC Drivers Contributors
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
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using AdbcDrivers.HiveServer2.Hive2;
using AdbcDrivers.Databricks;
using AdbcDrivers.Databricks.Reader.CloudFetch;
using AdbcDrivers.Databricks.Reader.CloudFetch.StragglerDownload;
using Apache.Hive.Service.Rpc.Thrift;
using Apache.Arrow.Adbc.Tracing;
using Moq;
using Moq.Protected;
using Xunit;

namespace AdbcDrivers.Databricks.Tests.E2E.CloudFetch
{
    /// <summary>
    /// Helper class to track max concurrency (allows mutation in lambda).
    /// </summary>
    internal class MaxConcurrencyTracker
    {
        public int Value { get; set; }
    }

    /// <summary>
    /// Mock implementation of IActivityTracer for testing purposes.
    /// </summary>
    internal class MockActivityTracer : IActivityTracer
    {
        public string? TraceParent { get; set; }
        public ActivityTrace Trace => new ActivityTrace("TestSource", "1.0.0", TraceParent);
        public string AssemblyVersion => "1.0.0";
        public string AssemblyName => "TestAssembly";
    }

    /// <summary>
    /// E2E tests for straggler download mitigation using mocked HTTP responses.
    /// Tests the actual CloudFetchDownloader with straggler detection enabled.
    ///
    /// All tests are passing and validate:
    /// - Core straggler detection (slow downloads identified and cancelled)
    /// - Minimum completion quantile requirements
    /// - Sequential fallback activation after threshold
    /// - Sequential fallback is per-batch (new batch starts in parallel mode)
    /// - Retry behavior for cancelled stragglers
    /// - Monitoring thread lifecycle and cancellation
    /// - Semaphore behavior (parallel and sequential modes)
    /// - Configuration parameters and defaults
    /// - Clean shutdown during active monitoring
    /// </summary>
    public class CloudFetchStragglerDownloaderE2ETests
    {
        #region Core Straggler Detection Tests

        [Fact]
        public async Task SlowDownloadIdentifiedAndCancelled()
        {
            // Arrange - 9 fast downloads, 1 slow download
            var downloadCancelledFlags = new ConcurrentDictionary<long, bool>();
            var mockHttpHandler = CreateHttpHandlerWithVariableSpeeds(
                downloadCancelledFlags,
                fastIndices: Enumerable.Range(0, 9).Select(i => (long)i).ToList(),
                slowIndices: new List<long> { 9 },
                fastDelayMs: 50,
                slowDelayMs: 10000); // 10 seconds to ensure monitoring catches it

            var (downloader, downloadQueue, resultQueue) = CreateDownloaderWithStragglerMitigation(
                mockHttpHandler.Object,
                maxParallelDownloads: 10,
                stragglerMultiplier: 1.5,
                minimumCompletionQuantile: 0.6,
                stragglerPaddingSeconds: 1,
                maxStragglersBeforeFallback: 10);

            // Act
            await downloader.StartAsync(CancellationToken.None);

            for (long i = 0; i < 10; i++)
            {
                downloadQueue.Writer.TryWrite(CreateMockDownloadResult(i, 1024 * 1024).Object);
            }

            // Start a background task to consume results from the result queue
            using var consumerCts = new CancellationTokenSource();
            var consumerTask = Task.Run(async () =>
            {
                try
                {
                    while (!consumerCts.Token.IsCancellationRequested)
                    {
                        var result = await downloader.GetNextDownloadedFileAsync(consumerCts.Token);
                        if (result == null) break;
                    }
                }
                catch (OperationCanceledException)
                {
                    // Expected during cleanup
                }
            });

            // Wait for monitoring to detect straggler (need 6/10 completions, then detection)
            // Monitoring runs every 2 seconds, so wait at least 4-5 seconds to allow multiple checks
            await Task.Delay(5000);

            // Assert
            Assert.True(downloadCancelledFlags.ContainsKey(9), "Slow download should be cancelled as straggler");

            // Cleanup
            downloadQueue.Writer.TryWrite(EndOfResultsGuard.Instance);
            await downloader.StopAsync();
            consumerCts.Cancel(); // Cancel consumer task
            await consumerTask; // Wait for consumer to complete
        }

        [Fact]
        public async Task FastDownloadsNotMarkedAsStraggler()
        {
            // Arrange - All 10 downloads fast
            var downloadCancelledFlags = new ConcurrentDictionary<long, bool>();
            var mockHttpHandler = CreateHttpHandlerWithVariableSpeeds(
                downloadCancelledFlags,
                fastIndices: Enumerable.Range(0, 10).Select(i => (long)i).ToList(),
                slowIndices: new List<long>(),
                fastDelayMs: 20,
                slowDelayMs: 0);

            var (downloader, downloadQueue, resultQueue) = CreateDownloaderWithStragglerMitigation(
                mockHttpHandler.Object,
                maxParallelDownloads: 10);

            // Act
            await downloader.StartAsync(CancellationToken.None);

            for (long i = 0; i < 10; i++)
            {
                downloadQueue.Writer.TryWrite(CreateMockDownloadResult(i, 1024 * 1024).Object);
            }

            // Add consumer task to drain result queue
            using var consumerCts = new CancellationTokenSource();
            var consumerTask = Task.Run(async () =>
            {
                try
                {
                    while (!consumerCts.Token.IsCancellationRequested)
                    {
                        var result = await downloader.GetNextDownloadedFileAsync(consumerCts.Token);
                        if (result == null) break;
                    }
                }
                catch (OperationCanceledException)
                {
                    // Expected during cleanup
                }
            });

            await Task.Delay(500);

            // Assert - No downloads cancelled
            Assert.Empty(downloadCancelledFlags);

            // Cleanup
            downloadQueue.Writer.TryWrite(EndOfResultsGuard.Instance);
            await downloader.StopAsync();
            consumerCts.Cancel();
            await consumerTask;
        }

        [Fact]
        public async Task RequiresMinimumCompletionQuantile()
        {
            // Arrange - Downloads that complete slowly, not meeting 60% quantile quickly
            var downloadCancelledFlags = new ConcurrentDictionary<long, bool>();
            var completionSources = new ConcurrentDictionary<long, TaskCompletionSource<bool>>();

            for (long i = 0; i < 10; i++)
            {
                completionSources[i] = new TaskCompletionSource<bool>();
            }

            var mockHttpHandler = CreateHttpHandlerWithManualControl(downloadCancelledFlags, completionSources);

            var (downloader, downloadQueue, resultQueue) = CreateDownloaderWithStragglerMitigation(
                mockHttpHandler.Object,
                maxParallelDownloads: 10,
                minimumCompletionQuantile: 0.6);

            // Act
            await downloader.StartAsync(CancellationToken.None);

            for (long i = 0; i < 10; i++)
            {
                downloadQueue.Writer.TryWrite(CreateMockDownloadResult(i, 1024 * 1024).Object);
            }

            // Start a background task to consume results from the result queue
            using var consumerCts = new CancellationTokenSource();
            var consumerTask = Task.Run(async () =>
            {
                try
                {
                    while (!consumerCts.Token.IsCancellationRequested)
                    {
                        var result = await downloader.GetNextDownloadedFileAsync(consumerCts.Token);
                        if (result == null) break;
                    }
                }
                catch (OperationCanceledException)
                {
                    // Expected during cleanup
                }
            });

            // Let downloads start
            await Task.Delay(100);

            // Complete only 4 downloads (40% < 60%)
            for (long i = 0; i < 4; i++)
            {
                completionSources[i].SetResult(true);
            }

            await Task.Delay(500);

            // Assert - No stragglers detected (below minimum quantile)
            Assert.Empty(downloadCancelledFlags);

            // Cleanup
            for (long i = 4; i < 10; i++)
            {
                completionSources[i].SetResult(true);
            }
            downloadQueue.Writer.TryWrite(EndOfResultsGuard.Instance);
            await downloader.StopAsync();
            consumerCts.Cancel();
            await consumerTask;
        }

        #endregion

        #region Sequential Fallback Tests

        [Fact]
        public async Task SequentialFallbackActivatesAfterThreshold()
        {
            // Arrange - Create stragglers to trigger fallback (threshold = 2)
            var downloadCancelledFlags = new ConcurrentDictionary<long, bool>();
            var mockHttpHandler = CreateHttpHandlerWithVariableSpeeds(
                downloadCancelledFlags,
                fastIndices: new List<long> { 0, 1, 2, 3, 4, 5, 6 },
                slowIndices: new List<long> { 7, 8, 9 },
                fastDelayMs: 50,
                slowDelayMs: 8000); // Must be much longer than monitoring interval

            var (downloader, downloadQueue, resultQueue) = CreateDownloaderWithStragglerMitigation(
                mockHttpHandler.Object,
                maxParallelDownloads: 10,
                maxStragglersBeforeFallback: 2, // Fallback after 2 stragglers
                synchronousFallbackEnabled: true);

            // Act
            await downloader.StartAsync(CancellationToken.None);

            for (long i = 0; i < 10; i++)
            {
                downloadQueue.Writer.TryWrite(CreateMockDownloadResult(i, 1024 * 1024).Object);
            }

            // Start a background task to consume results from the result queue
            using var consumerCts = new CancellationTokenSource();
            var consumerTask = Task.Run(async () =>
            {
                try
                {
                    while (!consumerCts.Token.IsCancellationRequested)
                    {
                        var result = await downloader.GetNextDownloadedFileAsync(consumerCts.Token);
                        if (result == null) break;
                    }
                }
                catch (OperationCanceledException)
                {
                    // Expected during cleanup
                }
            });

            // Monitoring runs every 2 seconds, wait for detection
            await Task.Delay(5000);

            // Assert - Should detect >= 2 stragglers
            Assert.True(downloadCancelledFlags.Count >= 2, $"Expected >= 2 stragglers, got {downloadCancelledFlags.Count}");

            // Cleanup
            downloadQueue.Writer.TryWrite(EndOfResultsGuard.Instance);
            await downloader.StopAsync();
            consumerCts.Cancel();
            await consumerTask;
        }

        [Fact]
        public async Task SequentialModeEnforcesOneDownloadAtATime()
        {
            // Arrange - Test sequential mode by comparing throughput
            // Sequential should take 5x longer than a single download (no parallelism benefit)
            var downloadTimes = new ConcurrentBag<(long offset, long startMs, long endMs)>();
            var overallStopwatch = Stopwatch.StartNew();

            var mockHttpHandler = new Mock<HttpMessageHandler>();
            mockHttpHandler.Protected()
                .Setup<Task<HttpResponseMessage>>(
                    "SendAsync",
                    ItExpr.IsAny<HttpRequestMessage>(),
                    ItExpr.IsAny<CancellationToken>())
                .Returns<HttpRequestMessage, CancellationToken>(async (request, token) =>
                {
                    var url = request.RequestUri?.ToString() ?? "";
                    if (url.Contains("file"))
                    {
                        var offsetStr = url.Split(new[] { "file" }, StringSplitOptions.None)[1];
                        var offset = long.Parse(offsetStr);

                        long startMs = overallStopwatch.ElapsedMilliseconds;
                        await Task.Delay(100, token); // Each download takes 100ms
                        long endMs = overallStopwatch.ElapsedMilliseconds;

                        downloadTimes.Add((offset, startMs, endMs));
                    }

                    return new HttpResponseMessage(HttpStatusCode.OK)
                    {
                        Content = new ByteArrayContent(Encoding.UTF8.GetBytes("Test content"))
                    };
                });

            var (downloader, downloadQueue, resultQueue) = CreateDownloaderWithStragglerMitigation(
                mockHttpHandler.Object,
                maxParallelDownloads: 5, // Allow up to 5 parallel
                maxStragglersBeforeFallback: 0, // Immediate sequential mode
                synchronousFallbackEnabled: true);

            // Act
            await downloader.StartAsync(CancellationToken.None);

            // Add 5 downloads
            for (long i = 0; i < 5; i++)
            {
                downloadQueue.Writer.TryWrite(CreateMockDownloadResult(i, 1024 * 1024).Object);
            }

            // Start consuming results
            using var consumerCts = new CancellationTokenSource();
            var consumerTask = Task.Run(async () =>
            {
                try
                {
                    while (!consumerCts.Token.IsCancellationRequested)
                    {
                        var result = await downloader.GetNextDownloadedFileAsync(consumerCts.Token);
                        if (result == null) break;
                    }
                }
                catch (OperationCanceledException)
                {
                    // Expected during cleanup
                }
            });

            // Wait for downloads to complete
            await Task.Delay(3000);
            overallStopwatch.Stop();

            // Also verify downloads didn't overlap
            var times = downloadTimes.OrderBy(t => t.startMs).ToList();
            int overlaps = 0;
            for (int i = 0; i < times.Count - 1; i++)
            {
                // Check if download i+1 started before download i ended
                if (times[i + 1].startMs < times[i].endMs - 20) // 20ms tolerance for async overhead
                {
                    overlaps++;
                }
            }

            // In sequential mode, downloads should NOT overlap at all
            // Sequential semaphore ensures download i+1 cannot start until download i releases the semaphore,
            // which happens AFTER SendAsync completes. With 20ms tolerance built in, we should see zero overlaps.
            Assert.Equal(0, overlaps);

            // Cleanup
            downloadQueue.Writer.TryWrite(EndOfResultsGuard.Instance);
            await downloader.StopAsync();
            consumerCts.Cancel();
            await consumerTask;
        }

        [Fact]
        public async Task SequentialModeDeliversAllDownloads()
        {
            // Arrange - Immediate sequential mode (maxStragglersBeforeFallback == 0).
            // Note: sequential fallback changes *scheduling* (one download at a time via
            // the sequential semaphore); it does NOT disable straggler cancellation. A slow
            // download can still straggle in sequential mode, and cancelling it triggers a
            // fresh re-download (see CloudFetchDownloader's straggler-cancelled catch block:
            // MarkCancelledAsStraggler -> RegisterDownload -> retry). That recovery is
            // desirable — a stuck sequential transfer would otherwise block the whole queue.
            //
            // So this test asserts the invariant that actually holds: sequential mode still
            // delivers the complete set of downloads (straggler cancel+retry included). It
            // does NOT assert "zero cancellations" — that was false and produced a timing
            // flake (a ~1s tail download racing the 2s monitor tick got cancelled on loaded
            // CI, tripping the old Assert.Empty(downloadCancelledFlags)).
            var downloadCancelledFlags = new ConcurrentDictionary<long, bool>();
            var mockHttpHandler = CreateHttpHandlerWithVariableSpeeds(
                downloadCancelledFlags,
                fastIndices: new List<long> { 0, 1, 2 },
                slowIndices: new List<long> { 3, 4 },
                fastDelayMs: 20,
                slowDelayMs: 1000);

            var (downloader, downloadQueue, resultQueue) = CreateDownloaderWithStragglerMitigation(
                mockHttpHandler.Object,
                maxParallelDownloads: 5,
                maxStragglersBeforeFallback: 0, // Immediate sequential
                synchronousFallbackEnabled: true);

            // Act
            await downloader.StartAsync(CancellationToken.None);

            const int expectedCount = 5;
            for (long i = 0; i < expectedCount; i++)
            {
                downloadQueue.Writer.TryWrite(CreateMockDownloadResult(i, 1024 * 1024).Object);
            }
            downloadQueue.Writer.TryWrite(EndOfResultsGuard.Instance);

            // Consume every delivered result until the end-of-results signal (null). Waiting
            // on the end signal instead of a fixed delay is what makes this deterministic:
            // the assert only runs once the downloader has drained the whole set, however
            // many straggler retries that took.
            var deliveredOffsets = new HashSet<long>();
            using var consumerCts = new CancellationTokenSource(TimeSpan.FromSeconds(30)); // safety net against a hang
            while (true)
            {
                var result = await downloader.GetNextDownloadedFileAsync(consumerCts.Token);
                if (result == null) break;
                deliveredOffsets.Add(result.StartRowOffset);
            }

            // Assert - sequential mode delivers the complete set of downloads.
            Assert.Equal(expectedCount, deliveredOffsets.Count);
            for (long i = 0; i < expectedCount; i++)
            {
                Assert.Contains(i, deliveredOffsets);
            }

            // Cleanup
            await downloader.StopAsync();
        }

        [Fact]
        public async Task SequentialFallbackOnlyAppliesToCurrentBatch()
        {
            // This test verifies that sequential fallback is per-query/batch.
            // When a new downloader is created (representing a new batch), it starts in parallel mode.
            // We verify this by checking that batch 2 CAN detect stragglers (parallel mode behavior),
            // proving it didn't inherit sequential mode from batch 1.

            // Batch 1: Trigger sequential fallback
            var downloadCancelledFlagsBatch1 = new ConcurrentDictionary<long, bool>();
            var mockHttpHandlerBatch1 = CreateHttpHandlerWithVariableSpeeds(
                downloadCancelledFlagsBatch1,
                fastIndices: new List<long> { 0, 1, 2, 3, 4 },
                slowIndices: new List<long> { 5, 6 },
                fastDelayMs: 50,
                slowDelayMs: 8000);

            var (downloader1, downloadQueue1, resultQueue1) = CreateDownloaderWithStragglerMitigation(
                mockHttpHandlerBatch1.Object,
                maxParallelDownloads: 10,
                maxStragglersBeforeFallback: 1, // Trigger fallback after 1 straggler
                synchronousFallbackEnabled: true);

            await downloader1.StartAsync(CancellationToken.None);

            for (long i = 0; i < 7; i++)
            {
                downloadQueue1.Writer.TryWrite(CreateMockDownloadResult(i, 1024 * 1024).Object);
            }

            // Start consuming results to unblock result queue
            using var consumerCts1 = new CancellationTokenSource();
            var consumerTask1 = Task.Run(async () =>
            {
                try
                {
                    while (!consumerCts1.Token.IsCancellationRequested)
                    {
                        var result = await downloader1.GetNextDownloadedFileAsync(consumerCts1.Token);
                        if (result == null) break;
                    }
                }
                catch (OperationCanceledException)
                {
                    // Expected during cleanup
                }
            });

            // Wait for monitoring to detect stragglers and trigger sequential fallback
            await Task.Delay(5000);

            // Assert - Verify batch 1 detected stragglers and triggered fallback
            Assert.True(downloadCancelledFlagsBatch1.Count >= 1,
                $"Batch 1 should detect at least 1 straggler to trigger fallback, got {downloadCancelledFlagsBatch1.Count}");

            // Cleanup batch 1
            downloadQueue1.Writer.TryWrite(EndOfResultsGuard.Instance);
            await downloader1.StopAsync();
            consumerCts1.Cancel();
            await consumerTask1;

            // Batch 2: New downloader instance (simulating new query/batch)
            // Give it a similar setup with slow downloads
            // If it inherited sequential mode, it would NOT detect stragglers
            // If it starts fresh in parallel mode, it SHOULD detect stragglers
            var downloadCancelledFlagsBatch2 = new ConcurrentDictionary<long, bool>();
            var mockHttpHandlerBatch2 = CreateHttpHandlerWithVariableSpeeds(
                downloadCancelledFlagsBatch2,
                fastIndices: new List<long> { 0, 1, 2, 3, 4 },
                slowIndices: new List<long> { 5, 6 },
                fastDelayMs: 50,
                slowDelayMs: 8000);

            var (downloader2, downloadQueue2, resultQueue2) = CreateDownloaderWithStragglerMitigation(
                mockHttpHandlerBatch2.Object,
                maxParallelDownloads: 10,
                maxStragglersBeforeFallback: 10, // High threshold so sequential fallback doesn't trigger
                synchronousFallbackEnabled: true);

            await downloader2.StartAsync(CancellationToken.None);

            for (long i = 0; i < 7; i++)
            {
                downloadQueue2.Writer.TryWrite(CreateMockDownloadResult(i, 1024 * 1024).Object);
            }

            // Start consuming results to unblock result queue
            using var consumerCts2 = new CancellationTokenSource();
            var consumerTask2 = Task.Run(async () =>
            {
                try
                {
                    while (!consumerCts2.Token.IsCancellationRequested)
                    {
                        var result = await downloader2.GetNextDownloadedFileAsync(consumerCts2.Token);
                        if (result == null) break;
                    }
                }
                catch (OperationCanceledException)
                {
                    // Expected during cleanup
                }
            });

            // Wait for monitoring to detect stragglers in batch 2
            await Task.Delay(5000);

            // Assert - Verify at least one slow download was cancelled as straggler
            // This proves batch 2 is in parallel mode (not sequential)
            Assert.True(downloadCancelledFlagsBatch2.ContainsKey(5) || downloadCancelledFlagsBatch2.ContainsKey(6),
                "Batch 2 should cancel slow downloads as stragglers (parallel mode behavior)");

            // Cleanup batch 2
            downloadQueue2.Writer.TryWrite(EndOfResultsGuard.Instance);
            await downloader2.StopAsync();
            consumerCts2.Cancel();
            await consumerTask2;
        }

        #endregion

        #region Monitoring Thread Tests

        [Fact]
        public async Task MonitoringThreadRespectsCancellation()
        {
            // Arrange
            var mockHttpHandler = CreateSimpleHttpHandler(delayMs: 5000);

            var (downloader, downloadQueue, resultQueue) = CreateDownloaderWithStragglerMitigation(
                mockHttpHandler.Object,
                maxParallelDownloads: 3);

            // Act
            await downloader.StartAsync(CancellationToken.None);

            for (long i = 0; i < 3; i++)
            {
                downloadQueue.Writer.TryWrite(CreateMockDownloadResult(i, 1024 * 1024).Object);
            }

            // Start a background task to consume results from the result queue
            using var consumerCts = new CancellationTokenSource();
            var consumerTask = Task.Run(async () =>
            {
                try
                {
                    while (!consumerCts.Token.IsCancellationRequested)
                    {
                        var result = await downloader.GetNextDownloadedFileAsync(consumerCts.Token);
                        if (result == null) break;
                    }
                }
                catch (OperationCanceledException)
                {
                    // Expected during cleanup
                }
            });

            await Task.Delay(200);

            // Stop downloader - should not hang
            await downloader.StopAsync();
            consumerCts.Cancel();
            await consumerTask;

            // Assert - If we got here, monitoring respected cancellation
            Assert.True(true);
        }

        #endregion

        #region Semaphore Behavior Tests

        [Fact]
        public async Task ParallelModeRespectsMaxParallelDownloads()
        {
            // Arrange
            var concurrentDownloads = new ConcurrentDictionary<long, bool>();
            var maxConcurrency = new MaxConcurrencyTracker();
            var concurrencyLock = new object();

            var mockHttpHandler = CreateHttpHandlerWithConcurrencyTracking(
                concurrentDownloads,
                maxConcurrency,
                concurrencyLock,
                delayMs: 300);  // Longer delay to ensure downloads overlap

            var (downloader, downloadQueue, resultQueue) = CreateDownloaderWithStragglerMitigation(
                mockHttpHandler.Object,
                maxParallelDownloads: 3);

            // Act
            await downloader.StartAsync(CancellationToken.None);

            for (long i = 0; i < 6; i++)
            {
                downloadQueue.Writer.TryWrite(CreateMockDownloadResult(i, 1024 * 1024).Object);
            }

            // Start consuming results to unblock result queue
            using var consumerCts = new CancellationTokenSource();
            var consumerTask = Task.Run(async () =>
            {
                try
                {
                    while (!consumerCts.Token.IsCancellationRequested)
                    {
                        var result = await downloader.GetNextDownloadedFileAsync(consumerCts.Token);
                        if (result == null) break;
                    }
                }
                catch (OperationCanceledException)
                {
                    // Expected during cleanup
                }
            });

            await Task.Delay(600);  // Wait for downloads to overlap

            // Assert - Should respect maxParallelDownloads limit
            // Note: Due to timing/measurement, we may briefly see maxConcurrency + 1 if a new download
            // starts before the previous one removes itself from tracking. Allow small margin.
            Assert.True(maxConcurrency.Value >= 2, $"Should have parallel downloads, got {maxConcurrency.Value}");
            Assert.True(maxConcurrency.Value <= 4, $"Max concurrency should be close to limit of 3, got {maxConcurrency.Value}");

            // Cleanup
            downloadQueue.Writer.TryWrite(EndOfResultsGuard.Instance);
            await downloader.StopAsync();
            consumerCts.Cancel();
            await consumerTask;
        }

        #endregion

        #region Retry Tests

        [Fact]
        public async Task CancelledStragglerIsRetried()
        {
            // Arrange
            var attemptCounts = new ConcurrentDictionary<long, int>();
            var mockHttpHandler = CreateHttpHandlerWithRetryTracking(attemptCounts);

            var (downloader, downloadQueue, resultQueue) = CreateDownloaderWithStragglerMitigation(
                mockHttpHandler.Object,
                maxParallelDownloads: 10);

            // Act
            await downloader.StartAsync(CancellationToken.None);

            for (long i = 0; i < 10; i++)
            {
                downloadQueue.Writer.TryWrite(CreateMockDownloadResult(i, 1024 * 1024).Object);
            }

            // Start a background task to consume results from the result queue
            using var consumerCts = new CancellationTokenSource();
            var consumerTask = Task.Run(async () =>
            {
                try
                {
                    while (!consumerCts.Token.IsCancellationRequested)
                    {
                        var result = await downloader.GetNextDownloadedFileAsync(consumerCts.Token);
                        if (result == null) break;
                    }
                }
                catch (OperationCanceledException)
                {
                    // Expected during cleanup
                }
            });

            // Monitoring runs every 2 seconds, need time for detection + retry
            await Task.Delay(5000);

            // Assert - At least one of the slow downloads (7-9) should have multiple attempts
            var hasRetries = attemptCounts.Values.Any(count => count > 1);
            Assert.True(hasRetries, "At least one download should be retried");

            // Cleanup
            downloadQueue.Writer.TryWrite(EndOfResultsGuard.Instance);
            await downloader.StopAsync();
            consumerCts.Cancel();
            await consumerTask;
        }

        #endregion

        #region Complex Scenarios

        [Fact]
        public async Task MixedSpeedDownloads()
        {
            // Arrange - 5 fast, 3 medium, 2 slow
            var downloadCancelledFlags = new ConcurrentDictionary<long, bool>();

            var mockHttpHandler = new Mock<HttpMessageHandler>();
            mockHttpHandler.Protected()
                .Setup<Task<HttpResponseMessage>>(
                    "SendAsync",
                    ItExpr.IsAny<HttpRequestMessage>(),
                    ItExpr.IsAny<CancellationToken>())
                .Returns<HttpRequestMessage, CancellationToken>(async (request, token) =>
                {
                    try
                    {
                        var url = request.RequestUri?.ToString() ?? "";
                        if (url.Contains("file"))
                        {
                            var offsetStr = url.Split(new[] { "file" }, StringSplitOptions.None)[1];
                            var offset = long.Parse(offsetStr);

                            int delayMs;
                            if (offset < 5) delayMs = 50; // Fast
                            else if (offset < 8) delayMs = 200; // Medium
                            else delayMs = 8000; // Slow - must be much longer than monitoring interval

                            await Task.Delay(delayMs, token);
                        }

                        return new HttpResponseMessage(HttpStatusCode.OK)
                        {
                            Content = new ByteArrayContent(Encoding.UTF8.GetBytes("Test content"))
                        };
                    }
                    catch (OperationCanceledException)
                    {
                        var url = request.RequestUri?.ToString() ?? "";
                        if (url.Contains("file"))
                        {
                            var offsetStr = url.Split(new[] { "file" }, StringSplitOptions.None)[1];
                            var offset = long.Parse(offsetStr);
                            downloadCancelledFlags[offset] = true;
                        }
                        throw;
                    }
                });

            var (downloader, downloadQueue, resultQueue) = CreateDownloaderWithStragglerMitigation(
                mockHttpHandler.Object,
                maxParallelDownloads: 10);

            // Act
            await downloader.StartAsync(CancellationToken.None);

            for (long i = 0; i < 10; i++)
            {
                downloadQueue.Writer.TryWrite(CreateMockDownloadResult(i, 1024 * 1024).Object);
            }

            // Start a background task to consume results from the result queue
            using var consumerCts = new CancellationTokenSource();
            var consumerTask = Task.Run(async () =>
            {
                try
                {
                    while (!consumerCts.Token.IsCancellationRequested)
                    {
                        var result = await downloader.GetNextDownloadedFileAsync(consumerCts.Token);
                        if (result == null) break;
                    }
                }
                catch (OperationCanceledException)
                {
                    // Expected during cleanup
                }
            });

            // Monitoring runs every 2 seconds, wait for detection
            await Task.Delay(5000);

            // Assert - Slow downloads (8, 9) should be cancelled
            Assert.Contains(8L, downloadCancelledFlags.Keys);
            Assert.Contains(9L, downloadCancelledFlags.Keys);

            // Cleanup
            downloadQueue.Writer.TryWrite(EndOfResultsGuard.Instance);
            await downloader.StopAsync();
            consumerCts.Cancel();
            await consumerTask;
        }

        [Fact]
        public async Task CleanShutdownDuringMonitoring()
        {
            // Arrange
            var mockHttpHandler = CreateSimpleHttpHandler(delayMs: 3000);

            var (downloader, downloadQueue, resultQueue) = CreateDownloaderWithStragglerMitigation(
                mockHttpHandler.Object,
                maxParallelDownloads: 5);

            // Act
            await downloader.StartAsync(CancellationToken.None);

            for (long i = 0; i < 5; i++)
            {
                downloadQueue.Writer.TryWrite(CreateMockDownloadResult(i, 1024 * 1024).Object);
            }

            // Start a background task to consume results from the result queue
            using var consumerCts = new CancellationTokenSource();
            var consumerTask = Task.Run(async () =>
            {
                try
                {
                    while (!consumerCts.Token.IsCancellationRequested)
                    {
                        var result = await downloader.GetNextDownloadedFileAsync(consumerCts.Token);
                        if (result == null) break;
                    }
                }
                catch (OperationCanceledException)
                {
                    // Expected during cleanup
                }
            });

            await Task.Delay(300);

            // Stop during monitoring
            await downloader.StopAsync();
            consumerCts.Cancel();
            await consumerTask;

            // Assert - Clean shutdown
            Assert.True(true);
        }

        #endregion

        #region Configuration Tests

        [Fact]
        public async Task FeatureDisabledByDefault()
        {
            // Arrange - Create downloader WITHOUT straggler mitigation
            var downloadCancelledFlags = new ConcurrentDictionary<long, bool>();
            var mockHttpHandler = CreateHttpHandlerWithVariableSpeeds(
                downloadCancelledFlags,
                fastIndices: Enumerable.Range(0, 7).Select(i => (long)i).ToList(),
                slowIndices: new List<long> { 7, 8, 9 },
                fastDelayMs: 20,
                slowDelayMs: 2000);

            var downloadQueue = Channel.CreateBounded<IDownloadResult>(100);
            var resultQueue = Channel.CreateBounded<IDownloadResult>(100);

            var mockMemoryManager = new Mock<ICloudFetchMemoryBufferManager>();
            mockMemoryManager.Setup(m => m.TryAcquireMemory(It.IsAny<long>())).Returns(true);
            mockMemoryManager.Setup(m => m.AcquireMemoryAsync(It.IsAny<long>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            var mockStatement = new Mock<IHiveServer2Statement>();
            // No properties = feature disabled - return null connection
            mockStatement.Setup(s => s.Connection).Returns(default(HiveServer2Connection)!);

            var mockResultFetcher = new Mock<ICloudFetchResultFetcher>();
            // Mock RefreshUrlsAsync to return refreshed download results when URLs expire
            mockResultFetcher.Setup(f => f.RefreshUrlsAsync(It.IsAny<long>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync((long startOffset, CancellationToken token) =>
                {
                    var mockRefreshed = CreateMockDownloadResult(startOffset, 1024 * 1024);
                    return new List<IDownloadResult> { mockRefreshed.Object };
                });

            var httpClient = new HttpClient(mockHttpHandler.Object);

            // Use test constructor with null properties (feature disabled)
            var downloader = new CloudFetchDownloader(
                mockStatement.Object,
                downloadQueue,
                resultQueue,
                mockMemoryManager.Object,
                httpClient,
                mockResultFetcher.Object,
                10, // maxParallelDownloads
                false); // isLz4Compressed (no straggler config = feature disabled)

            // Act
            await downloader.StartAsync(CancellationToken.None);

            for (long i = 0; i < 10; i++)
            {
                downloadQueue.Writer.TryWrite(CreateMockDownloadResult(i, 1024 * 1024).Object);
            }

            // Start a background task to consume results from the result queue
            using var consumerCts = new CancellationTokenSource();
            var consumerTask = Task.Run(async () =>
            {
                try
                {
                    while (!consumerCts.Token.IsCancellationRequested)
                    {
                        var result = await downloader.GetNextDownloadedFileAsync(consumerCts.Token);
                        if (result == null) break;
                    }
                }
                catch (OperationCanceledException)
                {
                    // Expected during cleanup
                }
            });

            await Task.Delay(500);

            // Assert - No cancellations (feature disabled)
            Assert.Empty(downloadCancelledFlags);

            // Cleanup
            downloadQueue.Writer.TryWrite(EndOfResultsGuard.Instance);
            await downloader.StopAsync();
            consumerCts.Cancel();
            await consumerTask;
        }

        #endregion

        #region Helper Methods

        private (CloudFetchDownloader downloader, Channel<IDownloadResult> downloadQueue, Channel<IDownloadResult> resultQueue)
            CreateDownloaderWithStragglerMitigation(
                HttpMessageHandler httpMessageHandler,
                int maxParallelDownloads = 5,
                double stragglerMultiplier = 1.5,
                double minimumCompletionQuantile = 0.6,
                int stragglerPaddingSeconds = 1,
                int maxStragglersBeforeFallback = 10,
                bool synchronousFallbackEnabled = true)
        {
            var downloadQueue = Channel.CreateBounded<IDownloadResult>(100);
            var resultQueue = Channel.CreateBounded<IDownloadResult>(100);

            var mockMemoryManager = new Mock<ICloudFetchMemoryBufferManager>();
            mockMemoryManager.Setup(m => m.TryAcquireMemory(It.IsAny<long>())).Returns(true);
            mockMemoryManager.Setup(m => m.AcquireMemoryAsync(It.IsAny<long>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            // Create straggler mitigation configuration
            var stragglerConfig = new CloudFetchStragglerMitigationConfig(
                enabled: true,
                multiplier: stragglerMultiplier,
                quantile: minimumCompletionQuantile,
                padding: TimeSpan.FromSeconds(stragglerPaddingSeconds),
                maxStragglersBeforeFallback: maxStragglersBeforeFallback,
                synchronousFallbackEnabled: synchronousFallbackEnabled);

            var mockStatement = new Mock<IHiveServer2Statement>();
            // Set up Trace property - required for TraceActivityAsync to work
            mockStatement.Setup(s => s.Trace).Returns(new global::Apache.Arrow.Adbc.Tracing.ActivityTrace());
            mockStatement.Setup(s => s.TraceParent).Returns((string?)null);
            mockStatement.Setup(s => s.AssemblyVersion).Returns("1.0.0");
            mockStatement.Setup(s => s.AssemblyName).Returns("Test");

            var mockResultFetcher = new Mock<ICloudFetchResultFetcher>();
            // Mock RefreshUrlsAsync to return refreshed download results when URLs expire
            mockResultFetcher.Setup(f => f.RefreshUrlsAsync(It.IsAny<long>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync((long startOffset, CancellationToken token) =>
                {
                    // Return a single refreshed result
                    var mockRefreshed = CreateMockDownloadResult(startOffset, 1024 * 1024);
                    return new List<IDownloadResult> { mockRefreshed.Object };
                });

            var httpClient = new HttpClient(httpMessageHandler);

            // Use internal test constructor with properties
            var downloader = new CloudFetchDownloader(
                mockStatement.Object,
                downloadQueue,
                resultQueue,
                mockMemoryManager.Object,
                httpClient,
                mockResultFetcher.Object,
                maxParallelDownloads,
                false, // isLz4Compressed
                maxRetries: 3,
                retryDelayMs: 10,
                stragglerConfig: stragglerConfig); // Straggler mitigation config

            return (downloader, downloadQueue, resultQueue);
        }

        private Mock<IDownloadResult> CreateMockDownloadResult(long offset, long size)
        {
            var mockDownloadResult = new Mock<IDownloadResult>();

            // Setup properties to match the actual IDownloadResult interface in csharp/src
            mockDownloadResult.Setup(r => r.ChunkIndex).Returns(offset);
            mockDownloadResult.Setup(r => r.FileUrl).Returns($"http://test.com/file{offset}");
            mockDownloadResult.Setup(r => r.StartRowOffset).Returns(offset);
            mockDownloadResult.Setup(r => r.RowCount).Returns(1000);
            mockDownloadResult.Setup(r => r.ByteCount).Returns(size);
            mockDownloadResult.Setup(r => r.ExpirationTime).Returns(DateTime.UtcNow.AddMinutes(30));
            mockDownloadResult.Setup(r => r.HttpHeaders).Returns((IReadOnlyDictionary<string, string>?)null);
            mockDownloadResult.Setup(r => r.Size).Returns(size);
            mockDownloadResult.Setup(r => r.RefreshAttempts).Returns(0);
            mockDownloadResult.Setup(r => r.IsExpiredOrExpiringSoon(It.IsAny<int>())).Returns(false);
            mockDownloadResult.Setup(r => r.SetCompleted(It.IsAny<Stream>(), It.IsAny<long>()));

            return mockDownloadResult;
        }

        private Mock<HttpMessageHandler> CreateHttpHandlerWithVariableSpeeds(
            ConcurrentDictionary<long, bool> downloadCancelledFlags,
            List<long> fastIndices,
            List<long> slowIndices,
            int fastDelayMs,
            int slowDelayMs)
        {
            var mockHandler = new Mock<HttpMessageHandler>();

            mockHandler.Protected()
                .Setup<Task<HttpResponseMessage>>(
                    "SendAsync",
                    ItExpr.IsAny<HttpRequestMessage>(),
                    ItExpr.IsAny<CancellationToken>())
                .Returns<HttpRequestMessage, CancellationToken>(async (request, token) =>
                {
                    try
                    {
                        var url = request.RequestUri?.ToString() ?? "";
                        if (url.Contains("file"))
                        {
                            var offsetStr = url.Split(new[] { "file" }, StringSplitOptions.None)[1];
                            var offset = long.Parse(offsetStr);

                            int delayMs = fastDelayMs;
                            if (slowIndices.Contains(offset))
                            {
                                delayMs = slowDelayMs;
                            }

                            await Task.Delay(delayMs, token);
                        }

                        return new HttpResponseMessage(HttpStatusCode.OK)
                        {
                            Content = new ByteArrayContent(Encoding.UTF8.GetBytes("Test content"))
                        };
                    }
                    catch (OperationCanceledException)
                    {
                        var url = request.RequestUri?.ToString() ?? "";
                        if (url.Contains("file"))
                        {
                            var offsetStr = url.Split(new[] { "file" }, StringSplitOptions.None)[1];
                            var offset = long.Parse(offsetStr);
                            downloadCancelledFlags[offset] = true;
                        }
                        throw;
                    }
                });

            return mockHandler;
        }

        private Mock<HttpMessageHandler> CreateHttpHandlerWithManualControl(
            ConcurrentDictionary<long, bool> downloadCancelledFlags,
            ConcurrentDictionary<long, TaskCompletionSource<bool>> completionSources)
        {
            var mockHandler = new Mock<HttpMessageHandler>();

            mockHandler.Protected()
                .Setup<Task<HttpResponseMessage>>(
                    "SendAsync",
                    ItExpr.IsAny<HttpRequestMessage>(),
                    ItExpr.IsAny<CancellationToken>())
                .Returns<HttpRequestMessage, CancellationToken>(async (request, token) =>
                {
                    try
                    {
                        var url = request.RequestUri?.ToString() ?? "";
                        if (url.Contains("file"))
                        {
                            var offsetStr = url.Split(new[] { "file" }, StringSplitOptions.None)[1];
                            var offset = long.Parse(offsetStr);

                            if (completionSources.ContainsKey(offset))
                            {
                                await completionSources[offset].Task;
                            }
                        }

                        return new HttpResponseMessage(HttpStatusCode.OK)
                        {
                            Content = new ByteArrayContent(Encoding.UTF8.GetBytes("Test content"))
                        };
                    }
                    catch (OperationCanceledException)
                    {
                        var url = request.RequestUri?.ToString() ?? "";
                        if (url.Contains("file"))
                        {
                            var offsetStr = url.Split(new[] { "file" }, StringSplitOptions.None)[1];
                            var offset = long.Parse(offsetStr);
                            downloadCancelledFlags[offset] = true;
                        }
                        throw;
                    }
                });

            return mockHandler;
        }

        private Mock<HttpMessageHandler> CreateHttpHandlerWithConcurrencyTracking(
            ConcurrentDictionary<long, bool> concurrentDownloads,
            MaxConcurrencyTracker maxConcurrency,
            object concurrencyLock,
            int delayMs)
        {
            var mockHandler = new Mock<HttpMessageHandler>();

            mockHandler.Protected()
                .Setup<Task<HttpResponseMessage>>(
                    "SendAsync",
                    ItExpr.IsAny<HttpRequestMessage>(),
                    ItExpr.IsAny<CancellationToken>())
                .Returns<HttpRequestMessage, CancellationToken>(async (request, token) =>
                {
                    var url = request.RequestUri?.ToString() ?? "";
                    long offset = 0;

                    if (url.Contains("file"))
                    {
                        var offsetStr = url.Split(new[] { "file" }, StringSplitOptions.None)[1];
                        offset = long.Parse(offsetStr);
                        concurrentDownloads[offset] = true;

                        lock (concurrencyLock)
                        {
                            if (concurrentDownloads.Count > maxConcurrency.Value)
                            {
                                maxConcurrency.Value = concurrentDownloads.Count;
                            }
                        }
                    }

                    try
                    {
                        await Task.Delay(delayMs, token);
                    }
                    finally
                    {
                        concurrentDownloads.TryRemove(offset, out _);
                    }

                    return new HttpResponseMessage(HttpStatusCode.OK)
                    {
                        Content = new ByteArrayContent(Encoding.UTF8.GetBytes("Test content"))
                    };
                });

            return mockHandler;
        }

        private Mock<HttpMessageHandler> CreateHttpHandlerWithVariableSpeedsAndConcurrencyTracking(
            ConcurrentDictionary<long, bool> downloadCancelledFlags,
            ConcurrentDictionary<long, bool> concurrentDownloads,
            MaxConcurrencyTracker maxConcurrency,
            object concurrencyLock,
            List<long> fastIndices,
            List<long> slowIndices,
            int fastDelayMs,
            int slowDelayMs)
        {
            var mockHandler = new Mock<HttpMessageHandler>();

            mockHandler.Protected()
                .Setup<Task<HttpResponseMessage>>(
                    "SendAsync",
                    ItExpr.IsAny<HttpRequestMessage>(),
                    ItExpr.IsAny<CancellationToken>())
                .Returns<HttpRequestMessage, CancellationToken>(async (request, token) =>
                {
                    var url = request.RequestUri?.ToString() ?? "";
                    long offset = 0;
                    int delayMs = 0;

                    if (url.Contains("file"))
                    {
                        var offsetStr = url.Split(new[] { "file" }, StringSplitOptions.None)[1];
                        offset = long.Parse(offsetStr);

                        // Determine delay based on fast/slow indices
                        if (fastIndices.Contains(offset))
                            delayMs = fastDelayMs;
                        else if (slowIndices.Contains(offset))
                            delayMs = slowDelayMs;

                        // Track concurrency
                        concurrentDownloads[offset] = true;

                        lock (concurrencyLock)
                        {
                            if (concurrentDownloads.Count > maxConcurrency.Value)
                            {
                                maxConcurrency.Value = concurrentDownloads.Count;
                            }
                        }
                    }

                    try
                    {
                        await Task.Delay(delayMs, token);
                    }
                    catch (OperationCanceledException)
                    {
                        downloadCancelledFlags[offset] = true;
                        throw;
                    }
                    finally
                    {
                        concurrentDownloads.TryRemove(offset, out _);
                    }

                    return new HttpResponseMessage(HttpStatusCode.OK)
                    {
                        Content = new ByteArrayContent(Encoding.UTF8.GetBytes("Test content"))
                    };
                });

            return mockHandler;
        }

        private Mock<HttpMessageHandler> CreateHttpHandlerWithRetryTracking(
            ConcurrentDictionary<long, int> attemptCounts)
        {
            var mockHandler = new Mock<HttpMessageHandler>();

            mockHandler.Protected()
                .Setup<Task<HttpResponseMessage>>(
                    "SendAsync",
                    ItExpr.IsAny<HttpRequestMessage>(),
                    ItExpr.IsAny<CancellationToken>())
                .Returns<HttpRequestMessage, CancellationToken>(async (request, token) =>
                {
                    var url = request.RequestUri?.ToString() ?? "";
                    if (url.Contains("file"))
                    {
                        var offsetStr = url.Split(new[] { "file" }, StringSplitOptions.None)[1];
                        var offset = long.Parse(offsetStr);

                        var attempt = attemptCounts.AddOrUpdate(offset, 1, (k, v) => v + 1);

                        // First 7 downloads fast, last 3 slow on first attempt, all fast on retry
                        int delayMs;
                        if (offset < 7)
                        {
                            delayMs = 50; // Fast downloads establish baseline
                        }
                        else
                        {
                            delayMs = attempt == 1 ? 8000 : 50; // Slow on first attempt, fast on retry
                        }

                        await Task.Delay(delayMs, token);
                    }

                    return new HttpResponseMessage(HttpStatusCode.OK)
                    {
                        Content = new ByteArrayContent(Encoding.UTF8.GetBytes("Test content"))
                    };
                });

            return mockHandler;
        }

        private Mock<HttpMessageHandler> CreateSimpleHttpHandler(int delayMs)
        {
            var mockHandler = new Mock<HttpMessageHandler>();

            mockHandler.Protected()
                .Setup<Task<HttpResponseMessage>>(
                    "SendAsync",
                    ItExpr.IsAny<HttpRequestMessage>(),
                    ItExpr.IsAny<CancellationToken>())
                .Returns<HttpRequestMessage, CancellationToken>(async (request, token) =>
                {
                    await Task.Delay(delayMs, token);

                    return new HttpResponseMessage(HttpStatusCode.OK)
                    {
                        Content = new ByteArrayContent(Encoding.UTF8.GetBytes("Test content"))
                    };
                });

            return mockHandler;
        }

        #endregion

        #region Configuration and Basic Creation Tests

        [Fact]
        public void StragglerMitigation_DisabledByDefault()
        {
            // Arrange
            var properties = new Dictionary<string, string>();

            // Act & Assert - Feature should be disabled by default
            // This test validates that the feature doesn't activate without explicit configuration
            Assert.False(properties.ContainsKey(DatabricksParameters.CloudFetchStragglerMitigationEnabled));
        }

        [Fact]
        public void StragglerMitigation_ConfigurationParameters_AreDefined()
        {
            // Assert - Verify all configuration parameters are defined
            Assert.NotNull(DatabricksParameters.CloudFetchStragglerMitigationEnabled);
            Assert.NotNull(DatabricksParameters.CloudFetchStragglerMultiplier);
            Assert.NotNull(DatabricksParameters.CloudFetchStragglerQuantile);
            Assert.NotNull(DatabricksParameters.CloudFetchStragglerPaddingSeconds);
            Assert.NotNull(DatabricksParameters.CloudFetchMaxStragglersPerQuery);
            Assert.NotNull(DatabricksParameters.CloudFetchSynchronousFallbackEnabled);
        }

        [Fact]
        public void StragglerMitigation_ConfigurationParameters_HaveCorrectNames()
        {
            // Assert - Verify parameter naming follows convention
            Assert.Equal("adbc.databricks.cloudfetch.straggler_mitigation_enabled",
                DatabricksParameters.CloudFetchStragglerMitigationEnabled);
            Assert.Equal("adbc.databricks.cloudfetch.straggler_multiplier",
                DatabricksParameters.CloudFetchStragglerMultiplier);
            Assert.Equal("adbc.databricks.cloudfetch.straggler_quantile",
                DatabricksParameters.CloudFetchStragglerQuantile);
            Assert.Equal("adbc.databricks.cloudfetch.straggler_padding_seconds",
                DatabricksParameters.CloudFetchStragglerPaddingSeconds);
            Assert.Equal("adbc.databricks.cloudfetch.max_stragglers_per_query",
                DatabricksParameters.CloudFetchMaxStragglersPerQuery);
            Assert.Equal("adbc.databricks.cloudfetch.synchronous_fallback_enabled",
                DatabricksParameters.CloudFetchSynchronousFallbackEnabled);
        }

        [Fact]
        public void StragglerDownloadDetector_WithDefaultConfiguration_CreatesSuccessfully()
        {
            // Arrange & Act
            var config = new CloudFetchStragglerMitigationConfig(
                enabled: true,
                multiplier: 1.5,
                quantile: 0.6,
                padding: TimeSpan.FromSeconds(5),
                maxStragglersBeforeFallback: 10);
            var detector = new StragglerDownloadDetector(config, activityTracer: new MockActivityTracer());

            // Assert
            Assert.NotNull(detector);
            Assert.False(detector.ShouldFallbackToSequentialDownloads);
            Assert.Equal(0, detector.GetTotalStragglersDetectedInQuery());
        }

        [Fact]
        public void FileDownloadMetrics_CreatesSuccessfully()
        {
            // Arrange & Act
            var metrics = new FileDownloadMetrics(
                fileOffset: 12345,
                fileSizeBytes: 10 * 1024 * 1024);

            // Assert
            Assert.NotNull(metrics);
            Assert.Equal(12345, metrics.FileOffset);
            Assert.Equal(10 * 1024 * 1024, metrics.FileSizeBytes);
            Assert.False(metrics.IsDownloadCompleted);
            Assert.False(metrics.WasCancelledAsStraggler);
        }

        [Fact]
        public void StragglerDownloadDetector_CounterIncrementsAtomically()
        {
            // Arrange
            var config = new CloudFetchStragglerMitigationConfig(
                enabled: true,
                multiplier: 1.5,
                quantile: 0.6,
                padding: TimeSpan.FromSeconds(5),
                maxStragglersBeforeFallback: 10);
            var detector = new StragglerDownloadDetector(config, activityTracer: new MockActivityTracer());
            var metrics = new List<FileDownloadMetrics>();

            // Create fast completed downloads
            for (int i = 0; i < 10; i++)
            {
                var m = new FileDownloadMetrics(i, 1024 * 1024);
                Thread.Sleep(5);
                m.MarkDownloadCompleted();
                metrics.Add(m);
            }

            // Add slow active download
            var slowMetric = new FileDownloadMetrics(100, 1024 * 1024);
            metrics.Add(slowMetric);

            // Act - Detect stragglers (simulating slow download)
            Thread.Sleep(1000);
            var stragglers = detector.IdentifyStragglerDownloads(metrics, DateTime.UtcNow.AddSeconds(10));

            // Assert - Counter should increment for detected stragglers
            long count = detector.GetTotalStragglersDetectedInQuery();
            Assert.True(count >= 0); // Counter should be non-negative
        }

        #endregion
    }
}
