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
using System.Net;
using System.Net.Http;
using System.Text;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using AdbcDrivers.Databricks.Reader.CloudFetch;
using AdbcDrivers.Databricks.Reader.CloudFetch.StragglerDownload;
using AdbcDrivers.Databricks.StatementExecution;
using AdbcDrivers.HiveServer2.Hive2;
using Apache.Arrow.Adbc;
using Apache.Arrow.Adbc.Tracing;
using Apache.Hive.Service.Rpc.Thrift;
using Moq;
using Moq.Protected;
using Xunit;

namespace AdbcDrivers.Databricks.Tests.Unit.Reader.CloudFetch
{
    public class CloudFetchChannelPipelineTests
    {
        private static readonly TimeSpan TestTimeout = TimeSpan.FromSeconds(10);

        [Fact]
        public async Task Pipeline_EmptyResults_CompletesCleanlyWithNoError()
        {
            var downloadQueue = CreateBoundedChannel(4);
            var resultQueue = CreateBoundedChannel(4);
            var memoryManager = new CloudFetchMemoryBufferManager(16);
            var mockClient = new Mock<IStatementExecutionClient>();
            var manifest = new ResultManifest
            {
                TotalChunkCount = 0,
                TotalRowCount = 0,
                Chunks = new List<ResultChunk>()
            };

            using var httpClient = new HttpClient(CreateMockHttpHandler(delayMs: 0).Object);
            using var activityTrace = new ActivityTrace("TestActivitySource");
            var statement = CreateMockStatement(activityTrace);

            var fetcher = new StatementExecutionResultFetcher(
                mockClient.Object,
                "stmt-empty",
                manifest,
                initialExternalLinks: null,
                memoryManager,
                downloadQueue);

            var downloader = new CloudFetchDownloader(
                statement.Object,
                downloadQueue,
                resultQueue,
                memoryManager,
                httpClient,
                fetcher,
                maxParallelDownloads: 3,
                isLz4Compressed: false);

            using var manager = new CloudFetchDownloadManager(
                fetcher,
                downloader,
                memoryManager,
                downloadQueue,
                resultQueue,
                new CloudFetchConfiguration());

            await manager.StartAsync();

            IDownloadResult? first = await WithTimeout(manager.GetNextDownloadedFileAsync(CancellationToken.None));

            Assert.Null(first);
            Assert.True(fetcher.IsCompleted);
            Assert.False(fetcher.HasError);
            Assert.True(downloader.IsCompleted);
            Assert.False(downloader.HasError);
            Assert.False(manager.HasMoreResults);
            Assert.Equal(0, memoryManager.UsedMemory);
        }

        [Fact]
        public async Task Pipeline_BoundedBackpressure_PreservesFifoOrderAndReleasesMemory()
        {
            const int chunkCount = 12;
            const int queueCapacity = 2;

            var downloadQueue = CreateBoundedChannel(queueCapacity);
            var resultQueue = CreateBoundedChannel(queueCapacity);
            var memoryManager = new CloudFetchMemoryBufferManager(16);

            var (manifest, initialLinks, mockClient) = CreateMockSeaChunks("stmt-fifo", chunkCount);
            using var httpClient = new HttpClient(CreateMockHttpHandler(delayMs: 5).Object);
            using var activityTrace = new ActivityTrace("TestActivitySource");
            var statement = CreateMockStatement(activityTrace);

            var fetcher = new StatementExecutionResultFetcher(
                mockClient.Object,
                "stmt-fifo",
                manifest,
                initialLinks,
                memoryManager,
                downloadQueue);

            var downloader = new CloudFetchDownloader(
                statement.Object,
                downloadQueue,
                resultQueue,
                memoryManager,
                httpClient,
                fetcher,
                maxParallelDownloads: 3,
                isLz4Compressed: false);

            using var manager = new CloudFetchDownloadManager(
                fetcher,
                downloader,
                memoryManager,
                downloadQueue,
                resultQueue,
                new CloudFetchConfiguration());

            await manager.StartAsync();

            var receivedIndices = new List<long>();
            while (true)
            {
                IDownloadResult? next = await WithTimeout(manager.GetNextDownloadedFileAsync(CancellationToken.None));
                if (next == null)
                {
                    break;
                }

                await WithTimeout(next.DownloadCompletedTask);
                using (var reader = new StreamReader(next.DataStream, Encoding.UTF8, detectEncodingFromByteOrderMarks: false, bufferSize: 1024, leaveOpen: true))
                {
                    string content = await reader.ReadToEndAsync();
                    Assert.Equal($"payload-chunk-{next.ChunkIndex}", content);
                }

                receivedIndices.Add(next.ChunkIndex);
                next.Dispose();
            }

            Assert.Equal(chunkCount, receivedIndices.Count);
            for (int i = 0; i < chunkCount; i++)
            {
                Assert.Equal(i, receivedIndices[i]);
            }

            Assert.False(manager.HasMoreResults);
            Assert.Equal(0, memoryManager.UsedMemory);
        }

        [Fact]
        public async Task Pipeline_EarlyCloseWithFullBoundedQueues_StopsPromptlyWithoutDownloaderOrFetcherErrors()
        {
            const int chunkCount = 20;
            const int queueCapacity = 2;

            var downloadQueue = CreateBoundedChannel(queueCapacity);
            var resultQueue = CreateBoundedChannel(queueCapacity);
            var memoryManager = new CloudFetchMemoryBufferManager(16);

            var (manifest, initialLinks, mockClient) = CreateMockSeaChunks("stmt-early-close", chunkCount);

            // Hold chunks >= 1 genuinely in flight at Dispose() so we exercise real in-flight cancellation.
            var inFlightStarted = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var mockHandler = new Mock<HttpMessageHandler>();
            mockHandler.Protected()
                .Setup<Task<HttpResponseMessage>>(
                    "SendAsync",
                    ItExpr.IsAny<HttpRequestMessage>(),
                    ItExpr.IsAny<CancellationToken>())
                .Returns<HttpRequestMessage, CancellationToken>(async (req, token) =>
                {
                    string path = req.RequestUri?.AbsolutePath ?? "/chunk/0";
                    if (path.EndsWith("/0", StringComparison.Ordinal))
                    {
                        return new HttpResponseMessage(HttpStatusCode.OK)
                        {
                            Content = new ByteArrayContent(Encoding.UTF8.GetBytes("payload-chunk-0"))
                        };
                    }

                    inFlightStarted.TrySetResult(true);
                    await Task.Delay(Timeout.Infinite, token);
                    return new HttpResponseMessage(HttpStatusCode.OK);
                });

            using var httpClient = new HttpClient(mockHandler.Object);
            using var activityTrace = new ActivityTrace("EarlyCloseTestSource");
            var statement = CreateMockStatement(activityTrace);

            // Assert only on events controlled by this pipeline (not unchanged DownloadFileAsync spans).
            var controlledErrorEvents = new ConcurrentBag<string>();
            using var listener = new ActivityListener
            {
                ShouldListenTo = s => s.Name == "EarlyCloseTestSource",
                Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
                ActivityStopped = activity =>
                {
                    foreach (ActivityEvent evt in activity.Events)
                    {
                        if (evt.Name == "cloudfetch.fetcher_unhandled_error" ||
                            evt.Name == "cloudfetch.downloader_stop_error" ||
                            evt.Name == "cloudfetch.fetcher_stop_error")
                        {
                            controlledErrorEvents.Add(evt.Name);
                        }
                        else if (evt.Name == "exception")
                        {
                            foreach (KeyValuePair<string, object?> tag in evt.Tags)
                            {
                                if (tag.Key == "error.context" &&
                                    tag.Value is string ctx &&
                                    (ctx == "cloudfetch.download_failed" ||
                                     ctx == "cloudfetch.error_state_set" ||
                                     ctx == "cloudfetch.download_loop"))
                                {
                                    controlledErrorEvents.Add(ctx);
                                }
                            }
                        }
                    }
                }
            };
            ActivitySource.AddActivityListener(listener);

            var fetcher = new StatementExecutionResultFetcher(
                mockClient.Object,
                "stmt-early-close",
                manifest,
                initialLinks,
                memoryManager,
                downloadQueue);

            var downloader = new CloudFetchDownloader(
                statement.Object,
                downloadQueue,
                resultQueue,
                memoryManager,
                httpClient,
                fetcher,
                maxParallelDownloads: 3,
                isLz4Compressed: false);

            var manager = new CloudFetchDownloadManager(
                fetcher,
                downloader,
                memoryManager,
                downloadQueue,
                resultQueue,
                new CloudFetchConfiguration());

            await manager.StartAsync();

            // Read chunk 0 and wait until a subsequent download is genuinely in flight.
            IDownloadResult? first = await WithTimeout(manager.GetNextDownloadedFileAsync(CancellationToken.None));
            Assert.NotNull(first);
            await WithTimeout(first!.DownloadCompletedTask);
            first.Dispose();
            await WithTimeout(inFlightStarted.Task);

            var sw = Stopwatch.StartNew();
            await WithTimeout(Task.Run(() => manager.Dispose()));
            sw.Stop();

            Assert.True(sw.Elapsed < TimeSpan.FromMilliseconds(500), $"Dispose took too long: {sw.Elapsed}");
            await WaitUntilAsync(() => memoryManager.UsedMemory == 0, TimeSpan.FromSeconds(5));
            Assert.False(fetcher.HasError, $"Fetcher should treat early close as cancellation, not error: {fetcher.Error}");
            Assert.False(downloader.HasError, $"Downloader should treat early close as cancellation, not error: {downloader.Error}");
            Assert.Empty(controlledErrorEvents);
            Assert.Equal(0, memoryManager.UsedMemory);
        }

        [Fact]
        public async Task Pipeline_DisposeWithTokenIgnoringStalledBodyStream_ReturnsPromptlyAndReleasesMemoryOnCompletion()
        {
            // Models net472 ConnectStream where ReadAsync ignores CancellationToken until socket timeout.
            var downloadQueue = CreateBoundedChannel(4);
            var resultQueue = CreateBoundedChannel(4);
            var memoryManager = new CloudFetchMemoryBufferManager(16);

            var stalledReadEntered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseStalledBody = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

            var mockHandler = new Mock<HttpMessageHandler>();
            mockHandler.Protected()
                .Setup<Task<HttpResponseMessage>>(
                    "SendAsync",
                    ItExpr.IsAny<HttpRequestMessage>(),
                    ItExpr.IsAny<CancellationToken>())
                .Returns<HttpRequestMessage, CancellationToken>((req, _) =>
                {
                    string path = req.RequestUri?.AbsolutePath ?? "/chunk/0";
                    if (path.EndsWith("/0", StringComparison.Ordinal))
                    {
                        return Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK)
                        {
                            Content = new ByteArrayContent(Encoding.UTF8.GetBytes("payload-chunk-0"))
                        });
                    }

                    byte[] payload = Encoding.UTF8.GetBytes("payload-chunk-stalled");
                    var stalledStream = new TokenIgnoringStalledStream(payload, stalledReadEntered, releaseStalledBody.Task);
                    var content = new StreamContent(stalledStream);
                    content.Headers.ContentLength = payload.Length;
                    return Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK) { Content = content });
                });

            var (manifest, initialLinks, mockClient) = CreateMockSeaChunks("stmt-stall", chunkCount: 4);
            using var httpClient = new HttpClient(mockHandler.Object);
            using var activityTrace = new ActivityTrace("StallTestSource");
            var statement = CreateMockStatement(activityTrace);

            var fetcher = new StatementExecutionResultFetcher(
                mockClient.Object,
                "stmt-stall",
                manifest,
                initialLinks,
                memoryManager,
                downloadQueue);

            var downloader = new CloudFetchDownloader(
                statement.Object,
                downloadQueue,
                resultQueue,
                memoryManager,
                httpClient,
                fetcher,
                maxParallelDownloads: 2,
                isLz4Compressed: false);

            var manager = new CloudFetchDownloadManager(
                fetcher,
                downloader,
                memoryManager,
                downloadQueue,
                resultQueue,
                new CloudFetchConfiguration());

            try
            {
                await manager.StartAsync();

                IDownloadResult? first = await WithTimeout(manager.GetNextDownloadedFileAsync(CancellationToken.None));
                Assert.NotNull(first);
                await WithTimeout(first!.DownloadCompletedTask);
                first.Dispose();

                // Wait until chunk 1's body stream is stalled inside ReadAsync ignoring cancellation.
                await WithTimeout(stalledReadEntered.Task);

                var sw = Stopwatch.StartNew();
                await WithTimeout(Task.Run(() => manager.Dispose()), TimeSpan.FromSeconds(2));
                sw.Stop();

                Assert.True(sw.Elapsed < TimeSpan.FromMilliseconds(500), $"Dispose blocked on stalled body stream: {sw.Elapsed}");
                Assert.False(releaseStalledBody.Task.IsCompleted);

                // Release the stalled stream and verify late completion disposes its stream and releases memory.
                releaseStalledBody.TrySetResult(true);
                await WaitUntilAsync(() => memoryManager.UsedMemory == 0, TimeSpan.FromSeconds(5));
                Assert.Equal(0, memoryManager.UsedMemory);
            }
            finally
            {
                releaseStalledBody.TrySetResult(true);
            }
        }

        [Fact]
        public async Task Downloader_CancelWhileResultQueueFull_DisposesUnenqueuedResultWhenDownloadSettles()
        {
            // Capacity-1 resultQueue with maxParallelDownloads=2: chunk 0 fills resultQueue,
            // chunk 1 starts downloading and suspends on resultQueue.Writer.WriteAsync.
            // Disposing must return promptly and still dispose chunk 1 once its download settles.
            var downloadQueue = CreateBoundedChannel(4);
            var resultQueue = CreateBoundedChannel(1);
            var memoryManager = new CloudFetchMemoryBufferManager(16);

            var chunk1Entered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseChunk1 = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

            var mockHandler = new Mock<HttpMessageHandler>();
            mockHandler.Protected()
                .Setup<Task<HttpResponseMessage>>(
                    "SendAsync",
                    ItExpr.IsAny<HttpRequestMessage>(),
                    ItExpr.IsAny<CancellationToken>())
                .Returns<HttpRequestMessage, CancellationToken>(async (req, _) =>
                {
                    string path = req.RequestUri?.AbsolutePath ?? "/chunk/0";
                    if (path.EndsWith("/1", StringComparison.Ordinal))
                    {
                        chunk1Entered.TrySetResult(true);
                        await releaseChunk1.Task;
                    }

                    return new HttpResponseMessage(HttpStatusCode.OK)
                    {
                        Content = new ByteArrayContent(Encoding.UTF8.GetBytes("payload"))
                    };
                });

            using var httpClient = new HttpClient(mockHandler.Object);
            using var activityTrace = new ActivityTrace("UnenqueuedTestSource");
            var statement = CreateMockStatement(activityTrace);

            var mockFetcher = new Mock<ICloudFetchResultFetcher>();
            mockFetcher.Setup(f => f.StartAsync(It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
            mockFetcher.Setup(f => f.StopAsync()).Returns(Task.CompletedTask);

            var downloader = new CloudFetchDownloader(
                statement.Object,
                downloadQueue,
                resultQueue,
                memoryManager,
                httpClient,
                mockFetcher.Object,
                maxParallelDownloads: 2,
                isLz4Compressed: false);

            var manager = new CloudFetchDownloadManager(
                mockFetcher.Object,
                downloader,
                memoryManager,
                downloadQueue,
                resultQueue,
                new CloudFetchConfiguration());

            try
            {
                await manager.StartAsync();

                var chunk0 = new DownloadResult(0, "http://mock.local/chunk/0", 0, 10, 64, DateTime.UtcNow.AddHours(1), memoryManager);
                var chunk1 = new DownloadResult(1, "http://mock.local/chunk/1", 10, 10, 64, DateTime.UtcNow.AddHours(1), memoryManager);
                await downloadQueue.Writer.WriteAsync(chunk0);
                await downloadQueue.Writer.WriteAsync(chunk1);

                // Wait until chunk 0 is in resultQueue (full) and chunk 1 has started downloading (suspended on WriteAsync).
                await WithTimeout(chunk1Entered.Task);
                await WaitUntilAsync(() => resultQueue.Reader.Count == 1, TimeSpan.FromSeconds(5));
                await Task.Delay(30);

                var sw = Stopwatch.StartNew();
                await WithTimeout(Task.Run(() => manager.Dispose()), TimeSpan.FromSeconds(2));
                sw.Stop();

                Assert.True(sw.Elapsed < TimeSpan.FromMilliseconds(500), $"Dispose blocked: {sw.Elapsed}");

                // Let chunk 1 finish; the unenqueued continuation must dispose chunk 1 and release its memory.
                releaseChunk1.TrySetResult(true);
                await WaitUntilAsync(() => memoryManager.UsedMemory == 0, TimeSpan.FromSeconds(5));
                Assert.Equal(0, memoryManager.UsedMemory);
                Assert.Throws<ObjectDisposedException>(() => _ = chunk1.DataStream);
            }
            finally
            {
                releaseChunk1.TrySetResult(true);
            }
        }

        [Fact]
        public async Task Downloader_LateFaultAfterStopAsync_DoesNotSetErrorOrEmitDownloadFailed()
        {
            var downloadQueue = CreateBoundedChannel(4);
            var resultQueue = CreateBoundedChannel(4);
            var memoryManager = new CloudFetchMemoryBufferManager(16);

            var handlerEntered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseWithFault = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

            var mockHandler = new Mock<HttpMessageHandler>();
            mockHandler.Protected()
                .Setup<Task<HttpResponseMessage>>(
                    "SendAsync",
                    ItExpr.IsAny<HttpRequestMessage>(),
                    ItExpr.IsAny<CancellationToken>())
                .Returns<HttpRequestMessage, CancellationToken>(async (_, _) =>
                {
                    handlerEntered.TrySetResult(true);
                    await releaseWithFault.Task;
                    throw new IOException("late socket error after shutdown");
                });

            using var httpClient = new HttpClient(mockHandler.Object);
            using var activityTrace = new ActivityTrace("LateFaultTestSource");
            var statement = CreateMockStatement(activityTrace);

            var downloadActivityStopped = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var downloadFailedEvents = new ConcurrentBag<string>();
            using var listener = new ActivityListener
            {
                ShouldListenTo = s => s.Name == "LateFaultTestSource",
                Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
                ActivityStopped = activity =>
                {
                    foreach (ActivityEvent evt in activity.Events)
                    {
                        if (evt.Name == "exception")
                        {
                            foreach (KeyValuePair<string, object?> tag in evt.Tags)
                            {
                                if (tag.Key == "error.context" &&
                                    tag.Value is string ctx &&
                                    (ctx == "cloudfetch.download_failed" || ctx == "cloudfetch.error_state_set"))
                                {
                                    downloadFailedEvents.Add(ctx);
                                }
                            }
                        }
                    }

                    if (activity.OperationName == "DownloadFile")
                    {
                        downloadActivityStopped.TrySetResult(true);
                    }
                }
            };
            ActivitySource.AddActivityListener(listener);

            var mockResult = new Mock<IDownloadResult>();
            mockResult.Setup(r => r.ChunkIndex).Returns(0);
            mockResult.Setup(r => r.FileUrl).Returns("http://mock.local/chunk/0");
            mockResult.Setup(r => r.StartRowOffset).Returns(0);
            mockResult.Setup(r => r.Size).Returns(64);
            mockResult.Setup(r => r.ExpirationTime).Returns(DateTime.UtcNow.AddHours(1));
            mockResult.Setup(r => r.IsExpiredOrExpiringSoon(It.IsAny<int>())).Returns(false);

            var downloader = new CloudFetchDownloader(
                statement.Object,
                downloadQueue,
                resultQueue,
                memoryManager,
                httpClient,
                new Mock<ICloudFetchResultFetcher>().Object,
                maxParallelDownloads: 1,
                isLz4Compressed: false,
                maxRetries: 1,
                retryTimeoutSeconds: 5,
                retryDelayMs: 1);

            await downloader.StartAsync(CancellationToken.None);
            await downloadQueue.Writer.WriteAsync(mockResult.Object);
            await WithTimeout(handlerEntered.Task);

            // StopAsync cancels the downloader token and returns immediately while SendAsync is still gated.
            await WithTimeout(downloader.StopAsync());

            // Now let the abandoned download fault after shutdown cancellation.
            releaseWithFault.SetResult(true);
            await WithTimeout(downloadActivityStopped.Task);
            // Allow the ContinueWith callback on DownloadFileAsync to finish running.
            await Task.Delay(50);

            Assert.False(downloader.HasError);
            Assert.Null(downloader.Error);
            mockResult.Verify(r => r.SetFailed(It.IsAny<Exception>()), Times.Never);
            Assert.Empty(downloadFailedEvents);
        }

        [Fact]
        public async Task Pipeline_DisposeAfterEndOfResultsGuardWithStalledDownload_ReturnsPromptlyAndReleasesMemoryOnCompletion()
        {
            // Small result set (2 chunks): EndOfResultsGuard is dequeued while chunk 1 is stalled
            // in a token-ignoring body read (modeling net472 ConnectStream). Closing must not block
            // waiting on Task.WhenAll after the guard.
            var downloadQueue = CreateBoundedChannel(4);
            var resultQueue = CreateBoundedChannel(4);
            var memoryManager = new CloudFetchMemoryBufferManager(16);

            var stalledReadEntered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseStalledBody = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

            var mockHandler = new Mock<HttpMessageHandler>();
            mockHandler.Protected()
                .Setup<Task<HttpResponseMessage>>(
                    "SendAsync",
                    ItExpr.IsAny<HttpRequestMessage>(),
                    ItExpr.IsAny<CancellationToken>())
                .Returns<HttpRequestMessage, CancellationToken>((req, _) =>
                {
                    string path = req.RequestUri?.AbsolutePath ?? "/chunk/0";
                    if (path.EndsWith("/0", StringComparison.Ordinal))
                    {
                        return Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK)
                        {
                            Content = new ByteArrayContent(Encoding.UTF8.GetBytes("payload-chunk-0"))
                        });
                    }

                    byte[] payload = Encoding.UTF8.GetBytes("payload-chunk-1-stalled");
                    var stalledStream = new TokenIgnoringStalledStream(payload, stalledReadEntered, releaseStalledBody.Task);
                    var content = new StreamContent(stalledStream);
                    content.Headers.ContentLength = payload.Length;
                    return Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK) { Content = content });
                });

            using var httpClient = new HttpClient(mockHandler.Object);
            using var activityTrace = new ActivityTrace("EndGuardStallSource");
            var statement = CreateMockStatement(activityTrace);

            var mockFetcher = new Mock<ICloudFetchResultFetcher>();
            mockFetcher.Setup(f => f.StartAsync(It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
            mockFetcher.Setup(f => f.StopAsync()).Returns(Task.CompletedTask);

            var downloader = new CloudFetchDownloader(
                statement.Object,
                downloadQueue,
                resultQueue,
                memoryManager,
                httpClient,
                mockFetcher.Object,
                maxParallelDownloads: 2,
                isLz4Compressed: false);

            var manager = new CloudFetchDownloadManager(
                mockFetcher.Object,
                downloader,
                memoryManager,
                downloadQueue,
                resultQueue,
                new CloudFetchConfiguration());

            try
            {
                await manager.StartAsync();

                var chunk0 = new DownloadResult(0, "http://mock.local/chunk/0", 0, 10, 64, DateTime.UtcNow.AddHours(1), memoryManager);
                var chunk1 = new DownloadResult(1, "http://mock.local/chunk/1", 10, 10, 64, DateTime.UtcNow.AddHours(1), memoryManager);
                await downloadQueue.Writer.WriteAsync(chunk0);
                await downloadQueue.Writer.WriteAsync(chunk1);
                await downloadQueue.Writer.WriteAsync(EndOfResultsGuard.Instance);

                // Read chunk 0 and wait until chunk 1 is stalled AND EndOfResultsGuard has been dequeued.
                IDownloadResult? first = await WithTimeout(manager.GetNextDownloadedFileAsync(CancellationToken.None));
                Assert.Same(chunk0, first);
                await WithTimeout(first!.DownloadCompletedTask);
                first.Dispose();

                await WithTimeout(stalledReadEntered.Task);
                await WaitUntilAsync(() => downloadQueue.Reader.Count == 0, TimeSpan.FromSeconds(5));
                await Task.Delay(30);

                var sw = Stopwatch.StartNew();
                await WithTimeout(Task.Run(() => manager.Dispose()), TimeSpan.FromSeconds(2));
                sw.Stop();

                Assert.True(sw.Elapsed < TimeSpan.FromMilliseconds(500), $"Dispose blocked after EndOfResultsGuard: {sw.Elapsed}");
                Assert.False(releaseStalledBody.Task.IsCompleted);

                releaseStalledBody.TrySetResult(true);
                await WaitUntilAsync(() => memoryManager.UsedMemory == 0, TimeSpan.FromSeconds(5));
                Assert.Equal(0, memoryManager.UsedMemory);
            }
            finally
            {
                releaseStalledBody.TrySetResult(true);
            }
        }

        [Fact]
        public async Task ThriftFetcher_CancelledWhileProcessInitialResultsWaitingOnFullChannel_DoesNotSetError()
        {
            // Capacity-1 downloadQueue with 4 initial direct-result links: link 0 fills the channel,
            // link 1 suspends ProcessInitialResultsAsync on WriteAsync; StopAsync cancels cleanly.
            var downloadQueue = CreateBoundedChannel(1);
            var memoryManager = new CloudFetchMemoryBufferManager(16);

            var initialLinks = new List<TSparkArrowResultLink>();
            for (int i = 0; i < 4; i++)
            {
                initialLinks.Add(new TSparkArrowResultLink
                {
                    FileLink = $"http://mock.local/chunk/{i}",
                    StartRowOffset = i * 100L,
                    RowCount = 100,
                    BytesNum = 64,
                    ExpiryTime = DateTimeOffset.UtcNow.AddHours(1).ToUnixTimeMilliseconds()
                });
            }

            var initialResults = new TFetchResultsResp
            {
                Status = new TStatus { StatusCode = TStatusCode.SUCCESS_STATUS },
                Results = new TRowSet { ResultLinks = initialLinks },
                HasMoreRows = false
            };

            using var activityTrace = new ActivityTrace("ThriftInitialCancelSource");
            var mockStatement = CreateMockStatement(activityTrace);
            var mockResponse = new Mock<IResponse>();

            var fetcher = new ThriftResultFetcher(
                mockStatement.Object,
                mockResponse.Object,
                initialResults,
                batchSize: 100,
                memoryManager,
                downloadQueue);

            await fetcher.StartAsync(CancellationToken.None);

            // Wait until link 0 has filled the capacity-1 channel and ProcessInitialResultsAsync is suspended on link 1.
            await WaitUntilAsync(() => downloadQueue.Reader.Count == 1, TimeSpan.FromSeconds(5));
            await Task.Delay(30);
            Assert.False(fetcher.IsCompleted);

            await WithTimeout(fetcher.StopAsync());

            Assert.True(fetcher.IsCompleted);
            Assert.False(fetcher.HasError, $"Cancellation during ProcessInitialResultsAsync should not set error: {fetcher.Error}");
            Assert.Null(fetcher.Error);
        }

        [Fact]
        public async Task Downloader_CancelledBetweenMemoryAcquireAndDownloadStart_DoesNotSetErrorOrStartDownload()
        {
            var downloadQueue = CreateBoundedChannel(4);
            var resultQueue = CreateBoundedChannel(4);
            using var cts = new CancellationTokenSource();

            var mockMemoryManager = new Mock<ICloudFetchMemoryBufferManager>();
            mockMemoryManager
                .Setup(m => m.AcquireMemoryAsync(It.IsAny<long>(), It.IsAny<CancellationToken>()))
                .Returns(() =>
                {
                    // Cancel right after acquiring memory so the pre-start ThrowIfCancellationRequested
                    // and its OperationCanceledException catch run deterministically.
                    cts.Cancel();
                    return Task.CompletedTask;
                });

            bool sendAsyncCalled = false;
            var mockHandler = new Mock<HttpMessageHandler>();
            mockHandler.Protected()
                .Setup<Task<HttpResponseMessage>>(
                    "SendAsync",
                    ItExpr.IsAny<HttpRequestMessage>(),
                    ItExpr.IsAny<CancellationToken>())
                .Returns<HttpRequestMessage, CancellationToken>((_, _) =>
                {
                    sendAsyncCalled = true;
                    return Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK));
                });

            using var httpClient = new HttpClient(mockHandler.Object);
            using var activityTrace = new ActivityTrace("PreStartCancelSource");
            var statement = CreateMockStatement(activityTrace);

            var unexpectedEvents = new ConcurrentBag<string>();
            using var listener = new ActivityListener
            {
                ShouldListenTo = s => s.Name == "PreStartCancelSource",
                Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
                ActivityStopped = activity =>
                {
                    if (activity.OperationName == "DownloadFile")
                    {
                        unexpectedEvents.Add("DownloadFile");
                    }

                    foreach (ActivityEvent evt in activity.Events)
                    {
                        if (evt.Name == "cloudfetch.download_failed_all_retries")
                        {
                            unexpectedEvents.Add(evt.Name);
                        }
                        else if (evt.Name == "exception")
                        {
                            foreach (KeyValuePair<string, object?> tag in evt.Tags)
                            {
                                if (tag.Key == "error.context" &&
                                    tag.Value is string ctx &&
                                    (ctx == "cloudfetch.error_state_set" || ctx == "cloudfetch.download_loop"))
                                {
                                    unexpectedEvents.Add(ctx);
                                }
                            }
                        }
                    }
                }
            };
            ActivitySource.AddActivityListener(listener);

            var mockResult = new Mock<IDownloadResult>();
            mockResult.Setup(r => r.ChunkIndex).Returns(0);
            mockResult.Setup(r => r.FileUrl).Returns("http://mock.local/chunk/0");
            mockResult.Setup(r => r.StartRowOffset).Returns(0);
            mockResult.Setup(r => r.Size).Returns(64);
            mockResult.Setup(r => r.ExpirationTime).Returns(DateTime.UtcNow.AddHours(1));
            mockResult.Setup(r => r.IsExpiredOrExpiringSoon(It.IsAny<int>())).Returns(false);

            var downloader = new CloudFetchDownloader(
                statement.Object,
                downloadQueue,
                resultQueue,
                mockMemoryManager.Object,
                httpClient,
                new Mock<ICloudFetchResultFetcher>().Object,
                maxParallelDownloads: 1,
                isLz4Compressed: false);

            await downloader.StartAsync(cts.Token);
            await downloadQueue.Writer.WriteAsync(mockResult.Object);

            await WaitUntilAsync(() => downloader.IsCompleted, TimeSpan.FromSeconds(5));
            await WithTimeout(downloader.StopAsync());

            Assert.True(downloader.IsCompleted);
            Assert.False(downloader.HasError, $"Pre-start cancellation should not set error: {downloader.Error}");
            Assert.Null(downloader.Error);
            Assert.False(sendAsyncCalled);
            Assert.Empty(unexpectedEvents);
            mockMemoryManager.Verify(m => m.ReleaseMemory(64), Times.Once);
        }

        [Fact]
        public async Task SequentialDownloadPermit_DisposeAfterDetectorDisposed_DoesNotThrow()
        {
            var config = new CloudFetchStragglerMitigationConfig(
                enabled: true,
                multiplier: 1.5,
                quantile: 0.6,
                padding: TimeSpan.FromSeconds(1),
                maxStragglersBeforeFallback: 0,
                synchronousFallbackEnabled: true);

            using var activityTrace = new ActivityTrace("PermitDisposeSource");
            var statement = CreateMockStatement(activityTrace);
            var detector = new StragglerDownloadDetector(config, statement.Object);

            SequentialDownloadPermit permit = await detector.AcquireSequentialPermitIfNeeded(CancellationToken.None, activity: null);
            Assert.NotSame(SequentialDownloadPermit.NoOp, permit);

            detector.Dispose();

            // Must not throw ObjectDisposedException when an in-flight download finishes after detector disposal.
            permit.Dispose();
        }

        [Fact]
        public async Task Downloader_CancellationWhileWaitingForResult_ReturnsNullWithoutError()
        {
            var downloadQueue = CreateBoundedChannel(4);
            var resultQueue = CreateBoundedChannel(4);
            var memoryManager = new CloudFetchMemoryBufferManager(16);
            using var httpClient = new HttpClient(CreateMockHttpHandler(delayMs: 0).Object);
            using var activityTrace = new ActivityTrace("TestActivitySource");
            var statement = CreateMockStatement(activityTrace);

            var downloader = new CloudFetchDownloader(
                statement.Object,
                downloadQueue,
                resultQueue,
                memoryManager,
                httpClient,
                new Mock<ICloudFetchResultFetcher>().Object,
                maxParallelDownloads: 2,
                isLz4Compressed: false);

            await downloader.StartAsync(CancellationToken.None);

            using var cts = new CancellationTokenSource();
            Task<IDownloadResult?> readTask = downloader.GetNextDownloadedFileAsync(cts.Token);

            await Task.Delay(30);
            Assert.False(readTask.IsCompleted);

            cts.Cancel();
            IDownloadResult? result = await WithTimeout(readTask);

            Assert.Null(result);
            Assert.False(downloader.HasError);

            await downloader.StopAsync();
        }

        [Fact]
        public async Task Downloader_ErrorCompletingResultChannelWhileConsumerAwaits_ThrowsAdbcException()
        {
            // Regression test: if the consumer is already awaiting GetNextDownloadedFileAsync when
            // a download error causes CompleteWithError() to close _resultQueue, ChannelClosedException
            // must surface AdbcException instead of returning null as a clean end-of-results.
            var downloadQueue = CreateBoundedChannel(4);
            var resultQueue = CreateBoundedChannel(4);
            var memoryManager = new CloudFetchMemoryBufferManager(16);

            var gate = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var mockHandler = new Mock<HttpMessageHandler>();
            mockHandler.Protected()
                .Setup<Task<HttpResponseMessage>>(
                    "SendAsync",
                    ItExpr.IsAny<HttpRequestMessage>(),
                    ItExpr.IsAny<CancellationToken>())
                .Returns<HttpRequestMessage, CancellationToken>(async (_, token) =>
                {
                    await gate.Task;
                    return new HttpResponseMessage(HttpStatusCode.InternalServerError);
                });

            using var httpClient = new HttpClient(mockHandler.Object);
            using var activityTrace = new ActivityTrace("TestActivitySource");
            var statement = CreateMockStatement(activityTrace);

            var downloader = new CloudFetchDownloader(
                statement.Object,
                downloadQueue,
                resultQueue,
                memoryManager,
                httpClient,
                new Mock<ICloudFetchResultFetcher>().Object,
                maxParallelDownloads: 1,
                isLz4Compressed: false,
                maxRetries: 1,
                retryTimeoutSeconds: 5,
                retryDelayMs: 1);

            await downloader.StartAsync(CancellationToken.None);

            // Enqueue one failing chunk + end guard. The consumer reads chunk 0 first, then awaits chunk 1.
            var failingChunk = new DownloadResult(
                chunkIndex: 0,
                fileUrl: "http://mock.local/chunk/0",
                startRowOffset: 0,
                rowCount: 10,
                byteCount: 64,
                expirationTime: DateTime.UtcNow.AddHours(1),
                memoryManager: memoryManager);

            await downloadQueue.Writer.WriteAsync(failingChunk);
            await downloadQueue.Writer.WriteAsync(EndOfResultsGuard.Instance);

            // Dequeue chunk 0 (queued before HTTP completes), then start awaiting the next file.
            IDownloadResult? chunk0 = await WithTimeout(downloader.GetNextDownloadedFileAsync(CancellationToken.None));
            Assert.Same(failingChunk, chunk0);

            Task<IDownloadResult?> waitingNextTask = downloader.GetNextDownloadedFileAsync(CancellationToken.None);
            await Task.Delay(30);
            Assert.False(waitingNextTask.IsCompleted);

            // Now let chunk 0 fail, which triggers SetError + CompleteWithError() closing _resultQueue.
            gate.SetResult(true);

            await WithTimeout(Assert.ThrowsAsync<AdbcException>(() => waitingNextTask));
            Assert.True(downloader.HasError);

            chunk0!.Dispose();
            await downloader.StopAsync();
        }

        [Fact]
        public async Task Downloader_ResultChannelClosedWithoutError_ReturnsNullAndMarksCompleted()
        {
            var downloadQueue = CreateBoundedChannel(4);
            var resultQueue = CreateBoundedChannel(4);
            var memoryManager = new CloudFetchMemoryBufferManager(16);
            using var httpClient = new HttpClient(CreateMockHttpHandler(delayMs: 0).Object);
            using var activityTrace = new ActivityTrace("TestActivitySource");
            var statement = CreateMockStatement(activityTrace);

            var downloader = new CloudFetchDownloader(
                statement.Object,
                downloadQueue,
                resultQueue,
                memoryManager,
                httpClient,
                new Mock<ICloudFetchResultFetcher>().Object,
                maxParallelDownloads: 1,
                isLz4Compressed: false);

            await downloader.StartAsync(CancellationToken.None);

            Task<IDownloadResult?> waitingTask = downloader.GetNextDownloadedFileAsync(CancellationToken.None);
            await Task.Delay(20);
            Assert.False(waitingTask.IsCompleted);

            // Close channel cleanly without writing EndOfResultsGuard
            resultQueue.Writer.TryComplete();

            IDownloadResult? result = await WithTimeout(waitingTask);
            Assert.Null(result);
            Assert.True(downloader.IsCompleted);
            Assert.False(downloader.HasError);

            await downloader.StopAsync();
        }

        [Fact]
        public async Task Pipeline_ThriftFetcherMidStreamError_SurfacesFetcherExceptionAfterQueuedChunks()
        {
            var downloadQueue = CreateBoundedChannel(4);
            var resultQueue = CreateBoundedChannel(4);
            var memoryManager = new CloudFetchMemoryBufferManager(16);

            var mockClient = new Mock<TCLIService.IAsync>();
            int callCount = 0;
            mockClient.Setup(c => c.FetchResults(It.IsAny<TFetchResultsReq>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync(() =>
                {
                    if (Interlocked.Increment(ref callCount) == 1)
                    {
                        var link = new TSparkArrowResultLink
                        {
                            FileLink = "http://mock.local/chunk/0",
                            StartRowOffset = 0,
                            RowCount = 10,
                            BytesNum = 15,
                            ExpiryTime = DateTimeOffset.UtcNow.AddHours(1).ToUnixTimeMilliseconds()
                        };
                        var rowSet = new TRowSet { ResultLinks = new List<TSparkArrowResultLink> { link } };
                        return new TFetchResultsResp
                        {
                            Status = new TStatus { StatusCode = TStatusCode.SUCCESS_STATUS },
                            Results = rowSet,
                            HasMoreRows = true
                        };
                    }

                    return new TFetchResultsResp
                    {
                        Status = new TStatus
                        {
                            StatusCode = TStatusCode.ERROR_STATUS,
                            ErrorMessage = "warehouse stopped mid-fetch"
                        },
                        HasMoreRows = false
                    };
                });

            using var activityTrace = new ActivityTrace("TestActivitySource");
            var mockStatement = CreateMockStatement(activityTrace);
            mockStatement.Setup(s => s.Client).Returns(mockClient.Object);
            mockStatement.Setup(s => s.QueryTimeoutSeconds).Returns(30);

            var mockResponse = new Mock<IResponse>();
            mockResponse.Setup(r => r.OperationHandle).Returns(new TOperationHandle());

            using var httpClient = new HttpClient(CreateMockHttpHandler(delayMs: 5).Object);
            var fetcher = new ThriftResultFetcher(
                mockStatement.Object,
                mockResponse.Object,
                initialResults: null,
                batchSize: 100,
                memoryManager,
                downloadQueue);

            var downloader = new CloudFetchDownloader(
                mockStatement.Object,
                downloadQueue,
                resultQueue,
                memoryManager,
                httpClient,
                fetcher,
                maxParallelDownloads: 2,
                isLz4Compressed: false);

            using var manager = new CloudFetchDownloadManager(
                fetcher,
                downloader,
                memoryManager,
                downloadQueue,
                resultQueue,
                new CloudFetchConfiguration());

            await manager.StartAsync();

            // First chunk succeeds
            IDownloadResult? first = await WithTimeout(manager.GetNextDownloadedFileAsync(CancellationToken.None));
            Assert.NotNull(first);
            await WithTimeout(first!.DownloadCompletedTask);
            first.Dispose();

            // Next call must surface the Thrift fetcher error instead of silently returning null
            DatabricksException ex = await WithTimeout(
                Assert.ThrowsAsync<DatabricksException>(() => manager.GetNextDownloadedFileAsync(CancellationToken.None)));
            Assert.Contains("warehouse stopped mid-fetch", ex.Message);
            Assert.Equal(0, memoryManager.UsedMemory);
        }

        [Fact]
        public async Task Pipeline_ThirtyConcurrentReadersWithRandomCancels_CompletesWithoutHangsLeaksOrErrors()
        {
            const int readerCount = 30;
            const int chunksPerReader = 10;

            var unobservedExceptions = new ConcurrentBag<Exception>();
            EventHandler<UnobservedTaskExceptionEventArgs> handler = (_, e) =>
            {
                unobservedExceptions.Add(e.Exception);
                e.SetObserved();
            };
            TaskScheduler.UnobservedTaskException += handler;

            try
            {
                using var httpClient = new HttpClient(CreateMockHttpHandler(delayMs: 4).Object);
                var memoryManagers = new CloudFetchMemoryBufferManager[readerCount];
                var tasks = new Task[readerCount];

                for (int r = 0; r < readerCount; r++)
                {
                    int readerIndex = r;
                    bool cancelEarly = readerIndex % 2 == 1;
                    int cancelAfterChunks = (readerIndex % 4) + 1;

                    var memoryManager = new CloudFetchMemoryBufferManager(16);
                    memoryManagers[readerIndex] = memoryManager;

                    tasks[readerIndex] = Task.Run(async () =>
                    {
                        var downloadQueue = CreateBoundedChannel(4);
                        var resultQueue = CreateBoundedChannel(4);
                        var (manifest, initialLinks, mockClient) = CreateMockSeaChunks($"stmt-stress-{readerIndex}", chunksPerReader);
                        using var activityTrace = new ActivityTrace($"StressTrace-{readerIndex}");
                        var statement = CreateMockStatement(activityTrace);

                        var fetcher = new StatementExecutionResultFetcher(
                            mockClient.Object,
                            $"stmt-stress-{readerIndex}",
                            manifest,
                            initialLinks,
                            memoryManager,
                            downloadQueue);

                        var downloader = new CloudFetchDownloader(
                            statement.Object,
                            downloadQueue,
                            resultQueue,
                            memoryManager,
                            httpClient,
                            fetcher,
                            maxParallelDownloads: 3,
                            isLz4Compressed: false);

                        using var manager = new CloudFetchDownloadManager(
                            fetcher,
                            downloader,
                            memoryManager,
                            downloadQueue,
                            resultQueue,
                            new CloudFetchConfiguration());

                        await manager.StartAsync();

                        int chunksRead = 0;
                        while (true)
                        {
                            IDownloadResult? next = await manager.GetNextDownloadedFileAsync(CancellationToken.None);
                            if (next == null)
                            {
                                break;
                            }

                            await next.DownloadCompletedTask;
                            Assert.Equal(chunksRead, next.ChunkIndex);
                            next.Dispose();
                            chunksRead++;

                            if (cancelEarly && chunksRead >= cancelAfterChunks)
                            {
                                break;
                            }
                        }

                        if (!cancelEarly)
                        {
                            Assert.Equal(chunksPerReader, chunksRead);
                        }

                        manager.Dispose();
                        Assert.False(fetcher.HasError, $"Reader {readerIndex} fetcher error: {fetcher.Error}");
                        Assert.False(downloader.HasError, $"Reader {readerIndex} downloader error: {downloader.Error}");
                    });
                }

                await WithTimeout(Task.WhenAll(tasks));

                await WaitUntilAsync(
                    () =>
                    {
                        for (int r = 0; r < readerCount; r++)
                        {
                            if (memoryManagers[r].UsedMemory != 0)
                            {
                                return false;
                            }
                        }
                        return true;
                    },
                    TimeSpan.FromSeconds(5));

                for (int r = 0; r < readerCount; r++)
                {
                    Assert.Equal(0, memoryManagers[r].UsedMemory);
                }

                GC.Collect();
                GC.WaitForPendingFinalizers();
                GC.Collect();

                Assert.Empty(unobservedExceptions);
            }
            finally
            {
                TaskScheduler.UnobservedTaskException -= handler;
            }
        }

        private static Channel<IDownloadResult> CreateBoundedChannel(int capacity) =>
            Channel.CreateBounded<IDownloadResult>(new BoundedChannelOptions(capacity)
            {
                FullMode = BoundedChannelFullMode.Wait
            });

        private static Mock<IHiveServer2Statement> CreateMockStatement(ActivityTrace activityTrace)
        {
            var statement = new Mock<IHiveServer2Statement>();
            statement.Setup(s => s.Trace).Returns(activityTrace);
            statement.Setup(s => s.TraceParent).Returns((string?)null);
            statement.Setup(s => s.AssemblyVersion).Returns("1.0.0");
            statement.Setup(s => s.AssemblyName).Returns("TestAssembly");
            return statement;
        }

        private static Mock<HttpMessageHandler> CreateMockHttpHandler(int delayMs)
        {
            var mockHandler = new Mock<HttpMessageHandler>();
            mockHandler.Protected()
                .Setup<Task<HttpResponseMessage>>(
                    "SendAsync",
                    ItExpr.IsAny<HttpRequestMessage>(),
                    ItExpr.IsAny<CancellationToken>())
                .Returns<HttpRequestMessage, CancellationToken>(async (req, token) =>
                {
                    if (delayMs > 0)
                    {
                        await Task.Delay(delayMs, token);
                    }

                    string path = req.RequestUri?.AbsolutePath ?? "/chunk/0";
                    string chunkId = path.Substring(path.LastIndexOf('/') + 1);
                    byte[] payload = Encoding.UTF8.GetBytes($"payload-chunk-{chunkId}");
                    return new HttpResponseMessage(HttpStatusCode.OK)
                    {
                        Content = new ByteArrayContent(payload)
                    };
                });
            return mockHandler;
        }

        private static (ResultManifest manifest, List<ExternalLink> initialLinks, Mock<IStatementExecutionClient> mockClient)
            CreateMockSeaChunks(string statementId, int chunkCount)
        {
            var chunks = new List<ResultChunk>(chunkCount);
            for (int i = 0; i < chunkCount; i++)
            {
                chunks.Add(new ResultChunk
                {
                    ChunkIndex = i,
                    RowOffset = i * 100L,
                    RowCount = 100,
                    ByteCount = 64
                });
            }

            var manifest = new ResultManifest
            {
                TotalChunkCount = chunkCount,
                TotalRowCount = chunkCount * 100L,
                Chunks = chunks
            };

            string expiration = DateTime.UtcNow.AddHours(1).ToString("O");
            var initialLinks = new List<ExternalLink>
            {
                new ExternalLink
                {
                    ChunkIndex = 0,
                    ExternalLinkUrl = "http://mock.local/chunk/0",
                    RowOffset = 0,
                    RowCount = 100,
                    ByteCount = 64,
                    Expiration = expiration,
                    NextChunkIndex = chunkCount > 1 ? 1L : null
                }
            };

            var mockClient = new Mock<IStatementExecutionClient>();
            for (int i = 1; i < chunkCount; i++)
            {
                int idx = i;
                mockClient.Setup(c => c.GetResultChunkAsync(statementId, idx, It.IsAny<CancellationToken>()))
                    .Returns<string, long, CancellationToken>(async (_, _, token) =>
                    {
                        await Task.Delay(2, token);
                        return new ResultData
                        {
                            ChunkIndex = idx,
                            RowOffset = idx * 100L,
                            RowCount = 100,
                            ByteCount = 64,
                            ExternalLinks = new List<ExternalLink>
                            {
                                new ExternalLink
                                {
                                    ChunkIndex = idx,
                                    ExternalLinkUrl = $"http://mock.local/chunk/{idx}",
                                    RowOffset = idx * 100L,
                                    RowCount = 100,
                                    ByteCount = 64,
                                    Expiration = expiration,
                                    NextChunkIndex = idx + 1 < chunkCount ? idx + 1L : null
                                }
                            }
                        };
                    });
            }

            return (manifest, initialLinks, mockClient);
        }

        private static Task WithTimeout(Task task) => WithTimeout(task, TestTimeout);

        private static async Task WithTimeout(Task task, TimeSpan timeout)
        {
            if (await Task.WhenAny(task, Task.Delay(timeout)) != task)
            {
                throw new TimeoutException($"Operation timed out after {timeout.TotalSeconds}s.");
            }
            await task;
        }

        private static async Task<T> WithTimeout<T>(Task<T> task)
        {
            if (await Task.WhenAny(task, Task.Delay(TestTimeout)) != task)
            {
                throw new TimeoutException($"Operation timed out after {TestTimeout.TotalSeconds}s.");
            }
            return await task;
        }
        private static async Task WaitUntilAsync(Func<bool> condition, TimeSpan timeout)
        {
            var sw = Stopwatch.StartNew();
            while (!condition() && sw.Elapsed < timeout)
            {
                await Task.Delay(10);
            }
        }

        private sealed class TokenIgnoringStalledStream : Stream
        {
            private readonly byte[] _data;
            private readonly TaskCompletionSource<bool> _readEntered;
            private readonly Task _releaseGate;
            private int _position;

            public TokenIgnoringStalledStream(byte[] data, TaskCompletionSource<bool> readEntered, Task releaseGate)
            {
                _data = data;
                _readEntered = readEntered;
                _releaseGate = releaseGate;
            }

            public override bool CanRead => true;
            public override bool CanSeek => false;
            public override bool CanWrite => false;
            public override long Length => _data.Length;
            public override long Position
            {
                get => _position;
                set => throw new NotSupportedException();
            }

            public override async Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
            {
                // Intentionally ignore cancellationToken to model net472 ConnectStream.
                _readEntered.TrySetResult(true);
                await _releaseGate.ConfigureAwait(false);
                int toCopy = Math.Min(count, _data.Length - _position);
                if (toCopy <= 0)
                {
                    return 0;
                }

                Buffer.BlockCopy(_data, _position, buffer, offset, toCopy);
                _position += toCopy;
                return toCopy;
            }

            public override void Flush() { }
            public override int Read(byte[] buffer, int offset, int count) => ReadAsync(buffer, offset, count, CancellationToken.None).GetAwaiter().GetResult();
            public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
            public override void SetLength(long value) => throw new NotSupportedException();
            public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        }
    }
}
