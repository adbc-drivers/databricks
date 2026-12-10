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
        public async Task Pipeline_EarlyCloseWithFullBoundedQueues_StopsPromptlyWithoutErrorsOrLeaks()
        {
            const int chunkCount = 20;
            const int queueCapacity = 2;

            var downloadQueue = CreateBoundedChannel(queueCapacity);
            var resultQueue = CreateBoundedChannel(queueCapacity);
            var memoryManager = new CloudFetchMemoryBufferManager(16);

            var (manifest, initialLinks, mockClient) = CreateMockSeaChunks("stmt-early-close", chunkCount);
            using var httpClient = new HttpClient(CreateMockHttpHandler(delayMs: 10).Object);
            using var activityTrace = new ActivityTrace("TestActivitySource");
            var statement = CreateMockStatement(activityTrace);

            var errorEvents = new ConcurrentBag<string>();
            using var listener = new ActivityListener
            {
                ShouldListenTo = s => s.Name == "TestActivitySource",
                Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
                ActivityStopped = activity =>
                {
                    foreach (ActivityEvent evt in activity.Events)
                    {
                        if (evt.Name.Contains("error") || evt.Name == "exception")
                        {
                            errorEvents.Add(evt.Name);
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

            // Read only 1 chunk while producer/downloader fill the capacity-2 channels
            IDownloadResult? first = await WithTimeout(manager.GetNextDownloadedFileAsync(CancellationToken.None));
            Assert.NotNull(first);
            await WithTimeout(first!.DownloadCompletedTask);
            first.Dispose();

            // Give producer time to saturate bounded queues before disposing
            await Task.Delay(50);

            var sw = Stopwatch.StartNew();
            await WithTimeout(Task.Run(() => manager.Dispose()));
            sw.Stop();

            Assert.True(sw.Elapsed < TimeSpan.FromSeconds(5), $"Dispose took too long: {sw.Elapsed}");
            Assert.False(fetcher.HasError, $"Fetcher should treat early close as cancellation, not error: {fetcher.Error}");
            Assert.False(downloader.HasError, $"Downloader should treat early close as cancellation, not error: {downloader.Error}");
            Assert.Empty(errorEvents);
            Assert.Equal(0, memoryManager.UsedMemory);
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

        private static async Task WithTimeout(Task task)
        {
            if (await Task.WhenAny(task, Task.Delay(TestTimeout)) != task)
            {
                throw new TimeoutException($"Operation timed out after {TestTimeout.TotalSeconds}s.");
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
    }
}
