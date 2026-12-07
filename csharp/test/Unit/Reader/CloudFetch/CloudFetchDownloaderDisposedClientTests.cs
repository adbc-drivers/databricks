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
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using AdbcDrivers.Databricks.Reader.CloudFetch;
using AdbcDrivers.HiveServer2.Hive2;
using Apache.Arrow.Adbc.Tracing;
using Moq;
using Moq.Protected;
using Xunit;

namespace AdbcDrivers.Databricks.Tests.Unit.Reader.CloudFetch
{
    public class CloudFetchDownloaderDisposedClientTests
    {
        [Fact]
        public async Task HttpClientDisposedDuringDownload_FailsChunkWithoutWaitingForRetryBudget()
        {
            var requestStarted = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var handler = new Mock<HttpMessageHandler>();
            handler.Protected()
                .Setup<Task<HttpResponseMessage>>("SendAsync", ItExpr.IsAny<HttpRequestMessage>(), ItExpr.IsAny<CancellationToken>())
                .Returns<HttpRequestMessage, CancellationToken>(async (_, token) =>
                {
                    requestStarted.TrySetResult(true);
                    await Task.Delay(Timeout.Infinite, token);
                    return null!;
                });
            var httpClient = new HttpClient(handler.Object);

            var failed = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);
            var downloadResult = new Mock<IDownloadResult>();
            downloadResult.Setup(r => r.FileUrl).Returns("http://test.com/file0");
            downloadResult.Setup(r => r.ExpirationTime).Returns(DateTime.UtcNow.AddMinutes(30));
            downloadResult.Setup(r => r.HttpHeaders).Returns((IReadOnlyDictionary<string, string>?)null);
            downloadResult.Setup(r => r.Size).Returns(1000);
            downloadResult.Setup(r => r.IsExpiredOrExpiringSoon(It.IsAny<int>())).Returns(false);
            downloadResult.Setup(r => r.SetFailed(It.IsAny<Exception>())).Callback<Exception>(ex => failed.TrySetResult(ex));

            var statement = new Mock<IHiveServer2Statement>();
            statement.Setup(s => s.Trace).Returns(new ActivityTrace("TestActivitySource"));
            var memoryManager = new Mock<ICloudFetchMemoryBufferManager>();
            memoryManager.Setup(m => m.AcquireMemoryAsync(It.IsAny<long>(), It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);

            using var downloadQueue = new BlockingCollection<IDownloadResult>(new ConcurrentQueue<IDownloadResult>(), 10);
            using var resultQueue = new BlockingCollection<IDownloadResult>(new ConcurrentQueue<IDownloadResult>(), 10);
            var downloader = new CloudFetchDownloader(
                statement.Object,
                downloadQueue,
                resultQueue,
                memoryManager.Object,
                httpClient,
                new Mock<ICloudFetchResultFetcher>().Object,
                maxParallelDownloads: 1,
                isLz4Compressed: false,
                maxRetries: 0, // 0 = no attempt limit, only the time budget
                retryTimeoutSeconds: 300,
                retryDelayMs: 10);

            await downloader.StartAsync(CancellationToken.None);
            downloadQueue.Add(downloadResult.Object);
            downloadQueue.Add(EndOfResultsGuard.Instance);
            await WithTimeout(requestStarted.Task);

            var stopwatch = Stopwatch.StartNew();
            httpClient.Dispose();

            Exception ex = await WithTimeout(failed.Task);
            Assert.True(stopwatch.Elapsed < TimeSpan.FromSeconds(10));
            Assert.Contains(nameof(ObjectDisposedException), ex.Message);
            memoryManager.Verify(m => m.ReleaseMemory(1000), Times.Once);

            await downloader.StopAsync();
        }

        private static async Task<T> WithTimeout<T>(Task<T> task)
        {
            if (await Task.WhenAny(task, Task.Delay(TimeSpan.FromSeconds(10))) != task)
                throw new TimeoutException("Timed out after 10s.");
            return await task;
        }
    }
}
