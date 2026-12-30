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
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using AdbcDrivers.Databricks.Reader.CloudFetch;
using AdbcDrivers.HiveServer2.Hive2;
using Apache.Arrow;
using Apache.Arrow.Adbc;
using Apache.Arrow.Adbc.Tracing;
using Apache.Arrow.Types;
using Moq;
using Xunit;

namespace AdbcDrivers.Databricks.Tests.Unit.Reader.CloudFetch
{
    public class CloudFetchReaderConnectionCloseTests
    {
        private static readonly Schema TestSchema = new Schema.Builder().Field(f => f.Name("id").DataType(Int64Type.Default)).Build();

        [Fact]
        public async Task ReadNextRecordBatchAsync_ConnectionClosesWhileDownloadIsInProgress_Throws()
        {
            using var closingCts = new CancellationTokenSource();
            var downloadCompleted = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var nextFileRequested = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var result = new Mock<IDownloadResult>();
            result.Setup(r => r.DownloadCompletedTask).Returns(downloadCompleted.Task);
            result.Setup(r => r.DataStream).Returns(new MemoryStream());
            var manager = new Mock<ICloudFetchDownloadManager>();
            manager.Setup(m => m.GetNextDownloadedFileAsync(It.IsAny<CancellationToken>()))
                .Callback<CancellationToken>(_ => nextFileRequested.TrySetResult(true))
                .ReturnsAsync(result.Object);
            var statement = new Mock<IHiveServer2Statement>();
            statement.Setup(s => s.Trace).Returns(new ActivityTrace("TestActivitySource"));
            using var reader = new CloudFetchReader(statement.Object, TestSchema, null, manager.Object, connectionClosingToken: closingCts.Token);

            var readTask = reader.ReadNextRecordBatchAsync().AsTask();
            await AssertCompletesWithin(nextFileRequested.Task);
            closingCts.Cancel();

            var exceptionTask = Assert.ThrowsAsync<AdbcException>(() => readTask);
            try
            {
                await AssertCompletesWithin(exceptionTask);
                Assert.Equal(AdbcStatusCode.InvalidState, (await exceptionTask).Status);
            }
            finally
            {
                // Release the pre-fix reader after asserting that it did not observe connection close.
                downloadCompleted.TrySetResult(true);
            }
        }

        [Fact]
        public async Task ReadNextRecordBatchAsync_ConnectionClosesWhileWaitingForNextFile_ThrowsInsteadOfReturningEndOfData()
        {
            using var closingCts = new CancellationTokenSource();
            var nextFileRequested = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var manager = new Mock<ICloudFetchDownloadManager>();
            manager.Setup(m => m.GetNextDownloadedFileAsync(It.IsAny<CancellationToken>()))
                .Returns((CancellationToken token) => WaitForCancellationAndReturnNull(token, nextFileRequested));
            var statement = new Mock<IHiveServer2Statement>();
            statement.Setup(s => s.Trace).Returns(new ActivityTrace("TestActivitySource"));
            using var reader = new CloudFetchReader(statement.Object, TestSchema, null, manager.Object, connectionClosingToken: closingCts.Token);

            var readTask = reader.ReadNextRecordBatchAsync().AsTask();
            await AssertCompletesWithin(nextFileRequested.Task);
            closingCts.Cancel();

            var exceptionTask = Assert.ThrowsAsync<AdbcException>(() => readTask);
            await AssertCompletesWithin(exceptionTask);
            Assert.Equal(AdbcStatusCode.InvalidState, (await exceptionTask).Status);
        }

        private static async Task<IDownloadResult?> WaitForCancellationAndReturnNull(
            CancellationToken cancellationToken,
            TaskCompletionSource<bool> nextFileRequested)
        {
            nextFileRequested.TrySetResult(true);
            try
            {
                await Task.Delay(Timeout.Infinite, cancellationToken);
            }
            catch (OperationCanceledException)
            {
                // The real downloader returns null when its wait is cancelled.
            }
            return null;
        }

        private static async Task AssertCompletesWithin(Task task)
        {
            var completed = await Task.WhenAny(task, Task.Delay(TimeSpan.FromSeconds(5)));
            Assert.Same(task, completed);
        }
    }
}
