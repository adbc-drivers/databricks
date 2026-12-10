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
using System.IO;
using System.Runtime.CompilerServices;
using System.Threading.Tasks;
using AdbcDrivers.Databricks.Reader.CloudFetch;
using Moq;
using Xunit;

namespace AdbcDrivers.Databricks.Tests.Unit
{
    public class DownloadResultTests
    {
        private static DownloadResult NewDisposedResult()
        {
            var result = NewResult();
            result.Dispose();
            return result;
        }

        private static DownloadResult NewResult() =>
            new DownloadResult(
                chunkIndex: 0,
                fileUrl: "https://example.com/chunk0.arrow",
                startRowOffset: 0,
                rowCount: 100,
                byteCount: 1024,
                expirationTime: DateTime.UtcNow.AddHours(1),
                memoryManager: new Mock<ICloudFetchMemoryBufferManager>().Object,
                httpHeaders: null);

        [Fact]
        public void SetFailed_AfterDispose_DoesNotThrow()
        {
            var result = NewDisposedResult();

            result.SetFailed(new InvalidOperationException());
        }

        [Fact]
        public void SetCompleted_AfterDispose_DisposesTheStreamAndReleasesMemoryOnce()
        {
            var memoryManager = new Mock<ICloudFetchMemoryBufferManager>();
            var result = new DownloadResult(
                chunkIndex: 0,
                fileUrl: "https://example.com/chunk0.arrow",
                startRowOffset: 0,
                rowCount: 100,
                byteCount: 1024,
                expirationTime: DateTime.UtcNow.AddHours(1),
                memoryManager: memoryManager.Object,
                httpHeaders: null);
            result.Dispose();

            var stream = new MemoryStream(new byte[] { 1, 2, 3 });
            long length = stream.Length;
            result.SetCompleted(stream, length);
            result.SetCompleted(new MemoryStream(new byte[] { 4 }), 1);

            Assert.False(stream.CanRead);
            memoryManager.Verify(m => m.ReleaseMemory(length), Times.Once);
        }

        [Fact]
        public void SetFailed_WithoutAwaiter_DoesNotRaiseUnobservedTaskException()
        {
            var message = Guid.NewGuid().ToString();
            bool unobserved = false;
            EventHandler<UnobservedTaskExceptionEventArgs> handler = (_, e) =>
                unobserved |= e.Exception.InnerException?.Message == message;
            TaskScheduler.UnobservedTaskException += handler;
            try
            {
                Fail(message);
                GC.Collect();
                GC.WaitForPendingFinalizers();
                GC.Collect();
            }
            finally
            {
                TaskScheduler.UnobservedTaskException -= handler;
            }

            Assert.False(unobserved);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static void Fail(string message) => NewResult().SetFailed(new InvalidOperationException(message));

        [Fact]
        public async Task SetFailed_AwaiterStillGetsTheException()
        {
            var result = NewResult();
            result.SetFailed(new InvalidOperationException("boom"));

            await Assert.ThrowsAsync<InvalidOperationException>(() => result.DownloadCompletedTask);
        }
    }
}
