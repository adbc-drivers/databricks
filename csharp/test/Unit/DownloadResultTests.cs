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
using AdbcDrivers.Databricks.Reader.CloudFetch;
using Moq;
using Xunit;

namespace AdbcDrivers.Databricks.Tests.Unit
{
    public class DownloadResultTests
    {
        private static DownloadResult NewDisposedResult()
        {
            var result = new DownloadResult(
                chunkIndex: 0,
                fileUrl: "https://example.com/chunk0.arrow",
                startRowOffset: 0,
                rowCount: 100,
                byteCount: 1024,
                expirationTime: DateTime.UtcNow.AddHours(1),
                memoryManager: new Mock<ICloudFetchMemoryBufferManager>().Object,
                httpHeaders: null);
            result.Dispose();
            return result;
        }

        [Fact]
        public void SetFailed_AfterDispose_DoesNotThrow()
        {
            var result = NewDisposedResult();

            result.SetFailed(new InvalidOperationException());
        }

        [Fact]
        public void SetCompleted_AfterDispose_DisposesTheStream()
        {
            var result = NewDisposedResult();
            var stream = new MemoryStream(new byte[] { 1, 2, 3 });

            result.SetCompleted(stream, stream.Length);

            Assert.False(stream.CanRead);
        }
    }
}
