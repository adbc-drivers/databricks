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
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;
using AdbcDrivers.HiveServer2.Spark;
using AdbcDrivers.Databricks.StatementExecution;
using K4os.Compression.LZ4.Streams;
using System.Threading;
using System.Threading.Tasks;
using AdbcDrivers.Databricks.Reader.CloudFetch;
using Microsoft.IO;
using Xunit;

namespace AdbcDrivers.Databricks.Tests.Unit.Reader.CloudFetch
{
    public class CloudFetchStagingTests
    {
        [Theory]
        [InlineData(0)]
        [InlineData(128 * 1024 - 1)]
        [InlineData(128 * 1024)]
        [InlineData(128 * 1024 + 1)]
        [InlineData(8 * 1024 * 1024)]
        [InlineData(8 * 1024 * 1024 + 1)]
        [InlineData(16 * 1024 * 1024)]
        public async Task Staging_PreservesBytesWithBoundedHeadroomAndNoEofBlock(int length)
        {
            byte[] expected = new byte[length];
            new Random(27).NextBytes(expected);
            var manager = DatabricksDatabase.CreateStagingMemoryStreamManager();
            using (var staging = manager.GetStream())
            {
                using var source = new MemoryStream(expected);
                await CloudFetchDownloader.ReadCompressedResponseBodyAsync(source, staging, length, CancellationToken.None);

                Assert.Equal(length, staging.Length);
                Assert.True(staging.Capacity64 - length <= Math.Max(manager.Settings.BlockSize,
                    CloudFetchDownloader.MaximumStagingGrowthBytes));
                if (length > 0 && (length & (length - 1)) == 0)
                {
                    Assert.Equal(length, staging.Capacity64);
                    Assert.Equal(length, manager.SmallPoolInUseSize);
                }
                staging.Position = 0;
                Assert.Equal(expected, staging.ToArray());
            }
            Assert.Equal(0, manager.SmallPoolInUseSize);
        }

        [Theory]
        [InlineData(null)]
        [InlineData(0L)]
        [InlineData(-1L)]
        [InlineData(1L)]
        [InlineData(long.MaxValue)]
        public async Task Staging_UntrustedLengthHintsDoNotTruncateOrCauseLargeRentals(long? contentLength)
        {
            byte[] expected = new byte[300_000];
            new Random(7).NextBytes(expected);
            var manager = DatabricksDatabase.CreateStagingMemoryStreamManager();
            using (var staging = manager.GetStream())
            {
                using var source = new MemoryStream(expected);
                await CloudFetchDownloader.ReadCompressedResponseBodyAsync(source, staging, contentLength, CancellationToken.None);

                Assert.Equal(expected, staging.ToArray());
                Assert.True(staging.Capacity64 - expected.Length <= CloudFetchDownloader.MaximumStagingGrowthBytes);
            }
            Assert.Equal(0, manager.SmallPoolInUseSize);
        }

        [Fact]
        public void DatabasePool_ConcurrentBurstHasFiniteRetentionThresholdAndSeparateDatabases()
        {
            using var database = new DatabricksDatabase(new Dictionary<string, string>());
            using var other = new DatabricksDatabase(new Dictionary<string, string>());
            RecyclableMemoryStreamManager manager = database.CloudFetchStagingStreamManager;
            Assert.NotSame(manager, other.CloudFetchStagingStreamManager);
            Assert.Equal(DatabricksDatabase.MaximumStagingPoolFreeBytes, manager.Settings.MaximumSmallPoolFreeBytes);
            Assert.Equal(DatabricksDatabase.MaximumStagingPoolFreeBytes, manager.Settings.MaximumLargePoolFreeBytes);
            RecyclableMemoryStream[] burst = Enumerable.Range(0, 10)
                .Select(_ => manager.GetStream("burst", 8 * 1024 * 1024)).ToArray();
            Assert.True(manager.SmallPoolInUseSize > DatabricksDatabase.MaximumStagingPoolFreeBytes);

            Parallel.ForEach(burst, stream => stream.Dispose());

            Assert.Equal(0, manager.SmallPoolInUseSize);
            Assert.InRange(manager.SmallPoolFreeSize, 1,
                DatabricksDatabase.MaximumStagingPoolFreeBytes + (burst.Length - 1L) * manager.Settings.BlockSize);
            Assert.Equal(0, other.CloudFetchStagingStreamManager.SmallPoolFreeSize);
        }

        [Fact]
        public void DatabasePool_SequentialDrainDoesNotExceedIdleBudget()
        {
            var manager = DatabricksDatabase.CreateStagingMemoryStreamManager();
            RecyclableMemoryStream[] burst = Enumerable.Range(0, 10)
                .Select(_ => manager.GetStream("burst", 8 * 1024 * 1024)).ToArray();

            foreach (RecyclableMemoryStream stream in burst) stream.Dispose();

            Assert.Equal(0, manager.SmallPoolInUseSize);
            Assert.InRange(manager.SmallPoolFreeSize, 1, DatabricksDatabase.MaximumStagingPoolFreeBytes);
        }
        [Fact]
        public void SeparateStagingPoolPreservesWarmLargeInlineOutputAcrossConnections()
        {
            using var database = new DatabricksDatabase(new Dictionary<string, string>());
            var properties = new Dictionary<string, string>
            {
                [SparkParameters.HostName] = "test.databricks.com",
                [SparkParameters.Token] = "test-token",
                [SparkParameters.AccessToken] = "test-access-token",
                [DatabricksParameters.WarehouseId] = "test-warehouse"
            };
            var output = database.RecyclableMemoryStreamManager;
            var staging = database.CloudFetchStagingStreamManager;
            Assert.NotSame(output, staging);
            Assert.Equal(0, output.Settings.MaximumSmallPoolFreeBytes);
            Assert.Equal(0, output.Settings.MaximumLargePoolFreeBytes);
            using var thrift = new DatabricksConnection(properties, output, database.Lz4BufferPool, staging);
            using var otherThrift = new DatabricksConnection(properties, output, database.Lz4BufferPool, staging);
            using var sea = new StatementExecutionConnection(properties, output, database.Lz4BufferPool, staging);
            using var otherSea = new StatementExecutionConnection(properties, output, database.Lz4BufferPool, staging);
            Assert.Same(staging, thrift.CloudFetchStagingStreamManager);
            Assert.Same(staging, otherThrift.CloudFetchStagingStreamManager);
            Assert.Same(staging, sea.CloudFetchStagingStreamManager);
            Assert.Same(staging, otherSea.CloudFetchStagingStreamManager);
            var seaOutput = (RecyclableMemoryStreamManager)typeof(StatementExecutionConnection)
                .GetField("_recyclableMemoryStreamManager", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(sea)!;
            var otherSeaOutput = (RecyclableMemoryStreamManager)typeof(StatementExecutionConnection)
                .GetField("_recyclableMemoryStreamManager", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(otherSea)!;
            byte[] expected = Enumerable.Repeat((byte)0x5a, 80 * 1024 * 1024).ToArray();
            byte[] compressed;
            using (var encoded = new MemoryStream())
            {
                using (Stream encoder = LZ4Stream.Encode(encoded, leaveOpen: true)) encoder.Write(expected, 0, expected.Length);
                compressed = encoded.ToArray();
            }
            Assert.True(Lz4Utilities.DecompressLz4(compressed, output, database.Lz4BufferPool).Span.SequenceEqual(expected));
            Assert.True(output.SmallPoolFreeSize > DatabricksDatabase.MaximumStagingPoolFreeBytes);
            long retainedOutput = output.SmallPoolFreeSize;
            using (staging.GetStream("burst", 80 * 1024 * 1024)) { }
            Assert.InRange(staging.SmallPoolFreeSize, 1, DatabricksDatabase.MaximumStagingPoolFreeBytes);
            Assert.Equal(retainedOutput, output.SmallPoolFreeSize);
            int createdOutputBlocks = 0;
            output.BlockCreated += (_, _) => createdOutputBlocks++;

            foreach (var connectionOutput in new[] { thrift.RecyclableMemoryStreamManager, otherThrift.RecyclableMemoryStreamManager, seaOutput, otherSeaOutput })
            {
                Assert.Same(output, connectionOutput);
                Assert.True(Lz4Utilities.DecompressLz4(compressed, connectionOutput, database.Lz4BufferPool).Span.SequenceEqual(expected));
            }

            Assert.Equal(0, createdOutputBlocks);
            Assert.Equal(retainedOutput, output.SmallPoolFreeSize);
            Assert.Equal(0, output.SmallPoolInUseSize);
            Assert.Equal(0, staging.SmallPoolInUseSize);
        }
    }
}
