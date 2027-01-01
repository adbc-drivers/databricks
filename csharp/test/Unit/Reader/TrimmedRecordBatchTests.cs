/*
* Copyright (c) 2025 ADBC Drivers Contributors
*
* Licensed under the Apache License, Version 2.0 (the "License");
* you may not use this file except in compliance with the License.
* You may obtain a copy of the License at
*
*    http://www.apache.org/licenses/LICENSE-2.0
*
* Unless required by applicable law or agreed to in writing, software
* distributed under the License is distributed on an "AS IS" BASIS,
* WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
* See the License for the specific language governing permissions and
* limitations under the License.
*/

using System;
using System.Buffers;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdbcDrivers.Databricks.Reader;
using AdbcDrivers.Databricks.Reader.CloudFetch;
using AdbcDrivers.Databricks.StatementExecution;
using AdbcDrivers.HiveServer2.Hive2;
using Apache.Arrow;
using Apache.Arrow.Adbc.Tracing;
using Apache.Arrow.Ipc;
using Apache.Arrow.Memory;
using Apache.Arrow.Types;
using Apache.Hive.Service.Rpc.Thrift;
using Moq;
using Xunit;

namespace AdbcDrivers.Databricks.Tests.Unit.Reader
{
    // Issue #860: a batch trimmed to the server's row count must stay readable. Checking Length is not enough,
    // because it stays correct after the memory has been freed, so these tests read every value.
    public class TrimmedRecordBatchTests
    {
        private static readonly StructType PointType = new StructType(new[] { new Field("x", Int32Type.Default, true) });

        private static readonly Schema TestSchema = new Schema.Builder()
            .Field(f => f.Name("id").DataType(Int32Type.Default))
            .Field(f => f.Name("name").DataType(StringType.Default))
            .Field(f => f.Name("point").DataType(PointType))
            .Field(f => f.Name("span").DataType(StringType.Default).Metadata(ColumnMetadataHelper.ArrowMetadataKey, "INTERVAL DAY TO SECOND"))
            .Build();

        // The IPC payload carries a native duration where the declared schema says string, as the server does.
        private static readonly Schema IpcSchema = new Schema(
            TestSchema.FieldsList.Take(3).Append(new Field("span", DurationType.Microsecond, true)), null);

        private static string? Name(int id) => id % 3 == 0 ? null : "name" + id;

        private static RecordBatch CreateBatch(int start, int count)
        {
            var ids = new Int32Array.Builder();
            var names = new StringArray.Builder();
            var xs = new Int32Array.Builder();
            var spans = new DurationArray.Builder(DurationType.Microsecond);
            for (int id = start; id < start + count; id++)
            {
                ids.Append(id);
                names.Append(Name(id));
                xs.Append(id * 2);
                spans.Append(id * 1_000_000L);
            }
            var points = new StructArray(PointType, count, new IArrowArray[] { xs.Build() }, ArrowBuffer.Empty, 0);
            return new RecordBatch(IpcSchema, new IArrowArray[] { ids.Build(), names.Build(), points, spans.Build() }, count);
        }

        private static byte[] ToIpc(params int[] batchSizes)
        {
            using var stream = new MemoryStream();
            using (var writer = new ArrowStreamWriter(stream, IpcSchema, leaveOpen: true))
            {
                int start = 0;
                foreach (int size in batchSizes)
                {
                    using RecordBatch batch = CreateBatch(start, size);
                    writer.WriteRecordBatch(batch);
                    start += size;
                }
                writer.WriteEnd();
            }
            return stream.ToArray();
        }

        private static IHiveServer2Statement CreateStatement()
        {
            var statement = new Mock<IHiveServer2Statement>();
            statement.Setup(s => s.Trace).Returns(new ActivityTrace("TestActivitySource"));
            return statement.Object;
        }

        private static CloudFetchReader CreateCloudFetchReader(long totalExpectedRows, long declaredRows, params int[] batchSizes)
        {
            var file = new Mock<IDownloadResult>();
            file.Setup(r => r.RowCount).Returns(declaredRows);
            file.Setup(r => r.DownloadCompletedTask).Returns(Task.CompletedTask);
            file.Setup(r => r.DataStream).Returns(new MemoryStream(ToIpc(batchSizes)));
            var files = new Queue<IDownloadResult>(new[] { file.Object });
            var manager = new Mock<ICloudFetchDownloadManager>();
            manager.Setup(m => m.GetNextDownloadedFileAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(() => files.Count == 0 ? null : files.Dequeue());
            manager.Setup(m => m.GetChunkMetrics()).Returns(() => new ChunkMetrics());
            return new CloudFetchReader(CreateStatement(), TestSchema, null, manager.Object, totalExpectedRows);
        }

        private static void AssertValues(RecordBatch batch, int firstId)
        {
            var ids = (Int32Array)batch.Column(0);
            var names = (StringArray)batch.Column(1);
            var xs = (Int32Array)((StructArray)batch.Column(2)).Fields[0];
            Assert.Equal(batch.Length, ids.Length);
            for (int i = 0; i < batch.Length; i++)
            {
                int id = firstId + i;
                Assert.Equal(id, ids.GetValue(i));
                Assert.Equal(Name(id), names.GetString(i));
                Assert.Equal(id * 2, xs.GetValue(i));
                if (batch.Column(3) is DurationArray spans)
                    Assert.Equal(id * 1_000_000L, spans.GetValue(i));
                else
                    Assert.Equal(IntervalSerializingStream.FormatDuration(id * 1_000_000L, TimeUnit.Microsecond),
                        ((StringArray)batch.Column(3)).GetString(i));
            }
        }

        private static async Task<int> DrainAndAssertValuesAsync(IArrowArrayStream stream)
        {
            int rows = 0;
            while (await stream.ReadNextRecordBatchAsync() is RecordBatch batch)
            {
                using (batch)
                {
                    AssertValues(batch, rows);
                    rows += batch.Length;
                }
            }
            return rows;
        }

        [Theory]
        [InlineData(0, 150)]   // Thrift: trimmed to the file's RowCount
        [InlineData(150, 200)] // SEA: trimmed to the manifest total
        public async Task CloudFetchReader_TrimmedBatch_IsReadable(long totalExpectedRows, long declaredRows)
        {
            using var reader = CreateCloudFetchReader(totalExpectedRows, declaredRows, 100, 100);

            Assert.Equal(150, await DrainAndAssertValuesAsync(reader));
        }

        [Theory]
        [InlineData(0, 150)]
        [InlineData(150, 200)]
        public async Task CloudFetchReader_TrimmedBatch_OutlivesReader(long totalExpectedRows, long declaredRows)
        {
            var batches = new List<RecordBatch>();
            using (var reader = CreateCloudFetchReader(totalExpectedRows, declaredRows, 100, 100))
            {
                while (await reader.ReadNextRecordBatchAsync() is RecordBatch batch) batches.Add(batch);
            }

            Assert.Equal(new[] { 100, 50 }, batches.Select(b => b.Length));
            AssertValues(batches[0], 0);
            batches[0].Dispose();
            AssertValues(batches[1], 100);
            batches[1].Dispose();
        }

        // Converting streams move columns into a new RecordBatch and drop the trimmed one without disposing it.
        [Fact]
        public async Task CloudFetchReader_TrimmedBatch_IsReadableThroughConvertingStream()
        {
            using var stream = new IntervalSerializingStream(CreateCloudFetchReader(0, 150, 100, 100));

            Assert.Equal(150, await DrainAndAssertValuesAsync(stream));
        }

        [Fact]
        public async Task DatabricksReader_TrimmedBatch_IsReadable()
        {
            // The server sends the batch without its schema, so strip the schema message from the stream.
            byte[] schemaOnly = ToIpc();
            const int EndOfStreamLength = 8;
            var results = new TFetchResultsResp
            {
                HasMoreRows = false,
                Results = new TRowSet
                {
                    ArrowBatches = new List<TSparkArrowBatch>
                    {
                        new TSparkArrowBatch(ToIpc(100).Skip(schemaOnly.Length - EndOfStreamLength).ToArray(), 60),
                    },
                },
            };
            using var reader = new DatabricksReader(
                CreateStatement(), IpcSchema, new Mock<IResponse>().Object, results, isLz4Compressed: false);

            Assert.Equal(60, await DrainAndAssertValuesAsync(reader));
        }

        [Fact]
        public void Dispose_ReleasesSourceMemory()
        {
            var allocator = new TrackingAllocator();
            using var reader = new ArrowStreamReader(new MemoryStream(ToIpc(100)), allocator);
            RecordBatch source = reader.ReadNextRecordBatch();
            Assert.Equal(1, allocator.Live);

            var trimmed = new TrimmedRecordBatch(source, 60);
            Assert.Equal(60, trimmed.Length);
            AssertValues(trimmed, 0);
            Assert.Equal(1, allocator.Live);

            trimmed.Dispose();
            trimmed.Dispose();
            Assert.Equal(0, allocator.Live);
        }

        private sealed class TrackingAllocator : MemoryAllocator
        {
            public int Live { get; private set; }

            protected override IMemoryOwner<byte> AllocateInternal(int length, out int bytesAllocated)
            {
                bytesAllocated = length;
                Live++;
                return new Owner(this, length);
            }

            private sealed class Owner : IMemoryOwner<byte>
            {
                private readonly TrackingAllocator _allocator;
                private byte[]? _bytes;

                public Owner(TrackingAllocator allocator, int length)
                {
                    _allocator = allocator;
                    _bytes = new byte[length];
                }

                public Memory<byte> Memory => _bytes ?? throw new ObjectDisposedException(nameof(Owner));

                public void Dispose()
                {
                    if (_bytes == null) return;
                    _bytes = null;
                    _allocator.Live--;
                }
            }
        }
    }
}
