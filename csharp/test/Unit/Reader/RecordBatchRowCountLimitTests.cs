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
using System.Collections.Generic;
using System.IO;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using AdbcDrivers.Databricks.Reader;
using AdbcDrivers.Databricks.Reader.CloudFetch;
using AdbcDrivers.Databricks.StatementExecution;
using AdbcDrivers.Databricks.Telemetry;
using AdbcDrivers.HiveServer2.Hive2;
using Apache.Arrow;
using Apache.Arrow.Adbc;
using Apache.Arrow.Adbc.Tracing;
using Apache.Arrow.Ipc;
using Apache.Arrow.Memory;
using Apache.Arrow.Types;
using Apache.Hive.Service.Rpc.Thrift;
using Moq;
using Xunit;

namespace AdbcDrivers.Databricks.Tests.Unit.Reader
{
    public class RecordBatchRowCountLimitTests
    {
        private static readonly Decimal128Type s_decimalType = new Decimal128Type(10, 2);
        private static readonly TimestampType s_timestampType = new TimestampType(TimeUnit.Microsecond, TimeZoneInfo.Utc);
        private static readonly ListType s_listType = new ListType(Int32Type.Default);
        private static readonly StructType s_structType = new StructType(new[]
        {
            new Field("a", Int32Type.Default, nullable: true),
            new Field("b", StringType.Default, nullable: true),
        });

        private static readonly Schema s_richSchema = new Schema.Builder()
            .Field(f => f.Name("c_int32").DataType(Int32Type.Default).Nullable(true))
            .Field(f => f.Name("c_int64").DataType(Int64Type.Default).Nullable(true))
            .Field(f => f.Name("c_double").DataType(DoubleType.Default).Nullable(true))
            .Field(f => f.Name("c_bool").DataType(BooleanType.Default).Nullable(true))
            .Field(f => f.Name("c_string").DataType(StringType.Default).Nullable(true))
            .Field(f => f.Name("c_binary").DataType(BinaryType.Default).Nullable(true))
            .Field(f => f.Name("c_decimal").DataType(s_decimalType).Nullable(true))
            .Field(f => f.Name("c_date32").DataType(Date32Type.Default).Nullable(true))
            .Field(f => f.Name("c_timestamp").DataType(s_timestampType).Nullable(true))
            .Field(f => f.Name("c_list").DataType(s_listType).Nullable(true))
            .Field(f => f.Name("c_struct").DataType(s_structType).Nullable(true))
            .Build();

        /// <summary>
        /// Custom <see cref="MemoryAllocator"/> whose allocations poison their bytes with 0xDD and
        /// throw <see cref="ObjectDisposedException"/> on access after disposal, while tracking exact
        /// live allocation counts to verify deterministic cleanup without leaks.
        /// </summary>
        private sealed class PoisoningMemoryAllocator : MemoryAllocator
        {
            private int _activeAllocations;
            private int _totalAllocations;

            public int ActiveAllocations => Volatile.Read(ref _activeAllocations);

            public int TotalAllocations => Volatile.Read(ref _totalAllocations);

            protected override IMemoryOwner<byte> AllocateInternal(int length, out int bytesAllocated)
            {
                bytesAllocated = length;
                Interlocked.Increment(ref _activeAllocations);
                Interlocked.Increment(ref _totalAllocations);
                return new PoisoningMemoryManager(new byte[length], () => Interlocked.Decrement(ref _activeAllocations));
            }

            private sealed class PoisoningMemoryManager : MemoryManager<byte>
            {
                private byte[]? _buffer;
                private readonly Action _onDispose;
                private int _disposed;

                public PoisoningMemoryManager(byte[] buffer, Action onDispose)
                {
                    _buffer = buffer;
                    _onDispose = onDispose;
                }

                public override Span<byte> GetSpan()
                {
                    byte[]? buf = _buffer;
                    if (Volatile.Read(ref _disposed) != 0 || buf == null)
                    {
                        throw new ObjectDisposedException(nameof(PoisoningMemoryManager));
                    }

                    return buf.AsSpan();
                }

                public override MemoryHandle Pin(int elementIndex = 0)
                {
                    throw new NotSupportedException();
                }

                public override void Unpin()
                {
                }

                protected override void Dispose(bool disposing)
                {
                    if (Interlocked.Exchange(ref _disposed, 1) == 0)
                    {
                        byte[]? buf = Interlocked.Exchange(ref _buffer, null);
                        if (buf != null)
                        {
                            buf.AsSpan().Fill(0xDD);
                        }

                        _onDispose();
                    }
                }
            }
        }

        private static RecordBatch BuildRichBatch(int startRow, int rowCount, Schema? schema = null)
        {
            Int32Array.Builder int32Builder = new Int32Array.Builder();
            Int64Array.Builder int64Builder = new Int64Array.Builder();
            DoubleArray.Builder doubleBuilder = new DoubleArray.Builder();
            BooleanArray.Builder boolBuilder = new BooleanArray.Builder();
            StringArray.Builder stringBuilder = new StringArray.Builder();
            BinaryArray.Builder binaryBuilder = new BinaryArray.Builder();
            Decimal128Array.Builder decimalBuilder = new Decimal128Array.Builder(s_decimalType);
            Date32Array.Builder dateBuilder = new Date32Array.Builder();
            TimestampArray.Builder timestampBuilder = new TimestampArray.Builder(s_timestampType);

            ListArray.Builder listBuilder = new ListArray.Builder(Int32Type.Default);
            Int32Array.Builder listValuesBuilder = (Int32Array.Builder)listBuilder.ValueBuilder;

            Int32Array.Builder structABuilder = new Int32Array.Builder();
            StringArray.Builder structBBuilder = new StringArray.Builder();
            ArrowBuffer.BitmapBuilder structValidity = new ArrowBuffer.BitmapBuilder();
            int structNulls = 0;

            for (int i = 0; i < rowCount; i++)
            {
                int r = startRow + i;
                bool isNull = (r % 5 == 0);

                if (isNull)
                {
                    int32Builder.AppendNull();
                    int64Builder.AppendNull();
                    doubleBuilder.AppendNull();
                    boolBuilder.AppendNull();
                    stringBuilder.AppendNull();
                    binaryBuilder.AppendNull();
                    decimalBuilder.AppendNull();
                    dateBuilder.AppendNull();
                    timestampBuilder.AppendNull();
                    listBuilder.AppendNull();
                    structABuilder.AppendNull();
                    structBBuilder.AppendNull();
                    structValidity.Append(false);
                    structNulls++;
                }
                else
                {
                    int32Builder.Append(r * 10);
                    int64Builder.Append(r * 1000L);
                    doubleBuilder.Append(r * 1.5);
                    boolBuilder.Append((r % 2) == 1);
                    stringBuilder.Append($"row-{r}-payload");
                    binaryBuilder.Append(new byte[] { (byte)(r & 0xFF), (byte)((r + 1) & 0xFF), 0xAB });
                    decimalBuilder.Append((decimal)r + 0.25m * (r % 4));
                    dateBuilder.Append(DateTimeOffset.UnixEpoch.AddDays(19000 + r));
                    timestampBuilder.Append(DateTimeOffset.UnixEpoch.AddSeconds(1_700_000_000L + r));

                    listBuilder.Append();
                    listValuesBuilder.Append(r);
                    listValuesBuilder.Append(r + 1);

                    structABuilder.Append(r + 100);
                    structBBuilder.Append($"s-{r}");
                    structValidity.Append(true);
                }
            }

            StructArray structArray = new StructArray(
                s_structType,
                rowCount,
                new IArrowArray[] { structABuilder.Build(), structBBuilder.Build() },
                structValidity.Build(),
                structNulls);

            return new RecordBatch(
                schema ?? s_richSchema,
                new IArrowArray[]
                {
                    int32Builder.Build(),
                    int64Builder.Build(),
                    doubleBuilder.Build(),
                    boolBuilder.Build(),
                    stringBuilder.Build(),
                    binaryBuilder.Build(),
                    decimalBuilder.Build(),
                    dateBuilder.Build(),
                    timestampBuilder.Build(),
                    listBuilder.Build(),
                    structArray,
                },
                rowCount);
        }

        private static void AssertRichBatchValues(RecordBatch batch, int expectedStartRow, int expectedLength)
        {
            Assert.Equal(expectedLength, batch.Length);
            Assert.Equal(s_richSchema.FieldsList.Count, batch.ColumnCount);

            Int32Array int32Col = Assert.IsType<Int32Array>(batch.Column(0));
            Int64Array int64Col = Assert.IsType<Int64Array>(batch.Column(1));
            DoubleArray doubleCol = Assert.IsType<DoubleArray>(batch.Column(2));
            BooleanArray boolCol = Assert.IsType<BooleanArray>(batch.Column(3));
            StringArray stringCol = Assert.IsType<StringArray>(batch.Column(4));
            BinaryArray binaryCol = Assert.IsType<BinaryArray>(batch.Column(5));
            Decimal128Array decimalCol = Assert.IsType<Decimal128Array>(batch.Column(6));
            Date32Array dateCol = Assert.IsType<Date32Array>(batch.Column(7));
            TimestampArray timestampCol = Assert.IsType<TimestampArray>(batch.Column(8));
            ListArray listCol = Assert.IsType<ListArray>(batch.Column(9));
            StructArray structCol = Assert.IsType<StructArray>(batch.Column(10));
            Int32Array structACol = Assert.IsType<Int32Array>(structCol.Fields[0]);
            StringArray structBCol = Assert.IsType<StringArray>(structCol.Fields[1]);

            for (int i = 0; i < expectedLength; i++)
            {
                int r = expectedStartRow + i;
                bool expectNull = (r % 5 == 0);

                if (expectNull)
                {
                    Assert.True(int32Col.IsNull(i));
                    Assert.True(int64Col.IsNull(i));
                    Assert.True(doubleCol.IsNull(i));
                    Assert.True(boolCol.IsNull(i));
                    Assert.True(stringCol.IsNull(i));
                    Assert.True(binaryCol.IsNull(i));
                    Assert.True(decimalCol.IsNull(i));
                    Assert.True(dateCol.IsNull(i));
                    Assert.True(timestampCol.IsNull(i));
                    Assert.True(listCol.IsNull(i));
                    Assert.True(structCol.IsNull(i));
                }
                else
                {
                    Assert.Equal(r * 10, int32Col.GetValue(i));
                    Assert.Equal(r * 1000L, int64Col.GetValue(i));
                    Assert.Equal(r * 1.5, doubleCol.GetValue(i));
                    Assert.Equal((r % 2) == 1, boolCol.GetValue(i));
                    Assert.Equal($"row-{r}-payload", stringCol.GetString(i));
                    Assert.Equal(new byte[] { (byte)(r & 0xFF), (byte)((r + 1) & 0xFF), 0xAB }, binaryCol.GetBytes(i).ToArray());
                    Assert.Equal((decimal)r + 0.25m * (r % 4), decimalCol.GetValue(i));
                    Assert.Equal(19000 + r, dateCol.GetValue(i));
                    Assert.Equal(DateTimeOffset.UnixEpoch.AddSeconds(1_700_000_000L + r), timestampCol.GetTimestamp(i));

                    Int32Array? elem = listCol.GetSlicedValues(i) as Int32Array;
                    Assert.NotNull(elem);
                    Assert.Equal(2, elem!.Length);
                    Assert.Equal(r, elem.GetValue(0));
                    Assert.Equal(r + 1, elem.GetValue(1));

                    Assert.False(structCol.IsNull(i));
                    Assert.Equal(r + 100, structACol.GetValue(i));
                    Assert.Equal($"s-{r}", structBCol.GetString(i));
                }
            }
        }

        private static MemoryStream SerializeBatchesToIpcStream(Schema schema, params (int StartRow, int RowCount)[] specs)
        {
            MemoryStream ms = new MemoryStream();
            using (ArrowStreamWriter writer = new ArrowStreamWriter(ms, schema, leaveOpen: true))
            {
                foreach ((int startRow, int rowCount) in specs)
                {
                    using RecordBatch batch = BuildRichBatch(startRow, rowCount, schema);
                    writer.WriteRecordBatch(batch);
                }
                writer.WriteEnd();
            }
            ms.Position = 0;
            return ms;
        }

        private static CloudFetchReader CreateCloudFetchReader(
            long totalExpectedRows,
            Schema schema,
            params (long DeclaredRows, (int StartRow, int RowCount)[] Batches)[] files)
        {
            Queue<IDownloadResult> queue = new Queue<IDownloadResult>();
            for (int f = 0; f < files.Length; f++)
            {
                MemoryStream stream = SerializeBatchesToIpcStream(schema, files[f].Batches);
                Mock<IDownloadResult> result = new Mock<IDownloadResult>();
                result.Setup(r => r.ChunkIndex).Returns(f);
                result.Setup(r => r.RowCount).Returns(files[f].DeclaredRows);
                result.Setup(r => r.Size).Returns(stream.Length);
                result.Setup(r => r.DownloadCompletedTask).Returns(Task.CompletedTask);
                result.Setup(r => r.DataStream).Returns(stream);
                result.Setup(r => r.Dispose()).Callback(() => stream.Dispose());
                queue.Enqueue(result.Object);
            }

            Mock<ICloudFetchDownloadManager> manager = new Mock<ICloudFetchDownloadManager>();
            manager.Setup(m => m.GetNextDownloadedFileAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync((CancellationToken ct) => ct.IsCancellationRequested || queue.Count == 0 ? null : queue.Dequeue());
            manager.Setup(m => m.GetChunkMetrics()).Returns(() => new ChunkMetrics());

            Mock<IHiveServer2Statement> statement = new Mock<IHiveServer2Statement>();
            statement.Setup(s => s.Trace).Returns(new ActivityTrace("TestActivitySource"));

            return new CloudFetchReader(statement.Object, schema, null, manager.Object, totalExpectedRows);
        }

        [Theory]
        [InlineData(1)]
        [InlineData(7)]
        [InlineData(19)]
        [InlineData(25)]
        public async Task CloudFetchReader_GlobalLimit_TrimmedBatch_PreservesAllColumnValues(int limit)
        {
            using CloudFetchReader reader = CreateCloudFetchReader(
                totalExpectedRows: limit,
                s_richSchema,
                (DeclaredRows: limit, Batches: new[] { (0, 25) }));

            using RecordBatch? batch = await reader.ReadNextRecordBatchAsync();
            Assert.NotNull(batch);

            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();

            AssertRichBatchValues(batch!, expectedStartRow: 0, expectedLength: limit);
            Assert.Null(await reader.ReadNextRecordBatchAsync());
        }

        [Theory]
        [InlineData(1)]
        [InlineData(7)]
        [InlineData(19)]
        [InlineData(25)]
        public async Task CloudFetchReader_PerChunkLimit_TrimmedBatch_PreservesAllColumnValues(int chunkLimit)
        {
            using CloudFetchReader reader = CreateCloudFetchReader(
                totalExpectedRows: 0,
                s_richSchema,
                (DeclaredRows: chunkLimit, Batches: new[] { (0, 25) }));

            using RecordBatch? batch = await reader.ReadNextRecordBatchAsync();
            Assert.NotNull(batch);

            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();

            AssertRichBatchValues(batch!, expectedStartRow: 0, expectedLength: chunkLimit);
            Assert.Null(await reader.ReadNextRecordBatchAsync());
        }

        [Fact]
        public async Task CloudFetchReader_MultiChunkPerChunkLimit_TrimmedChunks_PreserveValuesAcrossChunks()
        {
            using CloudFetchReader reader = CreateCloudFetchReader(
                totalExpectedRows: 0,
                s_richSchema,
                (DeclaredRows: 17, Batches: new[] { (0, 10), (10, 15) }),
                (DeclaredRows: 12, Batches: new[] { (100, 20) }));

            using RecordBatch? b1 = await reader.ReadNextRecordBatchAsync();
            Assert.NotNull(b1);
            AssertRichBatchValues(b1!, expectedStartRow: 0, expectedLength: 10);

            using RecordBatch? b2 = await reader.ReadNextRecordBatchAsync();
            Assert.NotNull(b2);
            GC.Collect();
            GC.WaitForPendingFinalizers();
            AssertRichBatchValues(b2!, expectedStartRow: 10, expectedLength: 7);

            using RecordBatch? b3 = await reader.ReadNextRecordBatchAsync();
            Assert.NotNull(b3);
            GC.Collect();
            GC.WaitForPendingFinalizers();
            AssertRichBatchValues(b3!, expectedStartRow: 100, expectedLength: 12);

            Assert.Null(await reader.ReadNextRecordBatchAsync());
        }

        [Fact]
        public async Task CloudFetchReader_MultiFileGlobalLimit_TrimmedSecondFile_PreservesValues()
        {
            using CloudFetchReader reader = CreateCloudFetchReader(
                totalExpectedRows: 17,
                s_richSchema,
                (DeclaredRows: 10, Batches: new[] { (0, 10) }),
                (DeclaredRows: 20, Batches: new[] { (10, 20) }));

            using RecordBatch? b1 = await reader.ReadNextRecordBatchAsync();
            Assert.NotNull(b1);
            AssertRichBatchValues(b1!, expectedStartRow: 0, expectedLength: 10);

            using RecordBatch? b2 = await reader.ReadNextRecordBatchAsync();
            Assert.NotNull(b2);
            GC.Collect();
            GC.WaitForPendingFinalizers();
            AssertRichBatchValues(b2!, expectedStartRow: 10, expectedLength: 7);

            Assert.Null(await reader.ReadNextRecordBatchAsync());
        }

        [Fact]
        public async Task CloudFetchReader_WrappedInComplexTypeSerializingStream_TrimmedBatch_SerializesCleanly()
        {
            Schema metadataSchema = new Schema.Builder()
                .Field(f => f.Name("c_int32").DataType(Int32Type.Default).Nullable(true))
                .Field(f => f.Name("c_int64").DataType(Int64Type.Default).Nullable(true))
                .Field(f => f.Name("c_double").DataType(DoubleType.Default).Nullable(true))
                .Field(f => f.Name("c_bool").DataType(BooleanType.Default).Nullable(true))
                .Field(f => f.Name("c_string").DataType(StringType.Default).Nullable(true))
                .Field(f => f.Name("c_binary").DataType(BinaryType.Default).Nullable(true))
                .Field(f => f.Name("c_decimal").DataType(s_decimalType).Nullable(true))
                .Field(f => f.Name("c_date32").DataType(Date32Type.Default).Nullable(true))
                .Field(f => f.Name("c_timestamp").DataType(s_timestampType).Nullable(true))
                .Field(f => f.Name("c_list").DataType(s_listType).Nullable(true)
                    .Metadata(ColumnMetadataHelper.ArrowMetadataKey, "ARRAY<INT>"))
                .Field(f => f.Name("c_struct").DataType(s_structType).Nullable(true)
                    .Metadata(ColumnMetadataHelper.ArrowMetadataKey, "STRUCT<a:INT,b:STRING>"))
                .Build();

            using CloudFetchReader inner = CreateCloudFetchReader(
                totalExpectedRows: 8,
                metadataSchema,
                (DeclaredRows: 8, Batches: new[] { (0, 20) }));
            using ComplexTypeSerializingStream stream = new ComplexTypeSerializingStream(inner);

            using RecordBatch? batch = await stream.ReadNextRecordBatchAsync();
            Assert.NotNull(batch);
            Assert.Equal(8, batch!.Length);

            StringArray listJsonCol = Assert.IsType<StringArray>(batch.Column(9));
            StringArray structJsonCol = Assert.IsType<StringArray>(batch.Column(10));
            Assert.True(listJsonCol.IsNull(0));
            Assert.True(structJsonCol.IsNull(0));
            Assert.Equal("[1,2]", listJsonCol.GetString(1));
            Assert.Equal("{\"a\":101,\"b\":\"s-1\"}", structJsonCol.GetString(1));
            Assert.Equal("[7,8]", listJsonCol.GetString(7));
            Assert.Equal("{\"a\":107,\"b\":\"s-7\"}", structJsonCol.GetString(7));
        }

        [Theory]
        [InlineData(1)]
        [InlineData(7)]
        [InlineData(25)]
        public async Task DatabricksReader_TrimmedBatch_PreservesAllColumnValues(int expectedRows)
        {
            byte[] serializedBatch;
            using (RecordBatch source = BuildRichBatch(0, 25))
            {
                serializedBatch = ArrowSerializationHelpers.SerializeRecordBatch(source);
            }

            TFetchResultsResp initialResults = new TFetchResultsResp
            {
                HasMoreRows = false,
                Results = new TRowSet
                {
                    ArrowBatches = new List<TSparkArrowBatch>
                    {
                        new TSparkArrowBatch
                        {
                            Batch = serializedBatch,
                            RowCount = expectedRows,
                        }
                    }
                }
            };

            Mock<IHiveServer2Statement> statement = new Mock<IHiveServer2Statement>();
            statement.Setup(s => s.Trace).Returns(new ActivityTrace("TestActivitySource"));
            TSparkDirectResults? outDirect = null;
            statement.Setup(s => s.TryGetDirectResults(It.IsAny<IResponse>(), out outDirect)).Returns(false);

            Mock<IResponse> response = new Mock<IResponse>();

            using DatabricksReader reader = new DatabricksReader(statement.Object, s_richSchema, response.Object, initialResults, isLz4Compressed: false);
            using RecordBatch? batch = await reader.ReadNextRecordBatchAsync();
            Assert.NotNull(batch);

            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();

            AssertRichBatchValues(batch!, expectedStartRow: 0, expectedLength: expectedRows);
            Assert.Null(await reader.ReadNextRecordBatchAsync());
        }

        [Theory]
        [InlineData(0, 7)]
        [InlineData(3, 9)]
        [InlineData(20, 100)] // clamped to remaining 5 rows
        [InlineData(0, 0)]
        public async Task OwnedSlicedRecordBatch_ArrowStreamReaderBatch_PreservesDataAndFreesDeterministically(int offset, int requestedLength)
        {
            PoisoningMemoryAllocator allocator = new PoisoningMemoryAllocator();
            using MemoryStream ipcStream = SerializeBatchesToIpcStream(s_richSchema, (0, 25));
            using ArrowStreamReader streamReader = new ArrowStreamReader(ipcStream, allocator);

            RecordBatch? source = await streamReader.ReadNextRecordBatchAsync();
            Assert.NotNull(source);
            Assert.Equal(1, allocator.ActiveAllocations);
            int totalBeforeSlice = allocator.TotalAllocations;

            RecordBatch sliced = OwnedSlicedRecordBatch.Slice(source!, offset, requestedLength);

            // Zero-copy: no new backing memory allocations during Slice.
            Assert.Equal(totalBeforeSlice, allocator.TotalAllocations);
            Assert.Equal(1, allocator.ActiveAllocations);

            int expectedLength = Math.Min(25 - offset, requestedLength);
            AssertRichBatchValues(sliced, expectedStartRow: offset, expectedLength: expectedLength);

            // Disposing the slice deterministically frees the underlying IMemoryOwner<byte>.
            sliced.Dispose();
            Assert.Equal(0, allocator.ActiveAllocations);

            // Double dispose is idempotent and does not throw or double-decrement.
            sliced.Dispose();
            Assert.Equal(0, allocator.ActiveAllocations);
        }

        [Fact]
        public void OwnedSlicedRecordBatch_BuilderBatch_RetainsSharedMemoryHandlesAndFreesDeterministically()
        {
            PoisoningMemoryAllocator allocator = new PoisoningMemoryAllocator();
            Schema schema = new Schema.Builder()
                .Field(f => f.Name("id").DataType(Int64Type.Default).Nullable(true))
                .Field(f => f.Name("name").DataType(StringType.Default).Nullable(true))
                .Build();

            Int64Array.Builder idBuilder = new Int64Array.Builder();
            StringArray.Builder nameBuilder = new StringArray.Builder();
            for (int i = 0; i < 12; i++)
            {
                if (i % 3 == 0)
                {
                    idBuilder.AppendNull();
                    nameBuilder.AppendNull();
                }
                else
                {
                    idBuilder.Append(i * 100L);
                    nameBuilder.Append($"item-{i}");
                }
            }

            RecordBatch source = new RecordBatch(
                schema,
                new IArrowArray[] { idBuilder.Build(allocator), nameBuilder.Build(allocator) },
                12);

            int activeBeforeSlice = allocator.ActiveAllocations;
            Assert.True(activeBeforeSlice > 0);

            RecordBatch sliced = OwnedSlicedRecordBatch.Slice(source, offset: 2, length: 6);
            Assert.Equal(activeBeforeSlice, allocator.ActiveAllocations);

            Int64Array idCol = Assert.IsType<Int64Array>(sliced.Column(0));
            StringArray nameCol = Assert.IsType<StringArray>(sliced.Column(1));
            Assert.Equal(6, sliced.Length);
            for (int i = 0; i < 6; i++)
            {
                int orig = i + 2;
                if (orig % 3 == 0)
                {
                    Assert.True(idCol.IsNull(i));
                    Assert.True(nameCol.IsNull(i));
                }
                else
                {
                    Assert.Equal(orig * 100L, idCol.GetValue(i));
                    Assert.Equal($"item-{orig}", nameCol.GetString(i));
                }
            }

            sliced.Dispose();
            Assert.Equal(0, allocator.ActiveAllocations);

            sliced.Dispose();
            Assert.Equal(0, allocator.ActiveAllocations);
        }

        [Fact]
        public async Task OwnedSlicedRecordBatch_NestedSlice_FreesSourceOnceWhenOuterDisposed()
        {
            PoisoningMemoryAllocator allocator = new PoisoningMemoryAllocator();
            using MemoryStream ipcStream = SerializeBatchesToIpcStream(s_richSchema, (0, 25));
            using ArrowStreamReader streamReader = new ArrowStreamReader(ipcStream, allocator);

            RecordBatch? source = await streamReader.ReadNextRecordBatchAsync();
            Assert.NotNull(source);
            Assert.Equal(1, allocator.ActiveAllocations);

            RecordBatch first = OwnedSlicedRecordBatch.Slice(source!, offset: 2, length: 15);
            RecordBatch second = OwnedSlicedRecordBatch.Slice(first, offset: 3, length: 7);
            Assert.Equal(1, allocator.ActiveAllocations);

            AssertRichBatchValues(second, expectedStartRow: 5, expectedLength: 7);

            second.Dispose();
            Assert.Equal(0, allocator.ActiveAllocations);
        }

        [Fact]
        public async Task OwnedSlicedRecordBatch_FullRangeReturnsOriginalBatch()
        {
            PoisoningMemoryAllocator allocator = new PoisoningMemoryAllocator();
            using MemoryStream ipcStream = SerializeBatchesToIpcStream(s_richSchema, (0, 10));
            using ArrowStreamReader streamReader = new ArrowStreamReader(ipcStream, allocator);

            RecordBatch? source = await streamReader.ReadNextRecordBatchAsync();
            Assert.NotNull(source);

            RecordBatch result = OwnedSlicedRecordBatch.Slice(source!, offset: 0, length: 10);
            Assert.Same(source, result);
            Assert.Equal(1, allocator.ActiveAllocations);

            result.Dispose();
            Assert.Equal(0, allocator.ActiveAllocations);
        }

        [Fact]
        public void OwnedSlicedRecordBatch_ZeroColumnSchema_SlicesCleanly()
        {
            Schema emptySchema = new Schema.Builder().Build();
            RecordBatch source = new RecordBatch(emptySchema, System.Array.Empty<IArrowArray>(), length: 10);

            using RecordBatch sliced = OwnedSlicedRecordBatch.Slice(source, offset: 0, length: 4);
            Assert.Equal(4, sliced.Length);
            Assert.Equal(0, sliced.ColumnCount);
        }

        [Fact]
        public void OwnedSlicedRecordBatch_InvalidArguments_ThrowExpectedExceptions()
        {
            Assert.Throws<ArgumentNullException>(() => OwnedSlicedRecordBatch.Slice(null!, 0, 1));

            using RecordBatch batch = BuildRichBatch(0, 5);
            Assert.Throws<ArgumentOutOfRangeException>(() => OwnedSlicedRecordBatch.Slice(batch, -1, 1));
            Assert.Throws<ArgumentOutOfRangeException>(() => OwnedSlicedRecordBatch.Slice(batch, 6, 1));
            Assert.Throws<ArgumentOutOfRangeException>(() => OwnedSlicedRecordBatch.Slice(batch, 0, -1));
        }

        [Fact]
        public async Task OwnedSlicedRecordBatch_ArrowStreamWriterRoundTrip_WritesExactTrimmedRows()
        {
            PoisoningMemoryAllocator allocator = new PoisoningMemoryAllocator();
            using MemoryStream ipcStream = SerializeBatchesToIpcStream(s_richSchema, (0, 25));
            using ArrowStreamReader streamReader = new ArrowStreamReader(ipcStream, allocator);

            RecordBatch? source = await streamReader.ReadNextRecordBatchAsync();
            Assert.NotNull(source);

            MemoryStream output = new MemoryStream();
            using (RecordBatch sliced = OwnedSlicedRecordBatch.Slice(source!, offset: 0, length: 9))
            {
                using ArrowStreamWriter writer = new ArrowStreamWriter(output, sliced.Schema, leaveOpen: true);
                await writer.WriteRecordBatchAsync(sliced);
                await writer.WriteEndAsync();
            }

            Assert.Equal(0, allocator.ActiveAllocations);

            output.Position = 0;
            using ArrowStreamReader verifyReader = new ArrowStreamReader(output);
            using RecordBatch? roundTripped = await verifyReader.ReadNextRecordBatchAsync();
            Assert.NotNull(roundTripped);
            AssertRichBatchValues(roundTripped!, expectedStartRow: 0, expectedLength: 9);
            Assert.Null(await verifyReader.ReadNextRecordBatchAsync());
        }

        [Fact]
        public void OwnedSlicedRecordBatch_AfterDispose_SourceBatchIsCollectibleByGc()
        {
            WeakReference sourceWeakRef = CreateSliceAndDispose();

            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();

            Assert.False(sourceWeakRef.IsAlive);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static WeakReference CreateSliceAndDispose()
        {
            using MemoryStream ipcStream = SerializeBatchesToIpcStream(s_richSchema, (0, 25));
            using ArrowStreamReader reader = new ArrowStreamReader(ipcStream);
            RecordBatch source = reader.ReadNextRecordBatch()!;
            WeakReference weakRef = new WeakReference(source);

            using (RecordBatch sliced = OwnedSlicedRecordBatch.Slice(source, 0, 7))
            {
                AssertRichBatchValues(sliced, expectedStartRow: 0, expectedLength: 7);
            }

            return weakRef;
        }
    }
}
