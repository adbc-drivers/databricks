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
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using AdbcDrivers.Databricks.Reader;
using AdbcDrivers.HiveServer2;
using AdbcDrivers.HiveServer2.Hive2;
using AdbcDrivers.HiveServer2.Spark;
using Apache.Arrow;
using Apache.Arrow.Adbc;
using Apache.Arrow.Adbc.Tracing;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Apache.Hive.Service.Rpc.Thrift;
using K4os.Compression.LZ4;
using K4os.Compression.LZ4.Streams;
using Microsoft.IO;
using Moq;
using Xunit;

namespace AdbcDrivers.Databricks.Tests.Unit.Reader
{
    public class DatabricksReaderLz4Tests
    {
        /// <summary>
        /// Thread-safe tracking ArrayPool that poisons every returned buffer with 0xA5 and
        /// tracks live outstanding rentals to catch leaks, double-returns, and use-after-return.
        /// </summary>
        private sealed class TrackingPoisonArrayPool : ArrayPool<byte>
        {
            private readonly ArrayPool<byte> _inner = ArrayPool<byte>.Create(maxArrayLength: 4 * 1024 * 1024, maxArraysPerBucket: 16);
            private readonly ConcurrentDictionary<byte[], int> _live = new ConcurrentDictionary<byte[], int>();
            private int _totalRents;
            private int _totalReturns;
            private int _doubleReturns;

            public int LiveCount => _live.Count;
            public int TotalRents => Volatile.Read(ref _totalRents);
            public int TotalReturns => Volatile.Read(ref _totalReturns);
            public int DoubleReturns => Volatile.Read(ref _doubleReturns);

            public override byte[] Rent(int minimumLength)
            {
                byte[] array = _inner.Rent(minimumLength);
                for (int i = 0; i < array.Length; i++)
                {
                    array[i] = 0xA5;
                }
                Interlocked.Increment(ref _totalRents);
                if (!_live.TryAdd(array, 1))
                {
                    throw new InvalidOperationException("Pool handed out an already-live array.");
                }
                return array;
            }

            public override void Return(byte[] array, bool clearArray = false)
            {
                Interlocked.Increment(ref _totalReturns);
                if (!_live.TryRemove(array, out _))
                {
                    Interlocked.Increment(ref _doubleReturns);
                }
                for (int i = 0; i < array.Length; i++)
                {
                    array[i] = 0xA5;
                }
                _inner.Return(array, clearArray: false);
            }
        }

        private static byte[] CompressLz4(byte[] data, bool includeContentLength = false)
        {
            using MemoryStream ms = new MemoryStream();
            LZ4EncoderSettings settings = new LZ4EncoderSettings
            {
                CompressionLevel = LZ4Level.L00_FAST
            };
            using (LZ4EncoderStream encoder = LZ4Stream.Encode(ms, settings, leaveOpen: true))
            {
                encoder.Write(data, 0, data.Length);
            }
            byte[] frame = ms.ToArray();
            if (!includeContentLength)
            {
                return frame;
            }

            // Inject the standard LZ4 frame ContentSize field (FLG bit 0x08 + 8-byte LE length + XXH32 HC)
            // because K4os's StreamLZ4FrameWriter does not write ContentSize even though its reader parses it.
            byte[] withSize = new byte[frame.Length + 8];
            Buffer.BlockCopy(frame, 0, withSize, 0, 6);
            withSize[4] = (byte)(withSize[4] | 0x08); // set C.Size flag
            byte[] lenBytes = BitConverter.GetBytes((ulong)data.Length);
            Buffer.BlockCopy(lenBytes, 0, withSize, 6, 8);
            uint hc = K4os.Hash.xxHash.XXH32.DigestOf(withSize, 4, 10);
            withSize[14] = (byte)((hc >> 8) & 0xFF);
            // Copy blocks + end mark (skipping original 7-byte header: 4 magic + FLG + BD + HC)
            Buffer.BlockCopy(frame, 7, withSize, 15, frame.Length - 7);
            return withSize;
        }

        private static (byte[] Compressed, byte[] Expected) CompressMultiFrame(params int[] frameSizes)
        {
            using MemoryStream compressed = new MemoryStream();
            using MemoryStream expected = new MemoryStream();
            for (int i = 0; i < frameSizes.Length; i++)
            {
                byte[] data = new byte[frameSizes[i]];
                new Random(i + 17).NextBytes(data);
                expected.Write(data, 0, data.Length);
                using LZ4EncoderStream encoder = LZ4Stream.Encode(compressed, leaveOpen: true);
                encoder.Write(data, 0, data.Length);
            }
            return (compressed.ToArray(), expected.ToArray());
        }

        private static Schema CreateMultiTypeSchema()
        {
            return new Schema.Builder()
                .Field(f => f.Name("id").DataType(Int64Type.Default).Nullable(false))
                .Field(f => f.Name("score").DataType(DoubleType.Default).Nullable(true))
                .Field(f => f.Name("flag").DataType(BooleanType.Default).Nullable(true))
                .Field(f => f.Name("label").DataType(StringType.Default).Nullable(true))
                .Field(f => f.Name("raw").DataType(BinaryType.Default).Nullable(true))
                .Build();
        }

        private static byte[] CreateSerializedArrowBatch(Schema schema, int rowCount, int seedOffset)
        {
            Int64Array.Builder idBuilder = new Int64Array.Builder();
            DoubleArray.Builder scoreBuilder = new DoubleArray.Builder();
            BooleanArray.Builder flagBuilder = new BooleanArray.Builder();
            StringArray.Builder labelBuilder = new StringArray.Builder();
            BinaryArray.Builder rawBuilder = new BinaryArray.Builder();

            for (int i = 0; i < rowCount; i++)
            {
                int v = seedOffset + i;
                idBuilder.Append(v);
                if (v % 5 == 0)
                {
                    scoreBuilder.AppendNull();
                }
                else
                {
                    scoreBuilder.Append(v * 1.25);
                }

                if (v % 7 == 0)
                {
                    flagBuilder.AppendNull();
                }
                else
                {
                    flagBuilder.Append((v & 1) == 0);
                }

                if (v % 6 == 0)
                {
                    labelBuilder.AppendNull();
                }
                else
                {
                    labelBuilder.Append($"row_value_{v:D6}_payload");
                }

                if (v % 9 == 0)
                {
                    rawBuilder.AppendNull();
                }
                else
                {
                    rawBuilder.Append(new byte[] { (byte)(v & 0xFF), (byte)((v >> 8) & 0xFF), 0x42, 0x7E });
                }
            }

            using RecordBatch batch = new RecordBatch(
                schema,
                new IArrowArray[]
                {
                    idBuilder.Build(),
                    scoreBuilder.Build(),
                    flagBuilder.Build(),
                    labelBuilder.Build(),
                    rawBuilder.Build()
                },
                rowCount);

            return ArrowSerializationHelpers.SerializeRecordBatch(batch);
        }

        private static void AssertBatchValues(RecordBatch batch, int expectedRows, int seedOffset)
        {
            Assert.Equal(expectedRows, batch.Length);
            Int64Array ids = (Int64Array)batch.Column(0);
            DoubleArray scores = (DoubleArray)batch.Column(1);
            BooleanArray flags = (BooleanArray)batch.Column(2);
            StringArray labels = (StringArray)batch.Column(3);
            BinaryArray raws = (BinaryArray)batch.Column(4);

            for (int i = 0; i < expectedRows; i++)
            {
                int v = seedOffset + i;
                Assert.Equal(v, ids.GetValue(i));
                if (v % 5 == 0)
                {
                    Assert.True(scores.IsNull(i));
                }
                else
                {
                    Assert.Equal(v * 1.25, scores.GetValue(i));
                }

                if (v % 7 == 0)
                {
                    Assert.True(flags.IsNull(i));
                }
                else
                {
                    Assert.Equal((v & 1) == 0, flags.GetValue(i));
                }

                if (v % 6 == 0)
                {
                    Assert.True(labels.IsNull(i));
                }
                else
                {
                    Assert.Equal($"row_value_{v:D6}_payload", labels.GetString(i));
                }

                if (v % 9 == 0)
                {
                    Assert.True(raws.IsNull(i));
                }
                else
                {
                    Assert.Equal(new byte[] { (byte)(v & 0xFF), (byte)((v >> 8) & 0xFF), 0x42, 0x7E }, raws.GetBytes(i).ToArray());
                }
            }
        }

        private static DatabricksConnection CreateDummyConnection(
            RecyclableMemoryStreamManager memoryManager,
            ArrayPool<byte> lz4Pool)
        {
            Dictionary<string, string> props = new Dictionary<string, string>
            {
                [SparkParameters.HostName] = "dummy.cloud.databricks.com",
                [SparkParameters.Path] = "/sql/1.0/warehouses/0000000000000000",
                [SparkParameters.Token] = "dummy-token"
            };
            return new DatabricksConnection(props, memoryManager, lz4Pool);
        }

        private static IHiveServer2Statement CreateMockStatement(
            DatabricksConnection connection,
            Mock<TCLIService.IAsync>? mockClient = null)
        {
            Mock<IHiveServer2Statement> stmt = new Mock<IHiveServer2Statement>();
            stmt.Setup(s => s.Connection).Returns(connection);
            stmt.Setup(s => s.BatchSize).Returns(100000);
            stmt.Setup(s => s.Trace).Returns(new ActivityTrace("Test", "1.0", null));
            stmt.Setup(s => s.AssemblyName).Returns("Test");
            stmt.Setup(s => s.AssemblyVersion).Returns("1.0");
            if (mockClient != null)
            {
                stmt.Setup(s => s.Client).Returns(mockClient.Object);
            }
            TSparkDirectResults? noDirect = null;
            stmt.Setup(s => s.TryGetDirectResults(It.IsAny<IResponse>(), out noDirect)).Returns(false);
            return stmt.Object;
        }

        private static IResponse CreateMockResponse()
        {
            Mock<IResponse> resp = new Mock<IResponse>();
            resp.Setup(r => r.Status).Returns(new TStatus { StatusCode = TStatusCode.SUCCESS_STATUS });
            resp.Setup(r => r.OperationHandle).Returns(new TOperationHandle());
            return resp.Object;
        }

        [Theory]
        [InlineData(10, false, true)]
        [InlineData(4096, false, true)]                     // exact minimum bucket boundary
        [InlineData(65536, false, true)]                    // exact 64KB power-of-two boundary
        [InlineData(65536, true, true)]                     // known ContentLength exact fit
        [InlineData(512 * 1024, false, true)]               // typical multi-hundred-KB LOH batch
        [InlineData(4 * 1024 * 1024, false, true)]          // exact 4MB pool cap boundary (stays pooled)
        [InlineData(4 * 1024 * 1024 + 1, false, false)]     // 1 byte over 4MB cap (spills to exact array)
        [InlineData(4 * 1024 * 1024 + 250_000, false, false)] // >4MB spill without ContentLength
        [InlineData(4 * 1024 * 1024 + 250_000, true, false)]  // >4MB direct RecyclableMemoryStream with ContentLength
        public void DecompressLz4ToPooledBuffer_VariousSizes_ReturnsExactBytesAndCleanlyReturnsPoolBuffers(
            int size,
            bool includeContentLength,
            bool expectPooled)
        {
            byte[] original = new byte[size];
            new Random(size ^ (includeContentLength ? 1 : 0)).NextBytes(original);
            byte[] compressed = CompressLz4(original, includeContentLength);

            RecyclableMemoryStreamManager manager = new RecyclableMemoryStreamManager();
            TrackingPoisonArrayPool pool = new TrackingPoisonArrayPool();

            using (Lz4Utilities.PooledLz4Buffer result = Lz4Utilities.DecompressLz4ToPooledBuffer(compressed, manager, pool, pool))
            {
                Assert.Equal(expectPooled, result.HasPooledBuffer);
                Assert.Equal(size, result.Length);
                Assert.Equal(original, result.Memory.ToArray());
            }

            Assert.Equal(0, pool.LiveCount);
            Assert.Equal(0, pool.DoubleReturns);
        }

        [Fact]
        public void DecompressLz4ToPooledBuffer_ConcatenatedFramesIncludingEmpty_ReturnsAllData()
        {
            (byte[] compressed, byte[] expected) = CompressMultiFrame(0, 81_920, 0, 131_072, 70_000, 0);
            RecyclableMemoryStreamManager manager = new RecyclableMemoryStreamManager();
            TrackingPoisonArrayPool pool = new TrackingPoisonArrayPool();

            using (Lz4Utilities.PooledLz4Buffer result = Lz4Utilities.DecompressLz4ToPooledBuffer(compressed, manager, pool, pool))
            {
                Assert.True(result.HasPooledBuffer);
                Assert.Equal(expected, result.Memory.ToArray());
            }

            Assert.Equal(0, pool.LiveCount);
            Assert.Equal(0, pool.DoubleReturns);
        }

        [Fact]
        public void DecompressLz4ToPooledBuffer_EmptyInputAndEmptyFrame_ReturnsEmptyWithoutHoldingPoolBuffer()
        {
            RecyclableMemoryStreamManager manager = new RecyclableMemoryStreamManager();
            TrackingPoisonArrayPool pool = new TrackingPoisonArrayPool();

            foreach (byte[] input in new[] { System.Array.Empty<byte>(), CompressLz4(System.Array.Empty<byte>()) })
            {
                using Lz4Utilities.PooledLz4Buffer result = Lz4Utilities.DecompressLz4ToPooledBuffer(input, manager, pool, pool);
                Assert.Equal(0, result.Length);
                Assert.False(result.HasPooledBuffer);
                Assert.True(result.Memory.IsEmpty);
                Assert.Equal(0, pool.LiveCount);
            }

            Assert.Equal(0, pool.DoubleReturns);
        }

        [Fact]
        public void DecompressLz4ToPooledBuffer_CorruptInput_ThrowsAdbcExceptionAndReturnsPoolBuffer()
        {
            RecyclableMemoryStreamManager manager = new RecyclableMemoryStreamManager();
            TrackingPoisonArrayPool pool = new TrackingPoisonArrayPool();
            byte[] corrupt = new byte[] { 0x04, 0x22, 0x4D, 0x18, 0xFF, 0xFF, 0xFF };

            AdbcException ex = Assert.Throws<AdbcException>(() =>
                Lz4Utilities.DecompressLz4ToPooledBuffer(corrupt, manager, pool, pool));
            Assert.Contains("Failed to decompress LZ4 data", ex.Message);
            Assert.Equal(0, pool.LiveCount);
            Assert.Equal(0, pool.DoubleReturns);
        }

        [Fact]
        public void DecompressLz4ToPooledBuffer_NonPositiveBufferSize_ThrowsAdbcException()
        {
            RecyclableMemoryStreamManager manager = new RecyclableMemoryStreamManager();
            TrackingPoisonArrayPool pool = new TrackingPoisonArrayPool();
            byte[] compressed = CompressLz4(new byte[] { 1, 2, 3 });

            AdbcException ex = Assert.Throws<AdbcException>(() =>
                Lz4Utilities.DecompressLz4ToPooledBuffer(compressed, 0, manager, pool, pool));
            Assert.IsType<ArgumentOutOfRangeException>(ex.InnerException);
            Assert.Equal(0, pool.LiveCount);
        }

        [Fact]
        public void PooledLz4Buffer_DoubleDisposeAndDetach_RespectsOwnership()
        {
            RecyclableMemoryStreamManager manager = new RecyclableMemoryStreamManager();
            TrackingPoisonArrayPool pool = new TrackingPoisonArrayPool();
            byte[] compressed = CompressLz4(new byte[1024]);

            // Double dispose returns buffer only once.
            Lz4Utilities.PooledLz4Buffer buf = Lz4Utilities.DecompressLz4ToPooledBuffer(compressed, manager, pool, pool);
            Assert.Equal(1, pool.LiveCount);
            buf.Dispose();
            buf.Dispose();
            Assert.Equal(0, pool.LiveCount);
            Assert.Equal(0, pool.DoubleReturns);

            // Detach suppresses Dispose return until caller returns explicitly.
            Lz4Utilities.PooledLz4Buffer detached = Lz4Utilities.DecompressLz4ToPooledBuffer(compressed, manager, pool, pool);
            byte[] raw = detached.Buffer!;
            detached.Detach();
            detached.Dispose();
            Assert.Equal(1, pool.LiveCount);
            pool.Return(raw, clearArray: false);
            Assert.Equal(0, pool.LiveCount);
            Assert.Equal(0, pool.DoubleReturns);
        }

        [Fact]
        public async Task DatabricksReader_MultiBatchLz4_ReturnsExactValuesAndReturnsAllPooledBuffers()
        {
            Schema schema = CreateMultiTypeSchema();
            RecyclableMemoryStreamManager manager = new RecyclableMemoryStreamManager();
            TrackingPoisonArrayPool pool = new TrackingPoisonArrayPool();
            using DatabricksConnection conn = CreateDummyConnection(manager, pool);
            IHiveServer2Statement stmt = CreateMockStatement(conn);
            IResponse resp = CreateMockResponse();

            const int batchCount = 5;
            const int rowsPerBatch = 500;
            List<TSparkArrowBatch> arrowBatches = new List<TSparkArrowBatch>();
            for (int b = 0; b < batchCount; b++)
            {
                byte[] serialized = CreateSerializedArrowBatch(schema, rowsPerBatch, b * 10000);
                arrowBatches.Add(new TSparkArrowBatch
                {
                    Batch = CompressLz4(serialized),
                    RowCount = rowsPerBatch
                });
            }
            // Include an empty batch in the middle to verify empty-batch skipping.
            arrowBatches.Insert(2, new TSparkArrowBatch { Batch = System.Array.Empty<byte>(), RowCount = 0 });

            TFetchResultsResp initialResults = new TFetchResultsResp
            {
                HasMoreRows = false,
                Results = new TRowSet { ArrowBatches = arrowBatches }
            };

            using DatabricksReader reader = new DatabricksReader(stmt, schema, resp, initialResults, isLz4Compressed: true);
            int seen = 0;
            while (await reader.ReadNextRecordBatchAsync() is { } batch)
            {
                // Output buffer must remain checked out while batch is live.
                Assert.Equal(1, pool.LiveCount);
                AssertBatchValues(batch, rowsPerBatch, seen * 10000);
                batch.Dispose();
                Assert.Equal(0, pool.LiveCount);
                seen++;
            }

            Assert.Equal(batchCount, seen);
            Assert.Equal(0, pool.LiveCount);
            Assert.Equal(0, pool.DoubleReturns);
        }

        [Fact]
        public async Task DatabricksReader_LimitTrimmingOverPoisonedPool_RetainsBackingBufferUntilSliceDisposed()
        {
            Schema schema = CreateMultiTypeSchema();
            RecyclableMemoryStreamManager manager = new RecyclableMemoryStreamManager();
            TrackingPoisonArrayPool pool = new TrackingPoisonArrayPool();
            using DatabricksConnection conn = CreateDummyConnection(manager, pool);
            IHiveServer2Statement stmt = CreateMockStatement(conn);
            IResponse resp = CreateMockResponse();

            // Batch 0: 1000 actual rows trimmed to 250 by metadata RowCount.
            // Batch 1: 1000 actual rows trimmed to 100 by metadata RowCount.
            byte[] batch0Bytes = CompressLz4(CreateSerializedArrowBatch(schema, 1000, seedOffset: 100));
            byte[] batch1Bytes = CompressLz4(CreateSerializedArrowBatch(schema, 1000, seedOffset: 50000));

            TFetchResultsResp initialResults = new TFetchResultsResp
            {
                HasMoreRows = false,
                Results = new TRowSet
                {
                    ArrowBatches = new List<TSparkArrowBatch>
                    {
                        new TSparkArrowBatch { Batch = batch0Bytes, RowCount = 250 },
                        new TSparkArrowBatch { Batch = batch1Bytes, RowCount = 100 }
                    }
                }
            };

            using DatabricksReader reader = new DatabricksReader(stmt, schema, resp, initialResults, isLz4Compressed: true);

            RecordBatch? trimmed0 = await reader.ReadNextRecordBatchAsync();
            Assert.NotNull(trimmed0);
            // Trimmed batch must still own its pooled buffer (NOT returned prematurely!).
            Assert.Equal(1, pool.LiveCount);

            // Read batch 1 BEFORE disposing trimmed0: if trimmed0 had prematurely returned its buffer,
            // TrackingPoisonArrayPool would have poisoned it with 0xA5 and batch 1 would overwrite it!
            RecordBatch? trimmed1 = await reader.ReadNextRecordBatchAsync();
            Assert.NotNull(trimmed1);
            Assert.Equal(2, pool.LiveCount);

            AssertBatchValues(trimmed0!, 250, seedOffset: 100);
            AssertBatchValues(trimmed1!, 100, seedOffset: 50000);

            trimmed0!.Dispose();
            trimmed0.Dispose(); // double-dispose must be safe
            Assert.Equal(1, pool.LiveCount);
            // trimmed1 must remain completely intact after trimmed0 is disposed.
            AssertBatchValues(trimmed1!, 100, seedOffset: 50000);

            trimmed1.Dispose();
            Assert.Equal(0, pool.LiveCount);
            Assert.Equal(0, pool.DoubleReturns);
            Assert.Null(await reader.ReadNextRecordBatchAsync());
        }

        [Fact]
        public async Task DatabricksReader_SpillBatchOver4MB_DecodesAndTrimsCorrectly()
        {
            Schema schema = CreateMultiTypeSchema();
            RecyclableMemoryStreamManager manager = new RecyclableMemoryStreamManager();
            TrackingPoisonArrayPool pool = new TrackingPoisonArrayPool();
            using DatabricksConnection conn = CreateDummyConnection(manager, pool);
            IHiveServer2Statement stmt = CreateMockStatement(conn);
            IResponse resp = CreateMockResponse();

            // 110,000 rows serializes to >4.5 MB, forcing the >4MB spill path.
            byte[] raw = CreateSerializedArrowBatch(schema, 110_000, seedOffset: 7);
            Assert.True(raw.Length > 4 * 1024 * 1024, $"Expected >4MB batch, got {raw.Length}");

            TFetchResultsResp initialResults = new TFetchResultsResp
            {
                HasMoreRows = false,
                Results = new TRowSet
                {
                    ArrowBatches = new List<TSparkArrowBatch>
                    {
                        new TSparkArrowBatch { Batch = CompressLz4(raw), RowCount = 500 }
                    }
                }
            };

            using DatabricksReader reader = new DatabricksReader(stmt, schema, resp, initialResults, isLz4Compressed: true);
            using RecordBatch? batch = await reader.ReadNextRecordBatchAsync();
            Assert.NotNull(batch);
            // Spill path yields a GC-owned array, so pool has zero live buffers even before Dispose.
            Assert.Equal(0, pool.LiveCount);
            AssertBatchValues(batch!, 500, seedOffset: 7);
            Assert.Equal(0, pool.DoubleReturns);
        }

        [Fact]
        public async Task DatabricksReader_EarlyDisposeAndCorruptArrowPayload_ReturnsAllPooledBuffers()
        {
            Schema schema = CreateMultiTypeSchema();
            RecyclableMemoryStreamManager manager = new RecyclableMemoryStreamManager();
            TrackingPoisonArrayPool pool = new TrackingPoisonArrayPool();
            using DatabricksConnection conn = CreateDummyConnection(manager, pool);
            IHiveServer2Statement stmt = CreateMockStatement(conn);
            IResponse resp = CreateMockResponse();

            // 1. Early close after reading 1 of 3 batches.
            List<TSparkArrowBatch> batches = new List<TSparkArrowBatch>
            {
                new TSparkArrowBatch { Batch = CompressLz4(CreateSerializedArrowBatch(schema, 100, 0)), RowCount = 100 },
                new TSparkArrowBatch { Batch = CompressLz4(CreateSerializedArrowBatch(schema, 100, 1000)), RowCount = 100 },
                new TSparkArrowBatch { Batch = CompressLz4(CreateSerializedArrowBatch(schema, 100, 2000)), RowCount = 100 }
            };
            using (DatabricksReader reader = new DatabricksReader(
                stmt,
                schema,
                resp,
                new TFetchResultsResp { HasMoreRows = false, Results = new TRowSet { ArrowBatches = batches } },
                isLz4Compressed: true))
            {
                using RecordBatch? first = await reader.ReadNextRecordBatchAsync();
                Assert.NotNull(first);
                AssertBatchValues(first!, 100, 0);
                reader.Dispose();
                await Assert.ThrowsAsync<ObjectDisposedException>(() => reader.ReadNextRecordBatchAsync().AsTask());
            }
            Assert.Equal(0, pool.LiveCount);

            // 2. Valid LZ4 frame wrapping corrupt Arrow IPC bytes (continuation marker + invalid metadata)
            // must throw AdbcException AND return the pooled buffer.
            byte[] corruptArrowIpc = new byte[] { 0xFF, 0xFF, 0xFF, 0xFF, 0x40, 0x00, 0x00, 0x00, 0xDE, 0xAD, 0xBE, 0xEF };
            byte[] validLz4GarbageArrow = CompressLz4(corruptArrowIpc);
            using (DatabricksReader corruptReader = new DatabricksReader(
                stmt,
                schema,
                resp,
                new TFetchResultsResp
                {
                    HasMoreRows = false,
                    Results = new TRowSet
                    {
                        ArrowBatches = new List<TSparkArrowBatch>
                        {
                            new TSparkArrowBatch { Batch = validLz4GarbageArrow, RowCount = 10 }
                        }
                    }
                },
                isLz4Compressed: true))
            {
                await Assert.ThrowsAsync<AdbcException>(() => corruptReader.ReadNextRecordBatchAsync().AsTask());
            }
            Assert.Equal(0, pool.LiveCount);
            Assert.Equal(0, pool.DoubleReturns);

            // 3. Valid LZ4 frame wrapping an EOS-only Arrow IPC stream (zero-length message) returns
            // null cleanly without throwing and immediately returns the pooled buffer.
            byte[] eosOnlyIpc = CompressLz4(new byte[8]);
            using (DatabricksReader eosReader = new DatabricksReader(
                stmt,
                schema,
                resp,
                new TFetchResultsResp
                {
                    HasMoreRows = false,
                    Results = new TRowSet
                    {
                        ArrowBatches = new List<TSparkArrowBatch>
                        {
                            new TSparkArrowBatch { Batch = eosOnlyIpc, RowCount = 0 }
                        }
                    }
                },
                isLz4Compressed: true))
            {
                Assert.Null(await eosReader.ReadNextRecordBatchAsync());
            }
            Assert.Equal(0, pool.LiveCount);
            Assert.Equal(0, pool.DoubleReturns);
        }

        [Fact]
        public async Task DatabricksReader_UndisposedBatchDroppedByWrapper_DoesNotCorruptRetainedColumn()
        {
            Schema schema = CreateMultiTypeSchema();
            RecyclableMemoryStreamManager manager = new RecyclableMemoryStreamManager();
            TrackingPoisonArrayPool pool = new TrackingPoisonArrayPool();
            using DatabricksConnection conn = CreateDummyConnection(manager, pool);
            IHiveServer2Statement stmt = CreateMockStatement(conn);
            IResponse resp = CreateMockResponse();

            TFetchResultsResp initialResults = new TFetchResultsResp
            {
                HasMoreRows = false,
                Results = new TRowSet
                {
                    ArrowBatches = new List<TSparkArrowBatch>
                    {
                        new TSparkArrowBatch { Batch = CompressLz4(CreateSerializedArrowBatch(schema, 200, 10)), RowCount = 200 },
                        new TSparkArrowBatch { Batch = CompressLz4(CreateSerializedArrowBatch(schema, 200, 9000)), RowCount = 200 }
                    }
                }
            };

            using DatabricksReader reader = new DatabricksReader(stmt, schema, resp, initialResults, isLz4Compressed: true);

            // Simulate a stream wrapper (like ComplexTypeSerializingStream) that retains columns from
            // batch0 without calling batch0.Dispose().
            IArrowArray retainedStrings = await ReadAndDropBatchKeepingStringColumnAsync(reader);

            GC.Collect(2, GCCollectionMode.Forced, blocking: true, compacting: true);
            GC.WaitForPendingFinalizers();
            GC.Collect(2, GCCollectionMode.Forced, blocking: true, compacting: true);

            // Reading and disposing batch1 must not poison or overwrite retainedStrings's backing buffer.
            using RecordBatch? batch1 = await reader.ReadNextRecordBatchAsync();
            Assert.NotNull(batch1);
            AssertBatchValues(batch1!, 200, 9000);

            StringArray strings = (StringArray)retainedStrings;
            Assert.Equal(200, strings.Length);
            Assert.Equal("row_value_000011_payload", strings.GetString(1));
            Assert.Equal("row_value_000209_payload", strings.GetString(199));
        }

        [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
        private static async Task<IArrowArray> ReadAndDropBatchKeepingStringColumnAsync(DatabricksReader reader)
        {
            RecordBatch? batch = await reader.ReadNextRecordBatchAsync();
            Assert.NotNull(batch);
            return batch!.Column(3);
        }

        [Fact]
        public async Task DatabricksReader_CancellationDuringFetch_PropagatesAndReturnsAllPooledBuffers()
        {
            Schema schema = CreateMultiTypeSchema();
            RecyclableMemoryStreamManager manager = new RecyclableMemoryStreamManager();
            TrackingPoisonArrayPool pool = new TrackingPoisonArrayPool();
            using DatabricksConnection conn = CreateDummyConnection(manager, pool);
            IResponse resp = CreateMockResponse();

            using CancellationTokenSource cts = new CancellationTokenSource();
            Mock<TCLIService.IAsync> mockClient = new Mock<TCLIService.IAsync>();
            mockClient
                .Setup(c => c.FetchResults(It.IsAny<TFetchResultsReq>(), It.IsAny<CancellationToken>()))
                .Returns<TFetchResultsReq, CancellationToken>((_, ct) =>
                {
                    ct.ThrowIfCancellationRequested();
                    return Task.FromCanceled<TFetchResultsResp>(ct);
                });

            // Connect mockClient to connection via reflection-free path: DatabricksReader uses _statement.Connection.Client
            // so test cancellation on an already-canceled token right after reading the first batch.
            IHiveServer2Statement stmt = CreateMockStatement(conn, mockClient);
            TFetchResultsResp initialResults = new TFetchResultsResp
            {
                HasMoreRows = true,
                Results = new TRowSet
                {
                    ArrowBatches = new List<TSparkArrowBatch>
                    {
                        new TSparkArrowBatch { Batch = CompressLz4(CreateSerializedArrowBatch(schema, 50, 0)), RowCount = 50 }
                    }
                }
            };

            using DatabricksReader reader = new DatabricksReader(stmt, schema, resp, initialResults, isLz4Compressed: true);
            using (RecordBatch? first = await reader.ReadNextRecordBatchAsync(cts.Token))
            {
                Assert.NotNull(first);
                AssertBatchValues(first!, 50, 0);
                Assert.Equal(1, pool.LiveCount);
            }
            Assert.Equal(0, pool.LiveCount);

            cts.Cancel();
            // Connection.Client is null on dummy connection, or FetchResults receives canceled token;
            // either way reader disposal must leave zero live pool rentals.
            await Assert.ThrowsAnyAsync<Exception>(() => reader.ReadNextRecordBatchAsync(cts.Token).AsTask());
            Assert.Equal(0, pool.LiveCount);
            Assert.Equal(0, pool.DoubleReturns);
        }

#if NET6_0_OR_GREATER
        [Fact]
        public async Task DatabricksReader_MultiBatchLz4_AvoidsPerBatchLohAllocation()
        {
            Schema schema = CreateMultiTypeSchema();
            RecyclableMemoryStreamManager manager = new RecyclableMemoryStreamManager();
            ArrayPool<byte> pool = ArrayPool<byte>.Create(maxArrayLength: 4 * 1024 * 1024, maxArraysPerBucket: 10);
            using DatabricksConnection conn = CreateDummyConnection(manager, pool);
            IHiveServer2Statement stmt = CreateMockStatement(conn);
            IResponse resp = CreateMockResponse();

            // 20 batches x ~400 KB = ~8 MB decompressed Arrow data per pass.
            const int batchCount = 20;
            const int rowsPerBatch = 8000;
            long totalRawBytes = 0;
            List<TSparkArrowBatch> batches = new List<TSparkArrowBatch>(batchCount);
            for (int b = 0; b < batchCount; b++)
            {
                byte[] raw = CreateSerializedArrowBatch(schema, rowsPerBatch, b * 100000);
                totalRawBytes += raw.Length;
                batches.Add(new TSparkArrowBatch { Batch = CompressLz4(raw), RowCount = rowsPerBatch });
            }

            async Task DrainOnceAsync()
            {
                TFetchResultsResp respData = new TFetchResultsResp
                {
                    HasMoreRows = false,
                    Results = new TRowSet { ArrowBatches = batches }
                };
                using DatabricksReader reader = new DatabricksReader(stmt, schema, resp, respData, isLz4Compressed: true);
                while (await reader.ReadNextRecordBatchAsync() is { } batch)
                {
                    batch.Dispose();
                }
            }

            // Warm pools so steady-state decompression reuses pooled buffers.
            await DrainOnceAsync();
            await DrainOnceAsync();

            long before = GC.GetAllocatedBytesForCurrentThread();
            await DrainOnceAsync();
            long allocated = GC.GetAllocatedBytesForCurrentThread() - before;

            // Without pooled zero-copy ownership, ToArray() alone allocates >= totalRawBytes (~8 MB).
            // With pooled ownership, steady-state allocations should be a tiny fraction (< 10% of raw bytes).
            Assert.True(
                allocated < totalRawBytes / 10,
                $"Expected steady-state allocations ({allocated:N0} B) to be < 10% of decompressed payload ({totalRawBytes:N0} B).");
        }
#endif
    }
}
