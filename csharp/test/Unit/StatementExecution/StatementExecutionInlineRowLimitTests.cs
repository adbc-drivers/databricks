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
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using AdbcDrivers.Databricks.StatementExecution;
using AdbcDrivers.HiveServer2.Spark;
using Apache.Arrow;
using Apache.Arrow.Adbc;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using K4os.Compression.LZ4.Streams;
using Moq;
using Moq.Protected;
using Xunit;

namespace AdbcDrivers.Databricks.Tests.Unit.StatementExecution
{
    public class StatementExecutionInlineRowLimitTests
    {
        private static Dictionary<string, string> BaseProperties() => new Dictionary<string, string>
        {
            [SparkParameters.HostName] = "test.databricks.com",
            [DatabricksParameters.WarehouseId] = "wh-1",
            [SparkParameters.AccessToken] = "token",
        };

        private static byte[] CompressLz4(byte[] raw)
        {
            using MemoryStream output = new MemoryStream();
            using (LZ4EncoderStream lz4 = LZ4Stream.Encode(output, leaveOpen: true))
            {
                lz4.Write(raw, 0, raw.Length);
            }
            return output.ToArray();
        }

        private static Schema BuildMultiTypeSchema()
        {
            return new Schema.Builder()
                .Field(new Field("id", Int64Type.Default, true))
                .Field(new Field("label", StringType.Default, true))
                .Field(new Field("flag", BooleanType.Default, true))
                .Field(new Field("amount", new Decimal128Type(10, 2), true))
                .Field(new Field("void_col", NullType.Default, true))
                .Field(new Field("tags", new ListType(new Field("item", Int32Type.Default, true)), true))
                .Build();
        }

        private static object[] BuildMultiTypeManifestColumns() => new object[]
        {
            new { name = "id", position = 0, type_name = "LONG", type_text = "BIGINT" },
            new { name = "label", position = 1, type_name = "STRING", type_text = "STRING" },
            new { name = "flag", position = 2, type_name = "BOOLEAN", type_text = "BOOLEAN" },
            new { name = "amount", position = 3, type_name = "DECIMAL", type_text = "DECIMAL(10,2)", type_precision = 10, type_scale = 2 },
            new { name = "void_col", position = 4, type_name = "NULL", type_text = "VOID" },
            new { name = "tags", position = 5, type_name = "ARRAY", type_text = "ARRAY<INT>" },
        };

        private static byte[] BuildArrowIpcStream(int[] batchLengths)
        {
            Schema schema = BuildMultiTypeSchema();
            using MemoryStream ms = new MemoryStream();
            using (ArrowStreamWriter writer = new ArrowStreamWriter(ms, schema, leaveOpen: true))
            {
                int rowIndex = 0;
                foreach (int length in batchLengths)
                {
                    Int64Array.Builder idBuilder = new Int64Array.Builder();
                    StringArray.Builder labelBuilder = new StringArray.Builder();
                    BooleanArray.Builder flagBuilder = new BooleanArray.Builder();
                    Decimal128Array.Builder amountBuilder = new Decimal128Array.Builder(new Decimal128Type(10, 2));
                    ListArray.Builder tagsBuilder = new ListArray.Builder(new Field("item", Int32Type.Default, true));
                    Int32Array.Builder tagsValueBuilder = (Int32Array.Builder)tagsBuilder.ValueBuilder;

                    for (int i = 0; i < length; i++)
                    {
                        int r = rowIndex++;
                        if (r % 5 == 0)
                        {
                            idBuilder.AppendNull();
                            labelBuilder.AppendNull();
                            flagBuilder.AppendNull();
                            amountBuilder.AppendNull();
                            tagsBuilder.AppendNull();
                        }
                        else
                        {
                            idBuilder.Append(r * 10L);
                            labelBuilder.Append($"row-{r}");
                            flagBuilder.Append(r % 2 == 1);
                            amountBuilder.Append(r + 0.25m);
                            tagsBuilder.Append();
                            tagsValueBuilder.Append(r);
                            tagsValueBuilder.Append(r + 1);
                        }
                    }

                    using RecordBatch batch = new RecordBatch(
                        schema,
                        new IArrowArray[]
                        {
                            idBuilder.Build(),
                            labelBuilder.Build(),
                            flagBuilder.Build(),
                            amountBuilder.Build(),
                            new NullArray(length),
                            tagsBuilder.Build(),
                        },
                        length);
                    writer.WriteRecordBatch(batch);
                }
                writer.WriteEnd();
            }
            return ms.ToArray();
        }

        private static HttpClient CreateMockHttpClient(
            byte[][] rawChunkPayloads,
            long? totalRowCount,
            bool lz4Compressed,
            string state = "CLOSED")
        {
            byte[][] wireChunks = lz4Compressed
                ? rawChunkPayloads.Select(CompressLz4).ToArray()
                : rawChunkPayloads;

            object manifestObj = totalRowCount.HasValue
                ? (object)new
                {
                    format = "ARROW_STREAM",
                    result_compression = lz4Compressed ? "LZ4_FRAME" : "NONE",
                    total_chunk_count = wireChunks.Length,
                    total_row_count = totalRowCount.Value,
                    chunks = wireChunks.Select((c, idx) => new
                    {
                        chunk_index = idx,
                        row_offset = 0L,
                        row_count = idx == 0 ? totalRowCount.Value : 0L,
                        byte_count = (long)c.Length,
                    }).ToArray(),
                    schema = new
                    {
                        column_count = 6,
                        columns = BuildMultiTypeManifestColumns(),
                    },
                }
                : new
                {
                    format = "ARROW_STREAM",
                    result_compression = lz4Compressed ? "LZ4_FRAME" : "NONE",
                    total_chunk_count = wireChunks.Length,
                    chunks = wireChunks.Select((c, idx) => new
                    {
                        chunk_index = idx,
                        row_offset = 0L,
                        row_count = 0L,
                        byte_count = (long)c.Length,
                    }).ToArray(),
                    schema = new
                    {
                        column_count = 6,
                        columns = BuildMultiTypeManifestColumns(),
                    },
                };

            string executeBody = JsonSerializer.Serialize(new
            {
                statement_id = "stmt-inline-limit",
                status = new { state },
                manifest = manifestObj,
                result = new
                {
                    chunk_index = 0,
                    row_offset = 0,
                    row_count = totalRowCount,
                    attachment = wireChunks[0],
                },
            });

            string sessionBody = JsonSerializer.Serialize(new { session_id = "session-1" });

            Mock<HttpMessageHandler> handler = new Mock<HttpMessageHandler>();
            handler.Protected()
                .Setup<Task<HttpResponseMessage>>(
                    "SendAsync",
                    ItExpr.IsAny<HttpRequestMessage>(),
                    ItExpr.IsAny<CancellationToken>())
                .ReturnsAsync((HttpRequestMessage req, CancellationToken _) =>
                {
                    string path = req.RequestUri?.AbsolutePath ?? string.Empty;
                    if (path.EndsWith("/sessions"))
                    {
                        return new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent(sessionBody) };
                    }
                    if (path.Contains("/result/chunks/"))
                    {
                        int chunkIdx = int.Parse(path.Substring(path.LastIndexOf('/') + 1));
                        string chunkBody = JsonSerializer.Serialize(new
                        {
                            chunk_index = chunkIdx,
                            attachment = wireChunks[chunkIdx],
                        });
                        return new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent(chunkBody) };
                    }
                    if (req.Method == HttpMethod.Delete)
                    {
                        return new HttpResponseMessage(HttpStatusCode.OK);
                    }
                    return new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent(executeBody) };
                });

            return new HttpClient(handler.Object);
        }

        private static async Task<(long TotalRows, List<int> BatchLengths)> DrainAndVerifyAllValuesAsync(IArrowArrayStream stream)
        {
            long totalRows = 0;
            List<int> batchLengths = new List<int>();
            int rowIndex = 0;

            while (true)
            {
                using RecordBatch? batch = await stream.ReadNextRecordBatchAsync(CancellationToken.None);
                if (batch == null)
                {
                    break;
                }

                batchLengths.Add(batch.Length);
                totalRows += batch.Length;

                Int64Array ids = Assert.IsType<Int64Array>(batch.Column(0));
                StringArray labels = Assert.IsType<StringArray>(batch.Column(1));
                BooleanArray flags = Assert.IsType<BooleanArray>(batch.Column(2));
                Decimal128Array amounts = Assert.IsType<Decimal128Array>(batch.Column(3));
                StringArray voids = Assert.IsType<StringArray>(batch.Column(4));
                StringArray tags = Assert.IsType<StringArray>(batch.Column(5));

                for (int i = 0; i < batch.Length; i++)
                {
                    int r = rowIndex++;
                    Assert.True(voids.IsNull(i), $"void_col row {r} should be null");
                    if (r % 5 == 0)
                    {
                        Assert.True(ids.IsNull(i), $"id row {r} should be null");
                        Assert.True(labels.IsNull(i), $"label row {r} should be null");
                        Assert.True(flags.IsNull(i), $"flag row {r} should be null");
                        Assert.True(amounts.IsNull(i), $"amount row {r} should be null");
                        Assert.True(tags.IsNull(i), $"tags row {r} should be null");
                    }
                    else
                    {
                        Assert.Equal(r * 10L, ids.GetValue(i));
                        Assert.Equal($"row-{r}", labels.GetString(i));
                        Assert.Equal(r % 2 == 1, flags.GetValue(i));
                        Assert.Equal(r + 0.25m, amounts.GetValue(i));
                        Assert.Equal($"[{r},{r + 1}]", tags.GetString(i));
                    }
                }
            }

            // Confirm repeated calls after EOF stay null.
            Assert.Null(await stream.ReadNextRecordBatchAsync(CancellationToken.None));
            return (totalRows, batchLengths);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task InlineSingleChunk_ExcessRowsInFinalBatch_TrimsAndPreservesAllValues(bool lz4Compressed)
        {
            // Reproduces live SEA behavior (e.g. LIMIT 50000 returning 50,057 IPC rows across batches
            // while manifest.total_row_count is 50000).
            byte[] ipc = BuildArrowIpcStream(new[] { 100, 100, 57 });
            using HttpClient http = CreateMockHttpClient(new[] { ipc }, totalRowCount: 230, lz4Compressed);
            using StatementExecutionConnection conn = new StatementExecutionConnection(BaseProperties(), http);
            using StatementExecutionStatement stmt = (StatementExecutionStatement)conn.CreateStatement();
            stmt.SqlQuery = "SELECT * FROM t LIMIT 230";

            QueryResult result = await stmt.ExecuteQueryAsync(CancellationToken.None);
            using IArrowArrayStream stream = result.Stream!;

            Assert.Equal(230, result.RowCount);
            (long totalRows, List<int> batchLengths) = await DrainAndVerifyAllValuesAsync(stream);
            Assert.Equal(230, totalRows);
            Assert.Equal(new[] { 100, 100, 30 }, batchLengths);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task InlineSingleChunk_SingleOversizedBatch_TrimsWithoutUseAfterDispose(bool lz4Compressed)
        {
            byte[] ipc = BuildArrowIpcStream(new[] { 150 });
            using HttpClient http = CreateMockHttpClient(new[] { ipc }, totalRowCount: 42, lz4Compressed);
            using StatementExecutionConnection conn = new StatementExecutionConnection(BaseProperties(), http);
            using StatementExecutionStatement stmt = (StatementExecutionStatement)conn.CreateStatement();
            stmt.SqlQuery = "SELECT * FROM t LIMIT 42";

            QueryResult result = await stmt.ExecuteQueryAsync(CancellationToken.None);
            using IArrowArrayStream stream = result.Stream!;

            (long totalRows, List<int> batchLengths) = await DrainAndVerifyAllValuesAsync(stream);
            Assert.Equal(42, totalRows);
            Assert.Equal(new[] { 42 }, batchLengths);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task InlineMultiChunk_ExcessRowsAcrossChunks_TrimsToManifestTotalRowCount(bool lz4Compressed)
        {
            // SEA splits a single Arrow IPC stream across N attachment chunks.
            byte[] ipc = BuildArrowIpcStream(new[] { 60, 60, 45 });
            int split1 = ipc.Length / 3;
            int split2 = (2 * ipc.Length) / 3;
            byte[][] chunks = new[]
            {
                ipc.Take(split1).ToArray(),
                ipc.Skip(split1).Take(split2 - split1).ToArray(),
                ipc.Skip(split2).ToArray(),
            };

            using HttpClient http = CreateMockHttpClient(chunks, totalRowCount: 135, lz4Compressed);
            using StatementExecutionConnection conn = new StatementExecutionConnection(BaseProperties(), http);
            using StatementExecutionStatement stmt = (StatementExecutionStatement)conn.CreateStatement();
            stmt.SqlQuery = "SELECT * FROM t LIMIT 135";

            QueryResult result = await stmt.ExecuteQueryAsync(CancellationToken.None);
            using IArrowArrayStream stream = result.Stream!;

            (long totalRows, List<int> batchLengths) = await DrainAndVerifyAllValuesAsync(stream);
            Assert.Equal(135, totalRows);
            Assert.Equal(new[] { 60, 60, 15 }, batchLengths);
        }

        [Fact]
        public async Task InlineSingleChunk_ExactBatchBoundaryWithTrailingExcessBatch_StopsAtBoundary()
        {
            byte[] ipc = BuildArrowIpcStream(new[] { 50, 50, 30 });
            using HttpClient http = CreateMockHttpClient(new[] { ipc }, totalRowCount: 100, lz4Compressed: false);
            using StatementExecutionConnection conn = new StatementExecutionConnection(BaseProperties(), http);
            using StatementExecutionStatement stmt = (StatementExecutionStatement)conn.CreateStatement();
            stmt.SqlQuery = "SELECT * FROM t LIMIT 100";

            QueryResult result = await stmt.ExecuteQueryAsync(CancellationToken.None);
            using IArrowArrayStream stream = result.Stream!;

            (long totalRows, List<int> batchLengths) = await DrainAndVerifyAllValuesAsync(stream);
            Assert.Equal(100, totalRows);
            Assert.Equal(new[] { 50, 50 }, batchLengths);
        }

        [Fact]
        public async Task InlineSingleChunk_ExactMatch_ReturnsAllRowsUnchanged()
        {
            byte[] ipc = BuildArrowIpcStream(new[] { 40, 60 });
            using HttpClient http = CreateMockHttpClient(new[] { ipc }, totalRowCount: 100, lz4Compressed: false);
            using StatementExecutionConnection conn = new StatementExecutionConnection(BaseProperties(), http);
            using StatementExecutionStatement stmt = (StatementExecutionStatement)conn.CreateStatement();
            stmt.SqlQuery = "SELECT * FROM t LIMIT 100";

            QueryResult result = await stmt.ExecuteQueryAsync(CancellationToken.None);
            using IArrowArrayStream stream = result.Stream!;

            (long totalRows, List<int> batchLengths) = await DrainAndVerifyAllValuesAsync(stream);
            Assert.Equal(100, totalRows);
            Assert.Equal(new[] { 40, 60 }, batchLengths);
        }

        [Fact]
        public async Task InlineSingleChunk_ExplicitZeroTotalRowCountWithUntrimmedAttachment_ReturnsZeroRows()
        {
            byte[] ipc = BuildArrowIpcStream(new[] { 15 });
            using HttpClient http = CreateMockHttpClient(new[] { ipc }, totalRowCount: 0, lz4Compressed: false);
            using StatementExecutionConnection conn = new StatementExecutionConnection(BaseProperties(), http);
            using StatementExecutionStatement stmt = (StatementExecutionStatement)conn.CreateStatement();
            stmt.SqlQuery = "SELECT * FROM t LIMIT 0";

            QueryResult result = await stmt.ExecuteQueryAsync(CancellationToken.None);
            using IArrowArrayStream stream = result.Stream!;

            Assert.Equal(0, result.RowCount);
            Assert.Equal(6, stream.Schema.FieldsList.Count);
            Assert.Null(await stream.ReadNextRecordBatchAsync(CancellationToken.None));
        }

        [Fact]
        public async Task InlineSingleChunk_OmittedTotalRowCountInManifest_DoesNotTruncateToZero()
        {
            byte[] ipc = BuildArrowIpcStream(new[] { 25 });
            using HttpClient http = CreateMockHttpClient(new[] { ipc }, totalRowCount: null, lz4Compressed: false);
            using StatementExecutionConnection conn = new StatementExecutionConnection(BaseProperties(), http);
            using StatementExecutionStatement stmt = (StatementExecutionStatement)conn.CreateStatement();
            stmt.SqlQuery = "SELECT * FROM t";

            QueryResult result = await stmt.ExecuteQueryAsync(CancellationToken.None);
            using IArrowArrayStream stream = result.Stream!;

            (long totalRows, List<int> batchLengths) = await DrainAndVerifyAllValuesAsync(stream);
            Assert.Equal(25, totalRows);
            Assert.Equal(new[] { 25 }, batchLengths);
        }

        [Fact]
        public async Task InlineSingleChunk_EmptyBatchBeforeData_RespectsTotalRowCount()
        {
            byte[] ipc = BuildArrowIpcStream(new[] { 0, 50, 30 });
            using HttpClient http = CreateMockHttpClient(new[] { ipc }, totalRowCount: 65, lz4Compressed: false);
            using StatementExecutionConnection conn = new StatementExecutionConnection(BaseProperties(), http);
            using StatementExecutionStatement stmt = (StatementExecutionStatement)conn.CreateStatement();
            stmt.SqlQuery = "SELECT * FROM t LIMIT 65";

            QueryResult result = await stmt.ExecuteQueryAsync(CancellationToken.None);
            using IArrowArrayStream stream = result.Stream!;

            (long totalRows, List<int> batchLengths) = await DrainAndVerifyAllValuesAsync(stream);
            Assert.Equal(65, totalRows);
            Assert.Equal(new[] { 0, 50, 15 }, batchLengths);
        }

        [Fact]
        public async Task InlineSingleChunk_FewerIpcRowsThanManifest_ReturnsAvailableRowsCleanly()
        {
            byte[] ipc = BuildArrowIpcStream(new[] { 20 });
            using HttpClient http = CreateMockHttpClient(new[] { ipc }, totalRowCount: 50, lz4Compressed: false);
            using StatementExecutionConnection conn = new StatementExecutionConnection(BaseProperties(), http);
            using StatementExecutionStatement stmt = (StatementExecutionStatement)conn.CreateStatement();
            stmt.SqlQuery = "SELECT * FROM t LIMIT 50";

            QueryResult result = await stmt.ExecuteQueryAsync(CancellationToken.None);
            using IArrowArrayStream stream = result.Stream!;

            (long totalRows, List<int> batchLengths) = await DrainAndVerifyAllValuesAsync(stream);
            Assert.Equal(20, totalRows);
            Assert.Equal(new[] { 20 }, batchLengths);
        }

        [Fact]
        public async Task InlineSingleChunk_EarlyDispose_ThrowsObjectDisposedOnSubsequentRead()
        {
            byte[] ipc = BuildArrowIpcStream(new[] { 50, 50 });
            using HttpClient http = CreateMockHttpClient(new[] { ipc }, totalRowCount: 75, lz4Compressed: false);
            using StatementExecutionConnection conn = new StatementExecutionConnection(BaseProperties(), http);
            using StatementExecutionStatement stmt = (StatementExecutionStatement)conn.CreateStatement();
            stmt.SqlQuery = "SELECT * FROM t LIMIT 75";

            QueryResult result = await stmt.ExecuteQueryAsync(CancellationToken.None);
            IArrowArrayStream stream = result.Stream!;

            using (RecordBatch? first = await stream.ReadNextRecordBatchAsync(CancellationToken.None))
            {
                Assert.NotNull(first);
                Assert.Equal(50, first!.Length);
            }

            stream.Dispose();

            await Assert.ThrowsAsync<ObjectDisposedException>(
                async () => await stream.ReadNextRecordBatchAsync(CancellationToken.None));
        }

        [Fact]
        public async Task InlineSingleChunk_NativeComplexTypes_TrimsAndPreservesNestedValues()
        {
            byte[] ipc = BuildArrowIpcStream(new[] { 30 });
            Dictionary<string, string> props = BaseProperties();
            props[DatabricksParameters.EnableComplexDatatypeSupport] = "true";

            using HttpClient http = CreateMockHttpClient(new[] { ipc }, totalRowCount: 12, lz4Compressed: false);
            using StatementExecutionConnection conn = new StatementExecutionConnection(props, http);
            using StatementExecutionStatement stmt = (StatementExecutionStatement)conn.CreateStatement();
            stmt.SqlQuery = "SELECT * FROM t LIMIT 12";

            QueryResult result = await stmt.ExecuteQueryAsync(CancellationToken.None);
            using IArrowArrayStream stream = result.Stream!;

            using RecordBatch? batch = await stream.ReadNextRecordBatchAsync(CancellationToken.None);
            Assert.NotNull(batch);
            Assert.Equal(12, batch!.Length);

            ListArray tags = Assert.IsType<ListArray>(batch.Column(5));
            for (int r = 0; r < batch.Length; r++)
            {
                if (r % 5 == 0)
                {
                    Assert.True(tags.IsNull(r));
                }
                else
                {
                    Int32Array elem = Assert.IsType<Int32Array>(tags.GetSlicedValues(r));
                    Assert.Equal(2, elem.Length);
                    Assert.Equal(r, elem.GetValue(0));
                    Assert.Equal(r + 1, elem.GetValue(1));
                }
            }

            Assert.Null(await stream.ReadNextRecordBatchAsync(CancellationToken.None));
        }

        [Fact]
        public async Task InlineSingleChunk_NegativeTotalRowCount_TreatedAsUnlimited()
        {
            byte[] ipc = BuildArrowIpcStream(new[] { 12 });
            using HttpClient http = CreateMockHttpClient(new[] { ipc }, totalRowCount: -1, lz4Compressed: false);
            using StatementExecutionConnection conn = new StatementExecutionConnection(BaseProperties(), http);
            using StatementExecutionStatement stmt = (StatementExecutionStatement)conn.CreateStatement();
            stmt.SqlQuery = "SELECT * FROM t";

            QueryResult result = await stmt.ExecuteQueryAsync(CancellationToken.None);
            using IArrowArrayStream stream = result.Stream!;

            (long totalRows, _) = await DrainAndVerifyAllValuesAsync(stream);
            Assert.Equal(12, totalRows);
        }

        [Fact]
        public async Task InlineSingleChunk_CancelledToken_ThrowsOperationCanceledException()
        {
            byte[] ipc = BuildArrowIpcStream(new[] { 10 });
            using HttpClient http = CreateMockHttpClient(new[] { ipc }, totalRowCount: 0, lz4Compressed: false);
            using StatementExecutionConnection conn = new StatementExecutionConnection(BaseProperties(), http);
            using StatementExecutionStatement stmt = (StatementExecutionStatement)conn.CreateStatement();
            stmt.SqlQuery = "SELECT * FROM t LIMIT 0";

            QueryResult result = await stmt.ExecuteQueryAsync(CancellationToken.None);
            using IArrowArrayStream stream = result.Stream!;

            using CancellationTokenSource cts = new CancellationTokenSource();
            cts.Cancel();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                async () => await stream.ReadNextRecordBatchAsync(cts.Token));
        }

        [Fact]
        public void ResultManifest_TotalRowCount_DistinguishesExplicitZeroFromOmitted()
        {
            ResultManifest omitted = JsonSerializer.Deserialize<ResultManifest>("{\"format\":\"ARROW_STREAM\"}")!;
            Assert.Equal(0, omitted.TotalRowCount);
            Assert.Null(omitted.NullableTotalRowCount);

            ResultManifest explicitZero = JsonSerializer.Deserialize<ResultManifest>("{\"format\":\"ARROW_STREAM\",\"total_row_count\":0}")!;
            Assert.Equal(0, explicitZero.TotalRowCount);
            Assert.Equal(0L, explicitZero.NullableTotalRowCount);

            ResultManifest explicitPositive = JsonSerializer.Deserialize<ResultManifest>("{\"format\":\"ARROW_STREAM\",\"total_row_count\":50000}")!;
            Assert.Equal(50000, explicitPositive.TotalRowCount);
            Assert.Equal(50000L, explicitPositive.NullableTotalRowCount);
        }
    }
}
