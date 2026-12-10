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
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AdbcDrivers.Databricks.StatementExecution;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Microsoft.IO;

namespace AdbcDrivers.Databricks
{
    /// <summary>
    /// Performs a one-time background warm-up of process-wide execution and result-decoding
    /// metadata overlapped with the session-open network round trip on hosts with more than two
    /// logical CPUs (<see cref="Environment.ProcessorCount"/> &gt; 2).
    /// <para>
    /// On Thrift, warms only Thrift-used components: K4os LZ4 frame decoding,
    /// <see cref="ArrowStreamReader"/>, <see cref="GeospatialTransformingStream"/> constructor,
    /// and <see cref="ComplexTypeSerializingStream"/>.
    /// On Statement Execution API (SEA/REST), additionally warms SEA JSON serializer metadata,
    /// <see cref="ArrowTypeParser"/>, <see cref="ConcatenatedReadOnlyMemoryStream"/>,
    /// <see cref="NullColumnSerializingStream"/>, <see cref="IntervalSerializingStream"/>, and
    /// <see cref="GeospatialTransformingStream.CreateForStatementExecutionAsync"/>.
    /// </para>
    /// Uses only tiny in-memory payloads with isolated ephemeral pools and no I/O, logging, or telemetry.
    /// </summary>
    internal static class ColdStartWarmup
    {
        // Skip background warm-up on small hosts where a background JIT thread competes with
        // connection open on the same 1-2 CPU cores.
        internal const int MinProcessorCountExclusive = 2;

        internal static readonly WarmupCoordinator ProcessCoordinator = new WarmupCoordinator();

        // Minimal 1-row, 4-column (INT32, INT64, STRING, DECIMAL(10,2)) Arrow IPC stream
        // compressed as an LZ4 frame with content checksum enabled (376 bytes).
        internal const string MinimalLz4ArrowIpcBase64 =
            "BCJNGERAXmUBAADzHP/////oAAAAEAAAAAAACgAMAAYABQAIAAoAAAAAAQQADAAAAAgACAAAAAQGAPEAAAAEAAAAjAAAAFgAAAA0GgDTAACQ////AAABBxwAADQAEQwyABEIVgDyAAAAAgAAAAEAAABkAAAAvCwAIQUQXAAxAAAEAgACIABScwAAANwgACMCFFwAEdAQADMAAUBEABFsZACREAAIAAYABwAMcABIAAABAnwAMQgAB7AAUwAAAAEgOABAaQAAAPAAUSgBAAAUGwBTAAAMABbyAANIAJMDBAAYAAAAEAEhAEMACgAYzABTCgAAAKwsAQUfAEEAAAAJBgAPAgADE0AXAAQIAAQCAAQQAAQIABSAGQADAgAEEAAEIAATwBgABBAAAU0BCAIAA5EAAsgBAgIABFQBCAIAAycABQIADxAAHQ8CAB0MYAAPAgAhD0QAKR9hcQAhBwIAF3sMAMAAAAAA/////wAAAAAAAAAAuXl7Yw==";

        internal static readonly byte[] s_minimalExecuteResponseJson = Encoding.UTF8.GetBytes(
            "{\"statement_id\":\"w\",\"status\":{\"state\":\"CLOSED\",\"session_version\":{\"version_id\":1}}," +
            "\"manifest\":{\"format\":\"ARROW_STREAM\",\"schema\":{\"column_count\":4,\"columns\":[" +
            "{\"name\":\"i\",\"position\":0,\"type_name\":\"INT\",\"type_text\":\"INT\"}," +
            "{\"name\":\"l\",\"position\":1,\"type_name\":\"LONG\",\"type_text\":\"BIGINT\"}," +
            "{\"name\":\"s\",\"position\":2,\"type_name\":\"STRING\",\"type_text\":\"STRING\"}," +
            "{\"name\":\"d\",\"position\":3,\"type_name\":\"DECIMAL\",\"type_text\":\"DECIMAL(10,2)\",\"type_precision\":10,\"type_scale\":2}" +
            "]},\"total_chunk_count\":1,\"chunks\":[{\"chunk_index\":0,\"row_count\":1,\"row_offset\":0,\"byte_count\":376}]," +
            "\"total_row_count\":1,\"total_byte_count\":376,\"result_compression\":\"LZ4_FRAME\",\"truncated\":false}," +
            "\"result\":{\"chunk_index\":0,\"row_offset\":0,\"row_count\":1,\"byte_count\":376,\"attachment\":\"" + MinimalLz4ArrowIpcBase64 + "\"}}");

        /// <summary>
        /// Parses and validates the <see cref="DatabricksParameters.ColdStartWarmup"/> option (default: true).
        /// </summary>
        internal static bool IsWarmupEnabled(IReadOnlyDictionary<string, string> properties)
        {
            return PropertyHelper.GetBooleanPropertyWithValidation(
                properties,
                DatabricksParameters.ColdStartWarmup,
                defaultValue: true);
        }

        internal static byte[]? RunSeaJsonWarmup()
        {
            try
            {
                ExecuteStatementResponse? response =
                    StatementExecutionClient.WarmUpJsonSerialization(s_minimalExecuteResponseJson);
                return response?.Result?.Attachment;
            }
            catch
            {
                // Best-effort warm-up: never propagate exceptions from background work.
                return null;
            }
        }

        /// <summary>
        /// Warms only components executed on the Thrift result path: K4os LZ4 frame decode,
        /// <see cref="ArrowStreamReader"/>, <see cref="GeospatialTransformingStream"/> constructor,
        /// and <see cref="ComplexTypeSerializingStream"/>.
        /// </summary>
        internal static int RunThriftCoreWarmup(byte[]? predecodedLz4Attachment)
        {
            try
            {
                byte[] lz4Payload = predecodedLz4Attachment ?? Convert.FromBase64String(MinimalLz4ArrowIpcBase64);

                // Isolated ephemeral pools: never share buffers with tenant DatabricksDatabase pools.
                RecyclableMemoryStreamManager memoryStreamManager = new RecyclableMemoryStreamManager();
                ArrayPool<byte> lz4BufferPool = ArrayPool<byte>.Create(maxArrayLength: 64 * 1024, maxArraysPerBucket: 1);

                ReadOnlyMemory<byte> ipcBytes = Lz4Utilities.DecompressLz4(
                    lz4Payload,
                    memoryStreamManager,
                    lz4BufferPool);

                using MemoryStream ipcStream = CreateReadOnlyMemoryStream(ipcBytes);
                using ArrowStreamReader arrowReader = new ArrowStreamReader(ipcStream, leaveOpen: true);

                // Read first batch directly so ArrowStreamReader + ArrowArrayFactory are warmed,
                // then pass through Thrift's stream wrappers (GeospatialTransformingStream ctor +
                // ComplexTypeSerializingStream).
                using RecordBatch? firstBatch = arrowReader.ReadNextRecordBatchAsync(CancellationToken.None)
                    .AsTask().GetAwaiter().GetResult();
                if (firstBatch == null)
                {
                    return 0;
                }

                using IArrowArrayStream singleBatchStream = new SingleBatchArrowStream(firstBatch.Schema, firstBatch);
                IArrowArrayStream reader = new GeospatialTransformingStream(
                    singleBatchStream,
                    enableGeospatialSupport: false,
                    enableComplexDatatypeSupport: false);
                reader = new ComplexTypeSerializingStream(reader);
                return DrainStream(reader);
            }
            catch
            {
                // Best-effort warm-up: never propagate exceptions from background work.
                return 0;
            }
        }

        /// <summary>
        /// Warms SEA-specific result-pipeline components (<see cref="ArrowTypeParser"/>,
        /// <see cref="ConcatenatedReadOnlyMemoryStream"/>, <see cref="NullColumnSerializingStream"/>,
        /// <see cref="IntervalSerializingStream"/>, and
        /// <see cref="GeospatialTransformingStream.CreateForStatementExecutionAsync"/>), plus the
        /// shared LZ4/Arrow/geospatial/complex pipeline when <paramref name="includeThriftCore"/> is true.
        /// </summary>
        internal static int RunSeaPipelineWarmup(byte[]? predecodedLz4Attachment, bool includeThriftCore)
        {
            try
            {
                IArrowType intType = ArrowTypeParser.MapToArrowType("INT", enableComplexDatatypeSupport: false);
                IArrowType longType = ArrowTypeParser.MapToArrowType("BIGINT", enableComplexDatatypeSupport: false);
                IArrowType stringType = ArrowTypeParser.MapToArrowType("STRING", enableComplexDatatypeSupport: false);
                IArrowType decimalType = ArrowTypeParser.MapToArrowType("DECIMAL(10,2)", enableComplexDatatypeSupport: false);

                Schema manifestSchema = new Schema(
                    new[]
                    {
                        new Field("i", intType, nullable: true, new Dictionary<string, string> { [ColumnMetadataHelper.ArrowMetadataKey] = "INT" }),
                        new Field("l", longType, nullable: true, new Dictionary<string, string> { [ColumnMetadataHelper.ArrowMetadataKey] = "BIGINT" }),
                        new Field("s", stringType, nullable: true, new Dictionary<string, string> { [ColumnMetadataHelper.ArrowMetadataKey] = "STRING" }),
                        new Field("d", decimalType, nullable: true, new Dictionary<string, string> { [ColumnMetadataHelper.ArrowMetadataKey] = "DECIMAL(10,2)" }),
                    },
                    metadata: null);

                byte[] lz4Payload = predecodedLz4Attachment ?? Convert.FromBase64String(MinimalLz4ArrowIpcBase64);

                // Isolated ephemeral pools: never share buffers with tenant DatabricksDatabase pools.
                RecyclableMemoryStreamManager memoryStreamManager = new RecyclableMemoryStreamManager();
                ArrayPool<byte> lz4BufferPool = ArrayPool<byte>.Create(maxArrayLength: 64 * 1024, maxArraysPerBucket: 1);

                ReadOnlyMemory<byte> ipcBytes = Lz4Utilities.DecompressLz4(
                    lz4Payload,
                    memoryStreamManager,
                    lz4BufferPool);

                using ConcatenatedReadOnlyMemoryStream concatStream =
                    new ConcatenatedReadOnlyMemoryStream(new[] { ipcBytes });

                using IArrowArrayStream inner = new WarmupArrowStream(concatStream, manifestSchema);
                IArrowArrayStream reader = new NullColumnSerializingStream(inner);
                reader = new IntervalSerializingStream(reader);
                reader = GeospatialTransformingStream.CreateForStatementExecutionAsync(
                    reader,
                    enableGeospatialSupport: false,
                    enableComplexDatatypeSupport: false,
                    CancellationToken.None).GetAwaiter().GetResult();
                if (includeThriftCore)
                {
                    reader = new ComplexTypeSerializingStream(reader);
                }
                return DrainStream(reader);
            }
            catch
            {
                // Best-effort warm-up: never propagate exceptions from background work.
                return 0;
            }
        }

        private static MemoryStream CreateReadOnlyMemoryStream(ReadOnlyMemory<byte> memory)
        {
            if (MemoryMarshal.TryGetArray(memory, out ArraySegment<byte> segment) && segment.Array != null)
            {
                return new MemoryStream(segment.Array, segment.Offset, segment.Count, writable: false);
            }

            return new MemoryStream(memory.ToArray(), writable: false);
        }

        private static int DrainStream(IArrowArrayStream reader)
        {
            int rowsRead = 0;
            using (reader)
            {
                _ = reader.Schema;
                while (true)
                {
                    using RecordBatch? batch = reader.ReadNextRecordBatchAsync(CancellationToken.None)
                        .AsTask().GetAwaiter().GetResult();
                    if (batch == null)
                    {
                        break;
                    }
                    rowsRead += batch.Length;
                }
            }

            return rowsRead;
        }

        /// <summary>
        /// Encapsulates the once-per-process latches and CPU-count gate so unit tests can
        /// instantiate isolated coordinators without mutating process-wide static state.
        /// </summary>
        internal sealed class WarmupCoordinator
        {
            private int _thriftCoreWarmedUp;
            private int _seaWarmedUp;
            private readonly Func<int> _getProcessorCount;
            private readonly Action _thriftWarmup;
            private readonly Func<byte[]?> _seaJsonWarmup;
            private readonly Action<byte[]?, bool> _seaPipelineWarmup;

            public WarmupCoordinator()
                : this(
                    () => Environment.ProcessorCount,
                    () => _ = RunThriftCoreWarmup(null),
                    RunSeaJsonWarmup,
                    (payload, includeThriftCore) => _ = RunSeaPipelineWarmup(payload, includeThriftCore))
            {
            }

            internal WarmupCoordinator(
                Func<int> getProcessorCount,
                Action thriftWarmup,
                Func<byte[]?> seaJsonWarmup,
                Action<byte[]?, bool> seaPipelineWarmup)
            {
                _getProcessorCount = getProcessorCount ?? throw new ArgumentNullException(nameof(getProcessorCount));
                _thriftWarmup = thriftWarmup ?? throw new ArgumentNullException(nameof(thriftWarmup));
                _seaJsonWarmup = seaJsonWarmup ?? throw new ArgumentNullException(nameof(seaJsonWarmup));
                _seaPipelineWarmup = seaPipelineWarmup ?? throw new ArgumentNullException(nameof(seaPipelineWarmup));
            }

            public bool TriggerThriftWarmup()
            {
                if (_getProcessorCount() <= MinProcessorCountExclusive)
                {
                    return false;
                }

                if (Interlocked.CompareExchange(ref _thriftCoreWarmedUp, 1, 0) != 0)
                {
                    return false;
                }

                ThreadPool.UnsafeQueueUserWorkItem(_ => ExecuteSafe(_thriftWarmup), null);
                return true;
            }

            public bool TriggerStatementExecutionWarmup()
            {
                if (_getProcessorCount() <= MinProcessorCountExclusive)
                {
                    return false;
                }

                if (Interlocked.CompareExchange(ref _seaWarmedUp, 1, 0) != 0)
                {
                    return false;
                }

                bool includeThriftCore = Interlocked.CompareExchange(ref _thriftCoreWarmedUp, 1, 0) == 0;
                ThreadPool.UnsafeQueueUserWorkItem(_ =>
                {
                    byte[]? attachment = null;
                    ExecuteSafe(() => attachment = _seaJsonWarmup());
                    ExecuteSafe(() => _seaPipelineWarmup(attachment, includeThriftCore));
                }, null);
                return true;
            }

            private static void ExecuteSafe(Action action)
            {
                try
                {
                    action();
                }
                catch
                {
                    // Best-effort warm-up: never let exceptions escape onto a ThreadPool thread.
                }
            }
        }

        private sealed class SingleBatchArrowStream : IArrowArrayStream
        {
            private RecordBatch? _batch;

            public Schema Schema { get; }

            public SingleBatchArrowStream(Schema schema, RecordBatch batch)
            {
                Schema = schema;
                _batch = batch;
            }

            public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default)
            {
                RecordBatch? batch = _batch;
                _batch = null;
                return new ValueTask<RecordBatch?>(batch);
            }

            public void Dispose()
            {
                _batch?.Dispose();
                _batch = null;
            }
        }

        private sealed class WarmupArrowStream : IArrowArrayStream
        {
            private readonly ArrowStreamReader _reader;

            public Schema Schema { get; }

            public WarmupArrowStream(Stream stream, Schema schema)
            {
                _reader = new ArrowStreamReader(stream, leaveOpen: true);
                Schema = schema;
            }

            public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default)
                => _reader.ReadNextRecordBatchAsync(cancellationToken);

            public void Dispose() => _reader.Dispose();
        }
    }
}
