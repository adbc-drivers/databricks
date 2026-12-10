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
    /// Performs a one-time, non-blocking background warm-up of process-wide execution and
    /// result-decoding metadata (JSON serializer metadata, LZ4 frame decoder, Arrow IPC reader,
    /// SQL type parser, and result stream wrappers) overlapped with the session-open network
    /// round trip. Uses only tiny in-memory payloads with no I/O, logging, or telemetry.
    /// </summary>
    internal static class ColdStartWarmup
    {
        private static readonly WarmupCoordinator s_processCoordinator = new WarmupCoordinator();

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

        /// <summary>
        /// Schedules the one-time shared result-pipeline warm-up (LZ4, Arrow IPC, type parser,
        /// and stream wrappers) on a background ThreadPool item without capturing caller ExecutionContext.
        /// </summary>
        internal static void TriggerSharedWarmup()
        {
            s_processCoordinator.TriggerSharedWarmup();
        }

        /// <summary>
        /// Schedules the one-time Statement Execution API warm-up (SEA JSON metadata plus the shared
        /// result pipeline) on a background ThreadPool item without capturing caller ExecutionContext.
        /// </summary>
        internal static void TriggerStatementExecutionWarmup()
        {
            s_processCoordinator.TriggerStatementExecutionWarmup();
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

        internal static int RunSharedWarmup(byte[]? predecodedLz4Attachment)
        {
            try
            {
                byte[] lz4Payload = predecodedLz4Attachment ?? Convert.FromBase64String(MinimalLz4ArrowIpcBase64);

                IArrowType intType = ArrowTypeParser.MapToArrowType("INT", enableComplexDatatypeSupport: false);
                IArrowType longType = ArrowTypeParser.MapToArrowType("BIGINT", enableComplexDatatypeSupport: false);
                IArrowType stringType = ArrowTypeParser.MapToArrowType("STRING", enableComplexDatatypeSupport: false);
                IArrowType decimalType = ArrowTypeParser.MapToArrowType("DECIMAL(10,2)", enableComplexDatatypeSupport: false);

                // Isolated ephemeral pools: never share buffers with tenant DatabricksDatabase pools.
                RecyclableMemoryStreamManager memoryStreamManager = new RecyclableMemoryStreamManager();
                ArrayPool<byte> lz4BufferPool = ArrayPool<byte>.Create(maxArrayLength: 64 * 1024, maxArraysPerBucket: 1);

                ReadOnlyMemory<byte> ipcBytes = Lz4Utilities.DecompressLz4(
                    lz4Payload,
                    memoryStreamManager,
                    lz4BufferPool);

                using ConcatenatedReadOnlyMemoryStream concatStream =
                    new ConcatenatedReadOnlyMemoryStream(new[] { ipcBytes });

                Schema manifestSchema = new Schema(
                    new[]
                    {
                        new Field("i", intType, nullable: true, new Dictionary<string, string> { [ColumnMetadataHelper.ArrowMetadataKey] = "INT" }),
                        new Field("l", longType, nullable: true, new Dictionary<string, string> { [ColumnMetadataHelper.ArrowMetadataKey] = "BIGINT" }),
                        new Field("s", stringType, nullable: true, new Dictionary<string, string> { [ColumnMetadataHelper.ArrowMetadataKey] = "STRING" }),
                        new Field("d", decimalType, nullable: true, new Dictionary<string, string> { [ColumnMetadataHelper.ArrowMetadataKey] = "DECIMAL(10,2)" }),
                    },
                    metadata: null);

                int rowsRead = 0;
                using IArrowArrayStream inner = new WarmupArrowStream(concatStream, manifestSchema);
                IArrowArrayStream reader = new NullColumnSerializingStream(inner);
                reader = new IntervalSerializingStream(reader);
                reader = GeospatialTransformingStream.CreateForStatementExecutionAsync(
                    reader,
                    enableGeospatialSupport: false,
                    enableComplexDatatypeSupport: false,
                    CancellationToken.None).GetAwaiter().GetResult();
                reader = new ComplexTypeSerializingStream(reader);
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
            catch
            {
                // Best-effort warm-up: never propagate exceptions from background work.
                return 0;
            }
        }

        /// <summary>
        /// Encapsulates the once-per-process latches so unit tests can instantiate isolated
        /// coordinators without mutating process-wide static state.
        /// </summary>
        internal sealed class WarmupCoordinator
        {
            private int _sharedWarmedUp;
            private int _seaWarmedUp;
            private readonly Func<byte[]?> _seaWarmup;
            private readonly Action<byte[]?> _sharedWarmup;

            public WarmupCoordinator()
                : this(RunSeaJsonWarmup, payload => _ = RunSharedWarmup(payload))
            {
            }

            internal WarmupCoordinator(Func<byte[]?> seaWarmup, Action<byte[]?> sharedWarmup)
            {
                _seaWarmup = seaWarmup ?? throw new ArgumentNullException(nameof(seaWarmup));
                _sharedWarmup = sharedWarmup ?? throw new ArgumentNullException(nameof(sharedWarmup));
            }

            public bool TriggerSharedWarmup(IReadOnlyDictionary<string, string>? properties = null)
            {
                if (properties != null && !IsWarmupEnabled(properties))
                {
                    return false;
                }

                if (Interlocked.CompareExchange(ref _sharedWarmedUp, 1, 0) != 0)
                {
                    return false;
                }

                ThreadPool.UnsafeQueueUserWorkItem(_ => ExecuteSafe(() => _sharedWarmup(null)), null);
                return true;
            }

            public bool TriggerStatementExecutionWarmup(IReadOnlyDictionary<string, string>? properties = null)
            {
                if (properties != null && !IsWarmupEnabled(properties))
                {
                    return false;
                }

                bool runSea = Interlocked.CompareExchange(ref _seaWarmedUp, 1, 0) == 0;
                bool runShared = Interlocked.CompareExchange(ref _sharedWarmedUp, 1, 0) == 0;
                if (!runSea && !runShared)
                {
                    return false;
                }

                ThreadPool.UnsafeQueueUserWorkItem(_ =>
                {
                    byte[]? attachment = null;
                    if (runSea)
                    {
                        ExecuteSafe(() => attachment = _seaWarmup());
                    }

                    if (runShared)
                    {
                        ExecuteSafe(() => _sharedWarmup(attachment));
                    }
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
