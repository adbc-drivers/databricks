/*
* Copyright (c) 2025 ADBC Drivers Contributors
*
* This file has been modified from its original version, which is
* under the Apache License:
*
* Licensed to the Apache Software Foundation (ASF) under one
* or more contributor license agreements.  See the NOTICE file
* distributed with this work for additional information
* regarding copyright ownership.  The ASF licenses this file
* to you under the Apache License, Version 2.0 (the
* "License"); you may not use this file except in compliance
* with the License.  You may obtain a copy of the License at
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
using System.Threading;
using System.Threading.Tasks;
using Apache.Arrow;
using Apache.Arrow.Adbc;
using AdbcDrivers.HiveServer2.Hive2;
using Apache.Arrow.Adbc.Tracing;
using Apache.Arrow.Ipc;
using Apache.Hive.Service.Rpc.Thrift;

namespace AdbcDrivers.Databricks.Reader
{
    internal sealed class DatabricksReader : BaseDatabricksReader
    {
        private readonly IHiveServer2Statement _statement;

        List<TSparkArrowBatch>? batches;
        int index;
        IArrowReader? reader;

        // Row count limiting: tracks the expected row count for the current batch from metadata.
        // When trimArrowBatchesToLimit=false (server default), the server may return more data
        // than the limit in the last batch but reports adjusted rowCount in metadata.
        private long _currentBatchExpectedRows;

        public DatabricksReader(IHiveServer2Statement statement, Schema schema, IResponse response, TFetchResultsResp? initialResults, bool isLz4Compressed)
            : base(statement, schema, response, isLz4Compressed) // IHiveServer2Statement implements IActivityTracer
        {
            _statement = statement;

            // If we have direct results, initialize the batches from them
            if (statement.TryGetDirectResults(this.response!, out TSparkDirectResults? directResults))
            {
                this.batches = directResults!.ResultSet.Results.ArrowBatches;
                this.hasNoMoreRows = !directResults.ResultSet.HasMoreRows;
            }
            else if (initialResults != null)
            {
                this.batches = initialResults.Results.ArrowBatches;
                this.hasNoMoreRows = !initialResults.HasMoreRows;
            }
        }

        public override async ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default)
        {
            return await this.TraceActivityAsync(async activity =>
            {
                ThrowIfDisposed();

                while (true)
                {
                    if (this.reader != null)
                    {
                        RecordBatch? next = await this.reader.ReadNextRecordBatchAsync(cancellationToken);
                        if (next != null)
                        {
                            // Apply row count limiting: trim the batch if actual data exceeds metadata row count
                            next = ApplyRowCountLimit(next, activity);
                            if (next != null)
                            {
                                activity?.AddEvent(SemanticConventions.Messaging.Batch.Response, [new(SemanticConventions.Db.Response.ReturnedRows, next.Length)]);
                                return next;
                            }
                            // If next is null after limiting, continue to next batch
                            continue;
                        }
                        this.reader = null;
                    }

                    if (this.batches != null && this.index < this.batches.Count)
                    {
                        ProcessFetchedBatches();
                        continue;
                    }

                    this.batches = null;
                    this.index = 0;

                    if (this.hasNoMoreRows)
                    {
                        activity?.AddEvent("databricks_reader.end_of_results");
                        return null;
                    }

                    // Fetch more results from server
                    activity?.AddEvent("databricks_reader.fetch_results_start", [
                        new("batch_size", _statement.BatchSize)
                    ]);

                    // TODO: use an expiring cancellationtoken
                    TFetchResultsReq request = new TFetchResultsReq(this.response!.OperationHandle!, TFetchOrientation.FETCH_NEXT, _statement.BatchSize);

                    // Set MaxBytes from DatabricksStatement
                    if (_statement is DatabricksStatement databricksStatement)
                    {
                        request.MaxBytes = databricksStatement.MaxBytesPerFetchRequest;
                    }

                    TFetchResultsResp response = await _statement.Connection.Client!.FetchResults(request, cancellationToken);

                    // Make sure we get the arrowBatches
                    this.batches = response.Results.ArrowBatches;
                    activity?.AddEvent("databricks_reader.fetch_results_completed", [
                        new("batch_count", this.batches.Count),
                        new("has_more_rows", response.HasMoreRows)
                    ]);

                    for (int i = 0; i < this.batches.Count; i++)
                    {
                        activity?.AddTag(SemanticConventions.Db.Response.ReturnedRows, this.batches[i].RowCount);
                    }

                    this.hasNoMoreRows = !response.HasMoreRows;
                }
            });
        }

        /// <summary>
        /// Applies row count limiting to a record batch.
        /// When the server returns more rows than the metadata reports (trimArrowBatchesToLimit=false),
        /// this method trims the batch to match the expected row count from metadata.
        /// </summary>
        private RecordBatch? ApplyRowCountLimit(RecordBatch batch, System.Diagnostics.Activity? activity)
        {
            // If no row limit tracking (0 means no limit set, negative is invalid/defensive),
            // or batch fits within expected count - return as-is
            if (_currentBatchExpectedRows <= 0 || batch.Length <= _currentBatchExpectedRows)
            {
                return batch;
            }

            // We need to trim the batch - actual data exceeds metadata row count
            activity?.AddEvent("databricks_reader.trimming_batch", [
                new("original_length", batch.Length),
                new("expected_rows", _currentBatchExpectedRows)
            ]);

            if (batch is PooledBufferRecordBatch pooledBatch)
            {
                try
                {
                    return pooledBatch.SliceWithOwnership(0, (int)_currentBatchExpectedRows);
                }
                catch
                {
                    pooledBatch.Dispose();
                    throw;
                }
            }

            // Non-pooled batch (uncompressed or >4MB GC-owned spill): ArrowBuffers reference a
            // GC-owned byte[] (_memoryOwner == null), so disposing the original wrapper is safe.
            RecordBatch trimmedBatch = batch.Slice(0, (int)_currentBatchExpectedRows);
            batch.Dispose();
            return trimmedBatch;
        }

        private void ProcessFetchedBatches()
        {
            this.TraceActivity(activity =>
            {
                var batch = this.batches![this.index];

                // Store the expected row count from metadata for row count limiting
                _currentBatchExpectedRows = batch.RowCount;

                // Ensure batch data exists
                if (batch.Batch == null || batch.Batch.Length == 0)
                {
                    activity?.AddEvent("databricks_reader.skip_empty_batch", [
                        new("batch_index", this.index)
                    ]);
                    this.index++;
                    return;
                }

                try
                {
                    int originalSize = batch.Batch.Length;

                    // If LZ4 compression is enabled, decompress directly into a pooled buffer and
                    // transfer ownership to the returned RecordBatch so no ToArray() copy is needed.
                    if (isLz4Compressed)
                    {
                        activity?.AddEvent("databricks_reader.decompress_start", [
                            new("batch_index", this.index),
                            new("compressed_size_bytes", originalSize),
                            new("row_count", batch.RowCount)
                        ]);

                        DatabricksConnection connection = (DatabricksConnection)_statement.Connection;
                        using (Lz4Utilities.PooledLz4Buffer decompressed = Lz4Utilities.DecompressLz4ToPooledBuffer(
                            batch.Batch,
                            connection.RecyclableMemoryStreamManager,
                            connection.Lz4BufferPool,
                            connection.Lz4BufferPool))
                        {
                            activity?.AddEvent("databricks_reader.decompress_completed", [
                                new("batch_index", this.index),
                                new("decompressed_size_bytes", decompressed.Length),
                                new("compression_ratio", (double)originalSize / decompressed.Length)
                            ]);

                            activity?.AddEvent("databricks_reader.deserialize_batch", [
                                new("batch_index", this.index),
                                new("data_size_bytes", decompressed.Length),
                                new("row_count", batch.RowCount)
                            ]);

                            RecordBatch? recordBatch = ArrowSerializationHelpers.DeserializeRecordBatch(this.schema, decompressed.Memory);
                            if (recordBatch != null && decompressed.HasPooledBuffer)
                            {
                                recordBatch = new PooledBufferRecordBatch(recordBatch, decompressed.Buffer!, connection.Lz4BufferPool);
                                decompressed.Detach();
                            }

                            this.reader = new SingleBatch(recordBatch);
                        }
                    }
                    else
                    {
                        ReadOnlyMemory<byte> dataToUse = new ReadOnlyMemory<byte>(batch.Batch);

                        activity?.AddEvent("databricks_reader.deserialize_batch", [
                            new("batch_index", this.index),
                            new("data_size_bytes", dataToUse.Length),
                            new("row_count", batch.RowCount)
                        ]);

                        this.reader = new SingleBatch(ArrowSerializationHelpers.DeserializeRecordBatch(this.schema, dataToUse));
                    }
                }
                catch (Exception ex)
                {
                    // Create concise error message based on exception type
                    string errorMessage = ex switch
                    {
                        _ when ex.GetType().Name.Contains("LZ4") => $"Batch {this.index}: LZ4 decompression failed - Data may be corrupted",
                        _ => $"Batch {this.index}: Processing failed - {ex.Message}" // Default case for any other exception
                    };

                    activity?.AddException(ex, [
                        new("batch_index", this.index),
                        new("is_lz4_compressed", isLz4Compressed)
                    ]);

                    throw new AdbcException(errorMessage, ex);
                }
                this.index++;
            }, activityName: nameof(DatabricksReader) + "." + nameof(ProcessFetchedBatches));
        }

        private bool _isClosed;

        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                if (this.reader is IDisposable disposableReader)
                {
                    disposableReader.Dispose();
                }
                this.reader = null;
            }
            base.Dispose(disposing);
        }

        /// <summary>
        /// Closes the Thrift operation.
        /// </summary>
        /// <returns>Returns true if the close operation completes successfully, false otherwise.</returns>
        /// <exception cref="HiveServer2Exception" />
        private async Task<bool> CloseOperationAsync()
        {
            try
            {
                if (!_isClosed && this.response != null)
                {
                    _ = await HiveServer2Reader.CloseOperationAsync(_statement, this.response);
                    return true;
                }
                return false;
            }
            finally
            {
                _isClosed = true;
            }
        }

        /// <summary>
        /// A <see cref="RecordBatch"/> that owns the rented <see cref="ArrayPool{Byte}"/> backing buffer
        /// referenced by its zero-copy deserialized Arrow arrays and returns it on <see cref="Dispose(bool)"/>.
        /// No finalizer is used so that callers or stream wrappers that drop the batch without disposing
        /// never trigger premature pool return while array slices remain reachable.
        /// </summary>
        private sealed class PooledBufferRecordBatch : RecordBatch
        {
            private byte[]? _buffer;
            private readonly ArrayPool<byte> _pool;

            public PooledBufferRecordBatch(RecordBatch source, byte[] buffer, ArrayPool<byte> pool)
                : base(source.Schema, source.Arrays, source.Length)
            {
                _buffer = buffer;
                _pool = pool;
            }

            private PooledBufferRecordBatch(Schema schema, IEnumerable<IArrowArray> arrays, int length, byte[] buffer, ArrayPool<byte> pool)
                : base(schema, arrays, length)
            {
                _buffer = buffer;
                _pool = pool;
            }

            public RecordBatch SliceWithOwnership(int offset, int length)
            {
                int clampedLength = Math.Min(Length - offset, length);
                if (offset == 0 && clampedLength == Length)
                {
                    return this;
                }

                int columnCount = ColumnCount;
                IArrowArray[] slicedArrays = columnCount == 0
                    ? System.Array.Empty<IArrowArray>()
                    : new IArrowArray[columnCount];

                for (int i = 0; i < columnCount; i++)
                {
                    slicedArrays[i] = ArrowArrayFactory.Slice(Column(i), offset, clampedLength);
                }

                byte[]? buffer = Interlocked.Exchange(ref _buffer, null);
                if (buffer == null)
                {
                    throw new ObjectDisposedException(nameof(PooledBufferRecordBatch));
                }

                try
                {
                    return new PooledBufferRecordBatch(Schema, slicedArrays, clampedLength, buffer, _pool);
                }
                catch
                {
                    _pool.Return(buffer, clearArray: false);
                    throw;
                }
            }

            protected override void Dispose(bool disposing)
            {
                if (disposing)
                {
                    try
                    {
                        base.Dispose(disposing);
                    }
                    finally
                    {
                        byte[]? buffer = Interlocked.Exchange(ref _buffer, null);
                        if (buffer != null)
                        {
                            _pool.Return(buffer, clearArray: false);
                        }
                    }
                }
                else
                {
                    base.Dispose(disposing);
                }
            }
        }

        sealed class SingleBatch : IArrowReader, IDisposable
        {
            private RecordBatch? _recordBatch;

            public SingleBatch(RecordBatch? recordBatch) => _recordBatch = recordBatch;

            public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default)
            {
                RecordBatch? result = _recordBatch;
                _recordBatch = null;
                return new ValueTask<RecordBatch?>(result);
            }

            public void Dispose()
            {
                RecordBatch? unconsumed = Interlocked.Exchange(ref _recordBatch, null);
                unconsumed?.Dispose();
            }
        }
    }
}
