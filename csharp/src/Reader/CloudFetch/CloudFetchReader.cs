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
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using AdbcDrivers.Databricks.Telemetry.TagDefinitions;
using Apache.Arrow;
using Apache.Arrow.Adbc;
using Apache.Arrow.Adbc.Tracing;
using Apache.Arrow.Ipc;
using Apache.Hive.Service.Rpc.Thrift;

namespace AdbcDrivers.Databricks.Reader.CloudFetch
{
    /// <summary>
    /// Reader for CloudFetch results.
    /// Protocol-agnostic - works with both Thrift and REST implementations.
    /// Handles downloading and processing URL-based result sets.
    ///
    /// Note: This reader receives an ITracingStatement for tracing support.
    /// Works with both Thrift (IHiveServer2Statement) and REST (StatementExecutionStatement) protocols.
    /// All CloudFetch logic is handled through the downloadManager.
    /// </summary>
    internal sealed class CloudFetchReader : BaseDatabricksReader
    {
        private ICloudFetchDownloadManager? downloadManager;
        private ArrowStreamReader? currentReader;
        private IDownloadResult? currentDownloadResult;
        private readonly CancellationToken _connectionClosingToken;

        // Row count limiting supports two modes:
        // 1. Global limiting (SEA/REST): Uses manifest.TotalRowCount for total expected rows
        // 2. Per-chunk limiting (Thrift): Uses TSparkArrowResultLink.RowCount per chunk
        // When trimArrowBatchesToLimit=false (server default), the server may return more data
        // than the limit in the last batch but reports adjusted rowCount in metadata.
        private readonly long _totalExpectedRows;
        private readonly bool _failOnRowCountMismatch;
        private long _rowsRead;
        private long _currentChunkExpectedRows;
        private long _rowCountShortfall;
        private long _currentChunkRowsRead;

        // Telemetry tracking
        private long _totalBytesDownloaded = 0;
        private ChunkMetrics? _cachedChunkMetrics;

        /// <summary>
        /// Initializes a new instance of the <see cref="CloudFetchReader"/> class.
        /// Protocol-agnostic constructor.
        /// Works with both Thrift (IHiveServer2Statement) and REST (StatementExecutionStatement) protocols.
        /// </summary>
        /// <param name="statement">The tracing statement (both protocols implement ITracingStatement).</param>
        /// <param name="schema">The Arrow schema.</param>
        /// <param name="response">The query response (nullable for REST API, which doesn't use IResponse).</param>
        /// <param name="downloadManager">The download manager (already initialized and started).</param>
        /// <param name="totalExpectedRows">Total expected rows for global limiting (SEA). Pass 0 to use per-chunk limiting (Thrift).</param>
        /// <param name="failOnRowCountMismatch">Throw when files decode to fewer rows than declared, instead of only reporting it.</param>
        /// <param name="connectionClosingToken">A token cancelled when the connection closes.</param>
        public CloudFetchReader(
            ITracingStatement statement,
            Schema schema,
            IResponse? response,
            ICloudFetchDownloadManager downloadManager,
            long totalExpectedRows = 0,
            bool failOnRowCountMismatch = false,
            CancellationToken connectionClosingToken = default)
            : base(statement, schema, response, isLz4Compressed: false) // isLz4Compressed handled by download manager
        {
            this.downloadManager = downloadManager ?? throw new ArgumentNullException(nameof(downloadManager));
            if (totalExpectedRows < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(totalExpectedRows), totalExpectedRows, "Total expected rows cannot be negative.");
            }
            _totalExpectedRows = totalExpectedRows;
            _failOnRowCountMismatch = failOnRowCountMismatch;
            _connectionClosingToken = connectionClosingToken;
        }

        /// <summary>
        /// Reads the next record batch from the result set.
        /// </summary>
        /// <param name="cancellationToken">The cancellation token.</param>
        /// <returns>The next record batch, or null if there are no more batches.</returns>
        public override async ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default)
        {
            return await this.TraceActivityAsync(async _ =>
            {
                ThrowIfDisposed();

                while (true)
                {
                    // Check global row limit first (used by SEA with manifest.TotalRowCount)
                    if (_totalExpectedRows > 0 && _rowsRead >= _totalExpectedRows)
                    {
                        Activity.Current?.AddEvent("cloudfetch.global_row_limit_reached", [
                            new("total_expected_rows", _totalExpectedRows),
                            new("rows_read", _rowsRead)
                        ]);
                        CleanupCurrentReaderAndDownloadResult();
                        return null;
                    }

                    // Check per-chunk row limit (used by Thrift with TSparkArrowResultLink.RowCount)
                    if (_totalExpectedRows <= 0 && _currentChunkExpectedRows > 0 && _currentChunkRowsRead >= _currentChunkExpectedRows)
                    {
                        Activity.Current?.AddEvent("cloudfetch.chunk_row_limit_reached", [
                            new("chunk_expected_rows", _currentChunkExpectedRows),
                            new("chunk_rows_read", _currentChunkRowsRead)
                        ]);
                        // Move to next chunk
                        CleanupCurrentReaderAndDownloadResult();
                    }

                    // If we have a current reader, try to read the next batch
                    if (this.currentReader != null)
                    {
                        RecordBatch? next = await this.currentReader.ReadNextRecordBatchAsync(cancellationToken);
                        if (next != null)
                        {
                            // Apply row count limiting: trim the batch if it would exceed expected rows
                            next = ApplyRowCountLimit(next);
                            if (next != null)
                            {
                                return next;
                            }
                            // If next is null after limiting, we've reached the limit
                            continue;
                        }
                        else
                        {
                            // This file's Arrow stream ended. Thrift (per-file limiting): check it against its link RowCount.
                            // SEA (global limiting) doesn't track per-file rows, so it is checked once at "no more files" below.
                            if (_totalExpectedRows <= 0) RecordRowShortfall(_currentChunkExpectedRows, _currentChunkRowsRead);
                            // Clean up the current reader and download result
                            CleanupCurrentReaderAndDownloadResult();
                        }
                    }

                    // If we don't have a current reader, get the next downloaded file
                    if (this.downloadManager != null)
                    {
                        try
                        {
                            // Let connection close interrupt reader waits without cancelling downloader RPCs.
                            using var waitCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _connectionClosingToken);
                            // Get the next downloaded file
                            this.currentDownloadResult = await this.downloadManager.GetNextDownloadedFileAsync(waitCts.Token);
                            if (this.currentDownloadResult == null)
                            {
                                // A cancelled connection-close wait is not end-of-data.
                                ThrowIfConnectionClosed();
                                Activity.Current?.AddEvent("cloudfetch.reader_no_more_files", [
                                    new("rows_read_so_far", _rowsRead),
                                    new("total_expected_rows", _totalExpectedRows),
                                    new("current_chunk_rows_read", _currentChunkRowsRead)
                                ]);
                                // A cancelled read also ends here (null file); that is not lost rows.
                                if (_totalExpectedRows > 0 && !cancellationToken.IsCancellationRequested)
                                    RecordRowShortfall(_totalExpectedRows, _rowsRead);
                                // Snapshot metrics before disposing the download manager
                                _cachedChunkMetrics = this.downloadManager.GetChunkMetrics();
                                this.downloadManager.Dispose();
                                this.downloadManager = null;
                                // No more files
                                return null;
                            }

                            // Set up chunk-level row count tracking
                            _currentChunkExpectedRows = this.currentDownloadResult.RowCount;
                            _currentChunkRowsRead = 0;

                            Activity.Current?.AddEvent("cloudfetch.reader_waiting_for_download", [
                                new("chunk_index", this.currentDownloadResult.ChunkIndex),
                                new("chunk_row_count", this.currentDownloadResult.RowCount)
                            ]);

                            await Task.WhenAny(
                                this.currentDownloadResult.DownloadCompletedTask,
                                Task.Delay(Timeout.Infinite, waitCts.Token)).ConfigureAwait(false);
                            ThrowIfConnectionClosed();
                            await this.currentDownloadResult.DownloadCompletedTask;

                            // Track bytes downloaded for telemetry
                            _totalBytesDownloaded += this.currentDownloadResult.Size;

                            Activity.Current?.AddEvent("cloudfetch.reader_download_ready", [
                                new("chunk_index", this.currentDownloadResult.ChunkIndex),
                                new("chunk_bytes", this.currentDownloadResult.Size)
                            ]);

                            // Create a new reader for the downloaded file
                            try
                            {
                                this.currentReader = new ArrowStreamReader(this.currentDownloadResult.DataStream);
                                continue;
                            }
                            catch (Exception ex)
                            {
                                Activity.Current?.AddEvent("cloudfetch.arrow_reader_creation_error", [
                                    new("error_message", ex.Message),
                                    new("error_type", ex.GetType().Name)
                                ]);
                                this.currentDownloadResult.Dispose();
                                this.currentDownloadResult = null;
                                throw;
                            }
                        }
                        catch (Exception ex)
                        {
                            Activity.Current?.AddEvent("cloudfetch.get_next_file_error", [
                                new("error_message", ex.Message),
                                new("error_type", ex.GetType().Name)
                            ]);
                            throw;
                        }
                    }

                    // If we get here, there are no more files
                    return null;
                }
            });
        }

        /// <summary>
        /// Cleans up the current reader and download result, resetting chunk-level tracking.
        /// </summary>
        private void CleanupCurrentReaderAndDownloadResult()
        {
            if (this.currentReader != null)
            {
                this.currentReader.Dispose();
                this.currentReader = null;
            }
            if (this.currentDownloadResult != null)
            {
                this.currentDownloadResult.Dispose();
                this.currentDownloadResult = null;
            }
            _currentChunkExpectedRows = 0;
            _currentChunkRowsRead = 0;
        }

        /// <summary>
        /// Applies row count limiting to a record batch.
        /// Supports two modes:
        /// - Global limiting (SEA): Uses _totalExpectedRows from manifest.TotalRowCount
        /// - Per-chunk limiting (Thrift): Uses _currentChunkExpectedRows from TSparkArrowResultLink.RowCount
        /// </summary>
        private RecordBatch? ApplyRowCountLimit(RecordBatch batch)
        {
            // Mode 1: Global row limiting (SEA with manifest.TotalRowCount)
            if (_totalExpectedRows > 0)
            {
                long remainingRows = _totalExpectedRows - _rowsRead;

                if (batch.Length <= remainingRows)
                {
                    _rowsRead += batch.Length;
                    return batch;
                }

                if (remainingRows <= 0)
                {
                    return null;
                }

                Activity.Current?.AddEvent("cloudfetch.trimming_batch_global", [
                    new("original_length", batch.Length),
                    new("trimmed_length", remainingRows),
                    new("total_expected_rows", _totalExpectedRows),
                    new("rows_read_before", _rowsRead)
                ]);

                // Slice uses reference counting - dispose original to release its reference
                var globalTrimmedBatch = batch.Slice(0, (int)remainingRows);
                batch.Dispose();
                _rowsRead += globalTrimmedBatch.Length;
                return globalTrimmedBatch;
            }

            // Mode 2: Per-chunk row limiting (Thrift with TSparkArrowResultLink.RowCount)
            // If no row limit tracking for this chunk (0 means no limit set, negative is invalid/defensive)
            if (_currentChunkExpectedRows <= 0)
            {
                _currentChunkRowsRead += batch.Length;
                return batch;
            }

            long chunkRemainingRows = _currentChunkExpectedRows - _currentChunkRowsRead;

            // If we can return the full batch without exceeding the limit
            if (batch.Length <= chunkRemainingRows)
            {
                _currentChunkRowsRead += batch.Length;
                return batch;
            }

            // We need to trim the batch - it contains more rows than we should return
            if (chunkRemainingRows <= 0)
            {
                // We've already read all expected rows for this chunk
                return null;
            }

            Activity.Current?.AddEvent("cloudfetch.trimming_batch_chunk", [
                new("original_length", batch.Length),
                new("trimmed_length", chunkRemainingRows),
                new("chunk_expected_rows", _currentChunkExpectedRows),
                new("chunk_rows_read_before", _currentChunkRowsRead)
            ]);

            // Slice uses reference counting - dispose original to release its reference
            var chunkTrimmedBatch = batch.Slice(0, (int)chunkRemainingRows);
            batch.Dispose();
            _currentChunkRowsRead += chunkTrimmedBatch.Length;

            return chunkTrimmedBatch;
        }

        /// <summary>
        /// Gets the aggregated chunk metrics for this CloudFetch reader.
        /// Returns metrics from the download manager, which tracks all chunk downloads.
        /// </summary>
        /// <returns>A ChunkMetrics object containing aggregated metrics.</returns>
        public ChunkMetrics GetChunkMetrics()
        {
            // Use cached metrics if the download manager was already disposed after results were exhausted
            ChunkMetrics metrics = downloadManager != null
                ? downloadManager.GetChunkMetrics()
                : _cachedChunkMetrics ?? new ChunkMetrics();
            metrics.RowCountShortfall = _rowCountShortfall;
            return metrics;
        }

        // ES-2356918: rows the server declared but the decoded files did not deliver. Always recorded; fails the read
        // only when adbc.databricks.fail_on_row_count_mismatch is enabled.
        private void RecordRowShortfall(long expectedRows, long rowsRead)
        {
            if (rowsRead >= expectedRows) return;
            _rowCountShortfall += expectedRows - rowsRead;
            Activity.Current?.AddEvent("cloudfetch.row_count_shortfall", [
                new("expected_rows", expectedRows),
                new("rows_read", rowsRead)
            ]);
            if (_failOnRowCountMismatch)
            {
                throw new DatabricksException(
                    $"CloudFetch result has fewer rows than the server declared ({(_totalExpectedRows > 0 ? "in total" : "in one result file")}): " +
                    $"expected {expectedRows}, read {rowsRead}. " +
                    $"Set {DatabricksParameters.FailOnRowCountMismatch}=false to return the partial result instead.",
                    AdbcStatusCode.InvalidData);
            }
        }

        private void ThrowIfConnectionClosed()
        {
            if (_connectionClosingToken.IsCancellationRequested)
                throw new AdbcException("The connection was closed while results were being read.", AdbcStatusCode.InvalidState);
        }

        protected override void Dispose(bool disposing)
        {
            if (this.currentReader != null)
            {
                this.currentReader.Dispose();
                this.currentReader = null;
            }

            if (this.currentDownloadResult != null)
            {
                this.currentDownloadResult.Dispose();
                this.currentDownloadResult = null;
            }

            if (this.downloadManager != null)
            {
                this.downloadManager.Dispose();
                this.downloadManager = null;
            }

            // Add telemetry tags when reader completes
            Activity.Current?.SetTag(StatementExecutionEvent.ResultBytesDownloaded, _totalBytesDownloaded);

            base.Dispose(disposing);
        }
    }
}
