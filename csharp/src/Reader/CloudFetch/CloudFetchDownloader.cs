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
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Net.Http;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using AdbcDrivers.Databricks.Reader.CloudFetch.StragglerDownload;
using Apache.Arrow.Adbc;
using Apache.Arrow.Adbc.Tracing;
using Microsoft.IO;

namespace AdbcDrivers.Databricks.Reader.CloudFetch
{
    /// <summary>
    /// Downloads files from URLs.
    /// Uses dependency injection to receive IActivityTracer for tracing support.
    /// </summary>
    internal sealed class CloudFetchDownloader : ICloudFetchDownloader
    {
        private const int CopyBufferSize = 81920;

        private readonly IActivityTracer _activityTracer;
        private readonly Channel<IDownloadResult> _downloadQueue;
        private readonly Channel<IDownloadResult> _resultQueue;
        private readonly ICloudFetchMemoryBufferManager _memoryManager;
        private readonly HttpClient _httpClient;
        private readonly ICloudFetchResultFetcher _resultFetcher;
        private readonly int _maxParallelDownloads;
        private readonly bool _isLz4Compressed;
        private readonly int _maxRetries;
        private readonly int _retryTimeoutSeconds;
        private readonly int _retryDelayMs;
        private readonly int _maxUrlRefreshAttempts;
        private readonly int _urlExpirationBufferSeconds;
        private readonly int _timeoutMinutes;
        private readonly SemaphoreSlim _downloadSemaphore;
        private readonly RecyclableMemoryStreamManager? _memoryStreamManager;
        private readonly ArrayPool<byte>? _lz4BufferPool;
        private Task? _downloadTask;
        private CancellationTokenSource? _cancellationTokenSource;
        private bool _isCompleted;
        private Exception? _error;
        private readonly object _errorLock = new object();
        private readonly StragglerDownloadDetector? _stragglerDetector;

        // Chunk metrics aggregation
        private int _totalChunksPresent = 0;
        private int _totalChunksIterated = 0;
        private long _initialChunkLatencyMs = -1;
        private long _slowestChunkLatencyMs = 0;
        private long _sumChunksDownloadTimeMs = 0;
        private readonly object _metricsLock = new object();

        /// <summary>
        /// Initializes a new instance of the <see cref="CloudFetchDownloader"/> class.
        /// </summary>
        /// <param name="activityTracer">The activity tracer for tracing support (dependency injection).</param>
        /// <param name="downloadQueue">The queue of downloads to process.</param>
        /// <param name="resultQueue">The queue to add completed downloads to.</param>
        /// <param name="memoryManager">The memory buffer manager.</param>
        /// <param name="httpClient">The HTTP client to use for downloads.</param>
        /// <param name="resultFetcher">The result fetcher that manages URLs.</param>
        /// <param name="config">The CloudFetch configuration.</param>
        public CloudFetchDownloader(
            IActivityTracer activityTracer,
            Channel<IDownloadResult> downloadQueue,
            Channel<IDownloadResult> resultQueue,
            ICloudFetchMemoryBufferManager memoryManager,
            HttpClient httpClient,
            ICloudFetchResultFetcher resultFetcher,
            CloudFetchConfiguration config)
        {
            _activityTracer = activityTracer ?? throw new ArgumentNullException(nameof(activityTracer));
            _downloadQueue = downloadQueue ?? throw new ArgumentNullException(nameof(downloadQueue));
            _resultQueue = resultQueue ?? throw new ArgumentNullException(nameof(resultQueue));
            _memoryManager = memoryManager ?? throw new ArgumentNullException(nameof(memoryManager));
            _httpClient = httpClient ?? throw new ArgumentNullException(nameof(httpClient));
            _resultFetcher = resultFetcher ?? throw new ArgumentNullException(nameof(resultFetcher));

            if (config == null) throw new ArgumentNullException(nameof(config));

            _maxParallelDownloads = config.ParallelDownloads;
            _isLz4Compressed = config.IsLz4Compressed;
            _maxRetries = config.MaxRetries;
            _retryTimeoutSeconds = config.RetryTimeoutSeconds;
            _retryDelayMs = config.RetryDelayMs;
            _maxUrlRefreshAttempts = config.MaxUrlRefreshAttempts;
            _urlExpirationBufferSeconds = config.UrlExpirationBufferSeconds;
            _timeoutMinutes = config.TimeoutMinutes;
            _memoryStreamManager = config.MemoryStreamManager;
            _lz4BufferPool = config.Lz4BufferPool;
            _downloadSemaphore = new SemaphoreSlim(_maxParallelDownloads, _maxParallelDownloads);
            _isCompleted = false;

            // Initialize straggler mitigation from config object
            var stragglerConfig = config.StragglerMitigationConfig ?? CloudFetchStragglerMitigationConfig.Disabled;
            if (stragglerConfig.Enabled)
            {
                _stragglerDetector = new StragglerDownloadDetector(stragglerConfig, _activityTracer);
            }
        }

        /// <summary>
        /// Initializes a new instance of the <see cref="CloudFetchDownloader"/> class for testing.
        /// </summary>
        /// <param name="activityTracer">The activity tracer for tracing support (dependency injection).</param>
        /// <param name="downloadQueue">The queue of downloads to process.</param>
        /// <param name="resultQueue">The queue to add completed downloads to.</param>
        /// <param name="memoryManager">The memory buffer manager.</param>
        /// <param name="httpClient">The HTTP client to use for downloads.</param>
        /// <param name="resultFetcher">The result fetcher that manages URLs.</param>
        /// <param name="maxParallelDownloads">Maximum parallel downloads.</param>
        /// <param name="isLz4Compressed">Whether results are LZ4 compressed.</param>
        /// <param name="maxRetries">Total number of attempts. 0 = no limit (use timeout only), positive = max total attempts.</param>
        /// <param name="retryTimeoutSeconds">Time budget for retries in seconds (optional, default 300).</param>
        /// <param name="retryDelayMs">Initial delay between retries in ms (optional, default 500).</param>
        /// <param name="stragglerConfig">Optional configuration for straggler mitigation (null = disabled).</param>
        internal CloudFetchDownloader(
            IActivityTracer activityTracer,
            Channel<IDownloadResult> downloadQueue,
            Channel<IDownloadResult> resultQueue,
            ICloudFetchMemoryBufferManager memoryManager,
            HttpClient httpClient,
            ICloudFetchResultFetcher resultFetcher,
            int maxParallelDownloads,
            bool isLz4Compressed,
            int maxRetries = CloudFetchConfiguration.DefaultMaxRetries,
            int retryTimeoutSeconds = CloudFetchConfiguration.DefaultRetryTimeoutSeconds,
            int retryDelayMs = CloudFetchConfiguration.DefaultRetryDelayMs,
            CloudFetchStragglerMitigationConfig? stragglerConfig = null)
        {
            _activityTracer = activityTracer ?? throw new ArgumentNullException(nameof(activityTracer));
            _downloadQueue = downloadQueue ?? throw new ArgumentNullException(nameof(downloadQueue));
            _resultQueue = resultQueue ?? throw new ArgumentNullException(nameof(resultQueue));
            _memoryManager = memoryManager ?? throw new ArgumentNullException(nameof(memoryManager));
            _httpClient = httpClient ?? throw new ArgumentNullException(nameof(httpClient));
            _resultFetcher = resultFetcher ?? throw new ArgumentNullException(nameof(resultFetcher));

            _maxParallelDownloads = maxParallelDownloads;
            _isLz4Compressed = isLz4Compressed;
            _maxRetries = maxRetries;
            _retryTimeoutSeconds = retryTimeoutSeconds;
            _retryDelayMs = retryDelayMs;
            _maxUrlRefreshAttempts = CloudFetchConfiguration.DefaultMaxUrlRefreshAttempts;
            _urlExpirationBufferSeconds = CloudFetchConfiguration.DefaultUrlExpirationBufferSeconds;
            _timeoutMinutes = CloudFetchConfiguration.DefaultTimeoutMinutes;
            _memoryStreamManager = null;
            _lz4BufferPool = null;
            _downloadSemaphore = new SemaphoreSlim(_maxParallelDownloads, _maxParallelDownloads);
            _isCompleted = false;

            // Initialize straggler mitigation from config object
            var config = stragglerConfig ?? CloudFetchStragglerMitigationConfig.Disabled;
            if (config.Enabled)
            {
                _stragglerDetector = new StragglerDownloadDetector(config, _activityTracer);
            }
        }

        /// <inheritdoc />
        public bool IsCompleted => _isCompleted;

        /// <inheritdoc />
        public bool HasError => _error != null;

        /// <inheritdoc />
        public Exception? Error => _error;

        /// <inheritdoc />
        public Task StartAsync(CancellationToken cancellationToken)
        {
            if (_downloadTask != null)
            {
                throw new InvalidOperationException("Downloader is already running.");
            }

            _cancellationTokenSource = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            _downloadTask = DownloadFilesAsync(_cancellationTokenSource.Token);
            _stragglerDetector?.StartMonitoring(cancellationToken);

            return Task.CompletedTask;
        }

        /// <inheritdoc />
        public async Task StopAsync()
        {
            if (_downloadTask == null)
            {
                return;
            }

            _cancellationTokenSource?.Cancel();

            if (_stragglerDetector != null)
            {
                await _stragglerDetector.StopMonitoring().ConfigureAwait(false);
            }

            try
            {
                await _downloadTask.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // Expected when cancellation is requested
            }
            catch (Exception ex)
            {
                Activity.Current?.AddEvent("cloudfetch.downloader_stop_error", [
                    new("error_message", ex.Message),
                    new("error_type", ex.GetType().Name)
                ]);
            }
            finally
            {
                _cancellationTokenSource?.Dispose();
                _cancellationTokenSource = null;
                _downloadTask = null;

                // Dispose the straggler detector after all download tasks have completed,
                // so in-flight SequentialDownloadPermits can safely release the semaphore.
                if (_stragglerDetector is IDisposable disposable)
                {
                    disposable.Dispose();
                }
            }
        }

        /// <inheritdoc />
        public async Task<IDownloadResult?> GetNextDownloadedFileAsync(CancellationToken cancellationToken)
        {
            try
            {
                // Check if there's an error before trying to take from the queue
                if (HasError)
                {
                    throw new AdbcException("Error in download process", _error ?? new Exception("Unknown error"));
                }

                // Try to take the next result from the queue asynchronously without blocking a ThreadPool thread
                IDownloadResult result = await _resultQueue.Reader.ReadAsync(cancellationToken).ConfigureAwait(false);

                Activity.Current?.AddEvent("cloudfetch.result_dequeued", [
                    new("chunk_index", result?.ChunkIndex ?? -1),
                    new("is_end_guard", result == EndOfResultsGuard.Instance)
                ]);

                // Check if this is the end of results guard
                if (result == EndOfResultsGuard.Instance)
                {
                    _isCompleted = true;
                    return null;
                }

                return result;
            }
            catch (OperationCanceledException)
            {
                // Cancellation was requested
                return null;
            }
            catch (ChannelClosedException)
            {
                // Queue is completed and empty; surface any download error that completed it
                if (HasError)
                {
                    throw new AdbcException("Error in download process", _error ?? new Exception("Unknown error"));
                }

                _isCompleted = true;
                return null;
            }
            catch (AdbcException)
            {
                // Re-throw AdbcExceptions (these are our own errors)
                throw;
            }
            catch (Exception ex)
            {
                // If there's an error, set the error state and propagate it
                SetError(ex);
                throw;
            }
        }

        private async Task DownloadFilesAsync(CancellationToken cancellationToken)
        {
            await _activityTracer.TraceActivityAsync(async activity =>
            {
                await Task.Yield();

                int totalFiles = 0;
                int successfulDownloads = 0;
                int failedDownloads = 0;
                long totalBytes = 0;
                var overallStopwatch = Stopwatch.StartNew();

                var downloadTasks = new ConcurrentDictionary<Task, IDownloadResult>();

                try
                {
                    // Process items from the download queue until it's completed
                    activity?.AddEvent("cloudfetch.download_loop_start", [
                        new("download_queue_count", GetQueueCount(_downloadQueue))
                    ]);

                    bool exitLoop = false;
                    while (!exitLoop && await _downloadQueue.Reader.WaitToReadAsync(cancellationToken).ConfigureAwait(false))
                    {
                        while (!exitLoop && _downloadQueue.Reader.TryRead(out IDownloadResult? downloadResult))
                        {
                            activity?.AddEvent("cloudfetch.download_item_dequeued", [
                                new("chunk_index", downloadResult?.ChunkIndex ?? -1),
                                new("is_end_guard", downloadResult == EndOfResultsGuard.Instance)
                            ]);

                            // Check if there's an error before processing more downloads
                            if (HasError)
                            {
                                activity?.AddEvent("cloudfetch.download_loop_error_break");
                                // Add the failed download result to the queue to signal the error
                                // This will be caught by GetNextDownloadedFileAsync
                                exitLoop = true;
                                break;
                            }

                            // Check if this is the end of results guard
                            if (downloadResult == EndOfResultsGuard.Instance)
                            {
                                activity?.AddEvent("cloudfetch.end_of_results_guard_received");
                                // Wait for all active downloads to complete, racing against cancellation so
                                // StopAsync/Dispose never blocks on a download that ignores its token.
                                if (downloadTasks.Count > 0)
                                {
                                    Task allDownloads = Task.WhenAll(downloadTasks.Keys);
                                    var cancelTcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                                    using (cancellationToken.Register(
                                        static state => ((TaskCompletionSource<bool>)state!).TrySetResult(true),
                                        cancelTcs))
                                    {
                                        Task finished = await Task.WhenAny(allDownloads, cancelTcs.Task).ConfigureAwait(false);
                                        if (finished == cancelTcs.Task)
                                        {
                                            _ = allDownloads.ContinueWith(static t => { _ = t.Exception; }, TaskScheduler.Default);
                                            cancellationToken.ThrowIfCancellationRequested();
                                        }
                                    }

                                    try
                                    {
                                        await allDownloads.ConfigureAwait(false);
                                    }
                                    catch (Exception ex)
                                    {
                                        activity?.AddException(ex, [new("error.context", "cloudfetch.wait_for_downloads")]);
                                        // Don't set error here, as individual download tasks will handle their own errors
                                    }
                                }

                                // Only add the guard if there's no error
                                if (!HasError)
                                {
                                    // Add the guard to the result queue to signal the end of results
                                    await _resultQueue.Writer.WriteAsync(EndOfResultsGuard.Instance, cancellationToken).ConfigureAwait(false);
                                    _isCompleted = true;
                                }
                                exitLoop = true;
                                break;
                            }

                            // This is a real file, count it
                            totalFiles++;
                            IncrementTotalChunksPresent();

                            // Check if the URL is expired or about to expire
                            if (downloadResult.IsExpiredOrExpiringSoon(_urlExpirationBufferSeconds))
                            {
                                activity?.AddEvent("cloudfetch.url_expired_refreshing", [
                                    new("chunk_index", downloadResult.ChunkIndex),
                                    new("start_row_offset", downloadResult.StartRowOffset)
                                ]);
                                // Get refreshed URLs starting from this offset
                                var refreshedResults = await _resultFetcher.RefreshUrlsAsync(downloadResult.StartRowOffset, cancellationToken).ConfigureAwait(false);
                                var refreshedResult = refreshedResults.FirstOrDefault(r => r.StartRowOffset == downloadResult.StartRowOffset);
                                if (refreshedResult != null)
                                {
                                    // Update the download result with the refreshed URL
                                    downloadResult.UpdateWithRefreshedUrl(refreshedResult.FileUrl, refreshedResult.ExpirationTime, refreshedResult.HttpHeaders);
                                    activity?.AddEvent("cloudfetch.url_refreshed_before_download", [
                                        new("offset", refreshedResult.StartRowOffset)
                                    ]);
                                }
                            }

                            // Acquire a download slot.
                            //
                            // Issue #483: time the semaphore wait so the
                            // cloudfetch.download_slot_acquired event below can
                            // surface "the call blocked waiting for another
                            // download to finish" vs "acquired immediately."
                            // Without this tag, slot contention is invisible in
                            // traces — under high parallelism this is exactly
                            // the diagnostic operators need ("downloads are slow
                            // because they're queued").
                            var slotWaitStopwatch = Stopwatch.StartNew();
                            // Snapshot the queue depth at the moment of acquisition
                            // (pending items still sitting in the download queue).
                            // It's free to compute and gives the event a second
                            // contention signal alongside wait_duration_ms.
                            int queueDepthAtAcquisition = GetQueueCount(_downloadQueue);
                            await _downloadSemaphore.WaitAsync(cancellationToken).ConfigureAwait(false);
                            slotWaitStopwatch.Stop();

                            // Acquire memory for this download (FIFO - acquired in sequential loop)
                            long size = downloadResult.Size;
                            await _memoryManager.AcquireMemoryAsync(size, cancellationToken).ConfigureAwait(false);

                            // Acquire sequential permit if in fallback mode (serialization)
                            SequentialDownloadPermit? sequentialPermit = null;
                            if (_stragglerDetector != null)
                            {
                                sequentialPermit = await _stragglerDetector.AcquireSequentialPermitIfNeeded(cancellationToken, activity)
                                    .ConfigureAwait(false);
                            }

                            activity?.AddEvent("cloudfetch.download_slot_acquired", [
                                new("chunk_index", downloadResult.ChunkIndex),
                                new("is_sequential_mode", sequentialPermit != null && sequentialPermit != SequentialDownloadPermit.NoOp),
                                // Long, milliseconds — matches the existing convention used by
                                // cleanup_duration_ms / duration_ms on other CloudFetch events
                                // (see StragglerDownloadDetector).
                                new("wait_duration_ms", slotWaitStopwatch.ElapsedMilliseconds),
                                new("queue_depth", queueDepthAtAcquisition)
                            ]);

                            Task downloadTask;
                            try
                            {
                                cancellationToken.ThrowIfCancellationRequested();

                                // Start the download task
                                downloadTask = DownloadFileAsync(downloadResult, cancellationToken)
                                    .ContinueWith(t =>
                                    {
                                        // Release in reverse order (LIFO)
                                        sequentialPermit?.Dispose();
                                        _downloadSemaphore.Release();

                                    // Remove the task from the dictionary
                                    downloadTasks.TryRemove(t, out _);

                                    // Handle any exceptions (ignore faults caused by shutdown cancellation)
                                    if (t.IsFaulted && !cancellationToken.IsCancellationRequested)
                                    {
                                        Exception ex = t.Exception?.InnerException ?? new Exception("Unknown error");
                                        string sanitizedUrl = SanitizeUrl(downloadResult.FileUrl);
                                        activity?.AddException(ex, [
                                            new("error.context", "cloudfetch.download_failed"),
                                            new("offset", downloadResult.StartRowOffset),
                                            new("sanitized_url", sanitizedUrl)
                                        ]);

                                        // Set the download as failed
                                        downloadResult.SetFailed(ex);
                                        failedDownloads++;

                                        // Set the error state to stop the download process
                                        SetError(ex, activity);
                                    }
                                    else if (t.IsFaulted)
                                    {
                                        // Observe fault on cancellation path so it does not surface as unobserved
                                        _ = t.Exception;
                                    }
                                    else if (t.IsCanceled)
                                    {
                                        // DownloadFileAsync unwound via OperationCanceledException before calling
                                        // SetCompleted or releasing its memory permit.
                                        _memoryManager.ReleaseMemory(size);
                                    }
                                    else
                                    {
                                        successfulDownloads++;
                                        totalBytes += downloadResult.Size;
                                    }
                                });

                                // Add the task to the dictionary
                                downloadTasks[downloadTask] = downloadResult;
                            }
                            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                            {
                                sequentialPermit?.Dispose();
                                _downloadSemaphore.Release();
                                _memoryManager.ReleaseMemory(size);
                                throw;
                            }
                            catch (Exception ex)
                            {
                                // If task creation fails, release all acquired resources to prevent leak
                                sequentialPermit?.Dispose();
                                _downloadSemaphore.Release();
                                _memoryManager.ReleaseMemory(size);
                                SetError(ex, activity);
                                exitLoop = true;
                                break;
                            }

                            // Add the result to the result queue here to preserve the download sequence.
                            try
                            {
                                await _resultQueue.Writer.WriteAsync(downloadResult, cancellationToken).ConfigureAwait(false);
                            }
                            catch
                            {
                                // Download was started but never entered _resultQueue, so Dispose() won't drain it.
                                // Clean it up asynchronously once its download settles without blocking StopAsync/Dispose.
                                _ = downloadTask.ContinueWith(
                                    static (_, state) => ((IDownloadResult)state!).Dispose(),
                                    downloadResult,
                                    CancellationToken.None,
                                    TaskContinuationOptions.ExecuteSynchronously,
                                    TaskScheduler.Default);
                                throw;
                            }

                            activity?.AddEvent("cloudfetch.result_enqueued", [
                                new("chunk_index", downloadResult.ChunkIndex),
                                new("result_queue_count", GetQueueCount(_resultQueue))
                            ]);

                            // If there's an error, stop processing more downloads
                            if (HasError)
                            {
                                exitLoop = true;
                                break;
                            }
                        }
                    }
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    // Expected when cancellation is requested
                    activity?.AddEvent("cloudfetch.download_cancelled");
                }
                catch (Exception ex)
                {
                    activity?.AddException(ex, [new("error.context", "cloudfetch.download_loop")]);
                    SetError(ex, activity);
                }
                finally
                {
                    overallStopwatch.Stop();

                    activity?.AddEvent("cloudfetch.download_summary", [
                        new("total_files", totalFiles),
                        new("successful_downloads", successfulDownloads),
                        new("failed_downloads", failedDownloads),
                        new("total_bytes", totalBytes),
                        new("total_mb", totalBytes / 1024.0 / 1024.0),
                        new("total_time_ms", overallStopwatch.ElapsedMilliseconds),
                        new("total_time_sec", overallStopwatch.ElapsedMilliseconds / 1000.0)
                    ]);

                    // Always mark the result queue as complete when the download
                    // loop exits. Without this, a subsequent ReadAsync() call would
                    // wait forever on an empty, non-completed queue if the caller
                    // retries after an exception (e.g. a fetcher error that the
                    // downloader doesn't know about).
                    if (HasError)
                    {
                        CompleteWithError(activity);
                    }
                    else
                    {
                        _isCompleted = true;
                        _resultQueue.Writer.TryComplete();
                    }
                }
            });
        }

        internal async Task DownloadFileAsync(IDownloadResult downloadResult, CancellationToken cancellationToken)
        {
            await _activityTracer.TraceActivityAsync(async activity =>
            {
                string url = downloadResult.FileUrl;
                string sanitizedUrl = SanitizeUrl(downloadResult.FileUrl);
                byte[]? fileData = null;
                // Use connection resources when provided, otherwise create a fallback manager.
                var memoryStreamManager = _isLz4Compressed ? _memoryStreamManager ?? new RecyclableMemoryStreamManager() : null;
                RecyclableMemoryStream? compressedData = null;
                bool downloaded = false;

                try
                {
                    // Use the size directly from the download result
                    long size = downloadResult.Size;

                    // Add tags to the Activity for filtering/searching
                    activity?.SetTag("cloudfetch.offset", downloadResult.StartRowOffset);
                    activity?.SetTag("cloudfetch.sanitized_url", sanitizedUrl);
                    activity?.SetTag("cloudfetch.expected_size_bytes", size);

                    // Create a stopwatch to track download time
                    var stopwatch = Stopwatch.StartNew();

                    // Log download start
                    activity?.AddEvent("cloudfetch.download_start", [
                    new("offset", downloadResult.StartRowOffset),
                        new("sanitized_url", sanitizedUrl),
                        new("expected_size_bytes", size),
                        new("expected_size_kb", size / 1024.0)
                ]);

                    long fileOffset = downloadResult.StartRowOffset;
                    CancellationToken effectiveToken = _stragglerDetector?.RegisterDownload(fileOffset, size, cancellationToken, activity)
                                                       ?? cancellationToken;

                    // Retry logic with time-budget approach and exponential backoff with jitter.
                    // Same pattern as RetryHttpHandler: tracks cumulative backoff sleep time against
                    // the budget. This gives transient issues (firewall, proxy 502, connection drops)
                    // enough time to resolve.
                    int currentBackoffMs = (int)Math.Min(Math.Max(0L, (long)_retryDelayMs), 32_000L);
                    long retryTimeoutMs = Math.Min((long)_retryTimeoutSeconds, int.MaxValue / 1000L) * 1000L;
                    long totalRetryWaitMs = 0;
                    int attemptCount = 0;
                    Exception? lastException = null;

                    while (!cancellationToken.IsCancellationRequested)
                    {
                        // Check max retry count before each attempt (0 = no limit, >0 = total attempts)
                        if (_maxRetries > 0 && attemptCount >= _maxRetries)
                        {
                            activity?.AddEvent("cloudfetch.download_max_retries_exceeded", [
                                new("offset", downloadResult.StartRowOffset),
                                new("sanitized_url", sanitizedUrl),
                                new("total_attempts", attemptCount),
                                new("max_retries", _maxRetries)
                            ]);
                            break;
                        }

                        attemptCount++;
                        try
                        {
                            // Create HTTP request with optional custom headers
                            using var request = new HttpRequestMessage(HttpMethod.Get, url);

                            // Add custom headers if provided
                            if (downloadResult.HttpHeaders != null)
                            {
                                foreach (var header in downloadResult.HttpHeaders)
                                {
                                    request.Headers.TryAddWithoutValidation(header.Key, header.Value);
                                }
                            }

                            // Download the file directly
                            using HttpResponseMessage response = await _httpClient.SendAsync(
                                request,
                                HttpCompletionOption.ResponseHeadersRead,
                                effectiveToken).ConfigureAwait(false);

                            // Issue #480: stamp the OTel HTTP semantic attribute
                            // http.response.status_code on the DownloadFile span
                            // so 200 / 403 (expired URL) / 503 (throttle) /
                            // other-server-error traces are distinguishable.
                            // Set unconditionally — both success and error
                            // responses (after retries) should carry the last
                            // observed status code. The exception path (no
                            // response received) intentionally leaves the tag
                            // absent; the span's exception event already
                            // captures the failure mode.
                            activity?.SetTag("http.response.status_code", (int)response.StatusCode);

                            // Check if the response indicates an expired URL (typically 403 or 401)
                            if (response.StatusCode == System.Net.HttpStatusCode.Forbidden ||
                                response.StatusCode == System.Net.HttpStatusCode.Unauthorized)
                            {
                                // If we've already tried refreshing too many times, fail
                                if (downloadResult.RefreshAttempts >= _maxUrlRefreshAttempts)
                                {
                                    throw new InvalidOperationException($"Failed to download file after {downloadResult.RefreshAttempts} URL refresh attempts.");
                                }

                                // Try to refresh the URL
                                var refreshedResults = await _resultFetcher.RefreshUrlsAsync(downloadResult.StartRowOffset, cancellationToken);
                                var refreshedResult = refreshedResults.FirstOrDefault(r => r.StartRowOffset == downloadResult.StartRowOffset);
                                if (refreshedResult != null)
                                {
                                    // Update the download result with the refreshed URL
                                    downloadResult.UpdateWithRefreshedUrl(refreshedResult.FileUrl, refreshedResult.ExpirationTime, refreshedResult.HttpHeaders);
                                    url = refreshedResult.FileUrl;
                                    sanitizedUrl = SanitizeUrl(url);

                                    activity?.AddEvent("cloudfetch.url_refreshed_after_auth_error", [
                                        new("offset", refreshedResult.StartRowOffset),
                                        new("sanitized_url", sanitizedUrl)
                                    ]);

                                    // Continue to the next retry attempt with the refreshed URL
                                    continue;
                                }
                                else
                                {
                                    // If refresh failed, throw an exception
                                    throw new InvalidOperationException("Failed to refresh expired URL.");
                                }
                            }

                            response.EnsureSuccessStatusCode();

                            // Log the download size from response headers
                            long? contentLength = response.Content.Headers.ContentLength;
                            if (contentLength.HasValue && contentLength.Value > 0)
                            {
                                activity?.AddEvent("cloudfetch.content_length", [
                                    new("offset", downloadResult.StartRowOffset),
                                    new("sanitized_url", sanitizedUrl),
                                    new("content_length_bytes", contentLength.Value),
                                    new("content_length_mb", contentLength.Value / 1024.0 / 1024.0)
                                ]);
                            }
                            else
                            {
                                activity?.AddEvent("cloudfetch.content_length_missing", [
                                    new("offset", downloadResult.StartRowOffset),
                                    new("sanitized_url", sanitizedUrl)
                                ]);
                            }

                            // Read the file data with an explicit timeout.
                            // ReadAsByteArrayAsync() on net472 has no CancellationToken overload,
                            // and HttpClient.Timeout does not protect body reads when
                            // HttpCompletionOption.ResponseHeadersRead is used — SendAsync returns
                            // after headers, and the subsequent body read is a separate call on
                            // HttpContent with no timeout coverage.
                            // Using CopyToAsync with an explicit token ensures dead TCP connections
                            // are detected on every 81920-byte chunk read.
                            // When straggler detection is enabled, link from effectiveToken so both
                            // the straggler deadline and the body timeout are respected.
                            CancellationToken baseToken = _stragglerDetector != null ? effectiveToken : cancellationToken;
                            using (var bodyTimeoutCts = CancellationTokenSource.CreateLinkedTokenSource(baseToken))
                            {
                                bodyTimeoutCts.CancelAfter(TimeSpan.FromMinutes(_timeoutMinutes));
                                using (var contentStream = await response.Content.ReadAsStreamAsync().ConfigureAwait(false))
                                {
                                    if (_isLz4Compressed)
                                    {
                                        downloaded = false;
                                        compressedData = memoryStreamManager!.GetStream();
#if NET8_0_OR_GREATER
                                        int bytesRead;
                                        while ((bytesRead = await contentStream.ReadAsync(compressedData.GetMemory(), bodyTimeoutCts.Token).ConfigureAwait(false)) != 0)
                                        {
                                            compressedData.Advance(bytesRead);
                                        }
#else
                                        await contentStream.CopyToAsync(compressedData, CopyBufferSize, bodyTimeoutCts.Token).ConfigureAwait(false);
#endif
                                        compressedData.Position = 0;
                                    }
                                    else
                                    {
                                        fileData = await ReadResponseBodyAsync(contentStream, contentLength, bodyTimeoutCts.Token).ConfigureAwait(false);
                                    }
                                    downloaded = true;
                                }
                            }
                            break; // Success, exit retry loop
                        }
                        catch (OperationCanceledException) when (
                            effectiveToken.IsCancellationRequested
                            && !cancellationToken.IsCancellationRequested)
                        {
                            if (downloaded)
                            {
                                activity?.AddEvent("cloudfetch.straggler_cancelled_but_completed", [
                                    new("offset", downloadResult.StartRowOffset),
                                    new("sanitized_url", sanitizedUrl),
                                    new("file_size_mb", size / 1024.0 / 1024.0)
                                ]);
                                break;
                            }

                            compressedData?.Dispose();
                            compressedData = null;

                            activity?.AddEvent("cloudfetch.straggler_cancelled", [
                                new("offset", downloadResult.StartRowOffset),
                                new("sanitized_url", sanitizedUrl),
                                new("file_size_mb", size / 1024.0 / 1024.0),
                                new("elapsed_seconds", stopwatch.ElapsedMilliseconds / 1000.0),
                                new("attempt", attemptCount),
                                new("max_retries", _maxRetries)
                            ]);

                            _stragglerDetector?.MarkCancelledAsStraggler(fileOffset, activity);
                            effectiveToken = _stragglerDetector?.RegisterDownload(fileOffset, size, cancellationToken, activity)
                                           ?? cancellationToken;

                            // Exponential backoff with jitter (80-120% of base)
                            int waitMs = (int)Math.Max(100, currentBackoffMs * (0.8 + new Random().NextDouble() * 0.4));

                            // Check if we would exceed the time budget
                            if (retryTimeoutMs > 0 && totalRetryWaitMs + waitMs > retryTimeoutMs)
                            {
                                activity?.AddEvent("cloudfetch.straggler_retry_timeout_exceeded", [
                                    new("offset", downloadResult.StartRowOffset),
                                    new("sanitized_url", sanitizedUrl),
                                    new("total_attempts", attemptCount),
                                    new("total_retry_wait_ms", totalRetryWaitMs)
                                ]);
                                lastException = new OperationCanceledException(
                                    $"Straggler retry budget exhausted at offset {downloadResult.StartRowOffset} after {attemptCount} cancellation(s).");
                                break;
                            }

                            totalRetryWaitMs += waitMs;
                            await Task.Delay(waitMs, cancellationToken).ConfigureAwait(false);
                            currentBackoffMs = (int)Math.Min((long)currentBackoffMs * 2L, 32_000L);
                        }
                        catch (ObjectDisposedException ex)
                        {
                            // The connection was closed and disposed the HttpClient; retrying can't succeed.
                            lastException = ex;
                            break;
                        }
                        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
                        {
                            if (compressedData != null)
                            {
                                downloaded = false;
                                compressedData.Dispose();
                                compressedData = null;
                            }
                            lastException = ex;

                            // Exponential backoff with jitter (80-120% of base)
                            int waitMs = (int)Math.Max(100, currentBackoffMs * (0.8 + new Random().NextDouble() * 0.4));

                            // Check if we would exceed the time budget
                            if (retryTimeoutMs > 0 && totalRetryWaitMs + waitMs > retryTimeoutMs)
                            {
                                activity?.AddEvent("cloudfetch.download_retry_timeout_exceeded", [
                                    new("offset", downloadResult.StartRowOffset),
                                    new("sanitized_url", sanitizedUrl),
                                    new("total_attempts", attemptCount),
                                    new("total_retry_wait_ms", totalRetryWaitMs),
                                    new("retry_timeout_seconds", _retryTimeoutSeconds),
                                    new("last_error", ex.GetType().Name)
                                ]);
                                break;
                            }

                            totalRetryWaitMs += waitMs;

                            activity?.AddEvent("cloudfetch.download_retry", [
                                new("offset", downloadResult.StartRowOffset),
                                new("sanitized_url", sanitizedUrl),
                                new("attempt", attemptCount),
                                new("total_retry_wait_ms", totalRetryWaitMs),
                                new("retry_timeout_seconds", _retryTimeoutSeconds),
                                new("error_type", ex.GetType().Name),
                                new("backoff_ms", waitMs)
                            ]);

                            await Task.Delay(waitMs, cancellationToken).ConfigureAwait(false);
                            currentBackoffMs = (int)Math.Min((long)currentBackoffMs * 2L, 32_000L);
                        }
                    }

                    if (!downloaded)
                    {
                        stopwatch.Stop();
                        activity?.AddEvent("cloudfetch.download_failed_all_retries", [
                            new("offset", downloadResult.StartRowOffset),
                            new("sanitized_url", sanitizedUrl),
                            new("total_attempts", attemptCount),
                            new("total_retry_wait_ms", totalRetryWaitMs),
                            new("elapsed_time_ms", stopwatch.ElapsedMilliseconds)
                        ]);

                        // Release the memory we acquired
                        _memoryManager.ReleaseMemory(size);
                        string retryLimits = _maxRetries > 0
                            ? $"max_retries: {_maxRetries}, timeout: {_retryTimeoutSeconds}s"
                            : $"timeout: {_retryTimeoutSeconds}s";
                        throw new InvalidOperationException(
                            $"Failed to download file from {sanitizedUrl} after {attemptCount} attempts over {stopwatch.Elapsed.TotalSeconds:F1}s ({retryLimits}). Last error: {lastException?.GetType().Name ?? "unknown"}");
                    }

                    // Process the downloaded file data
                    Stream dataStream;
                    long actualSize = compressedData?.Length ?? fileData!.Length;

                    // If the data is LZ4 compressed, decompress it
                    if (_isLz4Compressed)
                    {
                        try
                        {
                            var decompressStopwatch = Stopwatch.StartNew();

                            // Use shared Lz4Utilities for decompression with both RecyclableMemoryStream and ArrayPool
                            // The returned stream must be disposed by Arrow after reading
                            // Protocol-agnostic: use resources from config (populated by caller from connection)
                            var lz4BufferPool = _lz4BufferPool ?? ArrayPool<byte>.Shared;
                            dataStream = await Lz4Utilities.DecompressLz4Async(
                                compressedData!,
                                memoryStreamManager!,
                                lz4BufferPool,
                                cancellationToken).ConfigureAwait(false);

                            decompressStopwatch.Stop();

                            // Calculate throughput metrics
                            double compressionRatio = (double)dataStream.Length / actualSize;

                            activity?.AddEvent("cloudfetch.decompression_complete", [
                                new("offset", downloadResult.StartRowOffset),
                                new("sanitized_url", sanitizedUrl),
                                new("decompression_time_ms", decompressStopwatch.ElapsedMilliseconds),
                                new("compressed_size_bytes", actualSize),
                                new("compressed_size_kb", actualSize / 1024.0),
                                new("decompressed_size_bytes", dataStream.Length),
                                new("decompressed_size_kb", dataStream.Length / 1024.0),
                                new("compression_ratio", compressionRatio)
                            ]);

                            actualSize = dataStream.Length;
                        }
                        catch (Exception ex)
                        {
                            stopwatch.Stop();
                            activity?.AddException(ex, [
                                new("error.context", "cloudfetch.decompression"),
                                new("offset", downloadResult.StartRowOffset),
                                new("sanitized_url", sanitizedUrl),
                                new("elapsed_time_ms", stopwatch.ElapsedMilliseconds)
                            ]);

                            // Release the memory we acquired
                            _memoryManager.ReleaseMemory(size);
                            throw new InvalidOperationException($"Error decompressing data: {ex.Message}", ex);
                        }
                    }
                    else
                    {
                        dataStream = new MemoryStream(fileData!);
                    }

                    // Stop the stopwatch and log download completion
                    stopwatch.Stop();
                    long downloadTimeMs = stopwatch.ElapsedMilliseconds;
                    double throughputMBps = (actualSize / 1024.0 / 1024.0) / (downloadTimeMs / 1000.0);
                    activity?.AddEvent("cloudfetch.download_complete", [
                        new("offset", downloadResult.StartRowOffset),
                        new("sanitized_url", sanitizedUrl),
                        new("actual_size_bytes", actualSize),
                        new("actual_size_kb", actualSize / 1024.0),
                        new("latency_ms", downloadTimeMs),
                        new("throughput_mbps", throughputMBps)
                    ]);

                    // Record chunk metrics
                    RecordChunkMetrics(downloadTimeMs);

                    // Set the download as completed with the original size
                    downloadResult.SetCompleted(dataStream, size);
                    _stragglerDetector?.MarkCompleted(fileOffset, activity);
                }
                finally
                {
                    compressedData?.Dispose();
                }
            }, activityName: "DownloadFile");
        }

        /// <summary>
        /// Reads an HTTP response body into a byte array.
        /// <para>
        /// When the body length is known up front (CloudFetch presigned-URL responses always
        /// include <c>Content-Length</c>), the body is read into a single exactly-sized buffer.
        /// This avoids the previous <see cref="MemoryStream"/>-plus-<see cref="MemoryStream.ToArray"/>
        /// pattern, which allocated and copied the entire payload twice — once into the stream's
        /// internal (possibly over-sized) buffer and again into the array returned by <c>ToArray()</c>.
        /// </para>
        /// <para>
        /// Falls back to a growable <see cref="MemoryStream"/> when the length is unknown, and also
        /// handles the abnormal cases where the server sends fewer or more bytes than declared, so the
        /// returned array always contains exactly the bytes received (matching the prior behavior).
        /// </para>
        /// </summary>
        internal static async Task<byte[]> ReadResponseBodyAsync(
            Stream contentStream,
            long? contentLength,
            CancellationToken cancellationToken)
        {
            if (contentLength.HasValue && contentLength.Value > 0 && contentLength.Value <= int.MaxValue)
            {
                int length = (int)contentLength.Value;
                byte[] buffer = new byte[length];
                int offset = 0;
                int read;
                while (offset < length &&
                       (read = await contentStream.ReadAsync(buffer, offset, length - offset, cancellationToken).ConfigureAwait(false)) > 0)
                {
                    offset += read;
                }

                // Probe for any bytes beyond the declared Content-Length. For a well-formed response
                // of exactly Content-Length bytes this returns 0 (EOF) and we take the fast path.
                byte[] probe = new byte[1];
                int extra = await contentStream.ReadAsync(probe, 0, 1, cancellationToken).ConfigureAwait(false);

                if (offset == length && extra == 0)
                {
                    // Common case: body matched Content-Length exactly. Single allocation, no extra copy.
                    return buffer;
                }

                // Abnormal: short read (truncated body) or more data than declared. Size the stream to
                // what was actually read so far (offset + extra) rather than the declared Content-Length,
                // so a truncated body doesn't over-allocate; it grows only if the drain below adds more.
                // For the over-read case offset == length and extra == 1, so this equals length + 1.
                using (var ms = new MemoryStream(offset + extra))
                {
                    ms.Write(buffer, 0, offset);
                    if (extra > 0)
                    {
                        ms.Write(probe, 0, extra);
                        await contentStream.CopyToAsync(ms, CopyBufferSize, cancellationToken).ConfigureAwait(false);
                    }
                    return ms.ToArray();
                }
            }

            // Unknown length: grow as needed (original behavior).
            using (var memoryStream = new MemoryStream())
            {
                await contentStream.CopyToAsync(memoryStream, CopyBufferSize, cancellationToken).ConfigureAwait(false);
                return memoryStream.ToArray();
            }
        }

        private void SetError(Exception ex, Activity? activity = null)
        {
            lock (_errorLock)
            {
                if (_error == null)
                {
                    activity?.AddException(ex, [new("error.context", "cloudfetch.error_state_set")]);
                    _error = ex;
                }
            }
        }

        private static int GetQueueCount(Channel<IDownloadResult> queue) =>
            queue.Reader.CanCount ? queue.Reader.Count : 0;

        private void CompleteWithError(Activity? activity = null)
        {
            // Mark the download as completed with error
            _isCompleted = true;

            // Mark the result queue as completed to prevent further additions and unblock waiting readers
            _resultQueue.Writer.TryComplete();
        }

        // Helper method to sanitize URLs for logging (to avoid exposing sensitive information)
        private string SanitizeUrl(string url)
        {
            try
            {
                var uri = new Uri(url);
                return $"{uri.Scheme}://{uri.Host}/{Path.GetFileName(uri.LocalPath)}";
            }
            catch
            {
                // If URL parsing fails, return a generic identifier
                return "cloud-storage-url";
            }
        }

        /// <summary>
        /// Records chunk download metrics for telemetry aggregation.
        /// Thread-safe for concurrent downloads.
        /// </summary>
        /// <param name="downloadTimeMs">The time taken to download this chunk in milliseconds.</param>
        private void RecordChunkMetrics(long downloadTimeMs)
        {
            lock (_metricsLock)
            {
                // Track total chunks iterated
                _totalChunksIterated++;

                // Record initial chunk latency (first successful download)
                if (_initialChunkLatencyMs == -1)
                {
                    _initialChunkLatencyMs = downloadTimeMs;
                }

                // Track slowest chunk
                if (downloadTimeMs > _slowestChunkLatencyMs)
                {
                    _slowestChunkLatencyMs = downloadTimeMs;
                }

                // Sum all download times
                _sumChunksDownloadTimeMs += downloadTimeMs;
            }
        }

        /// <summary>
        /// Increments the total chunks present count.
        /// Called when a new download is queued.
        /// </summary>
        private void IncrementTotalChunksPresent()
        {
            lock (_metricsLock)
            {
                _totalChunksPresent++;
            }
        }

        /// <summary>
        /// Gets the aggregated chunk metrics for this downloader.
        /// Returns a snapshot of current metrics that can be safely passed to telemetry.
        /// </summary>
        /// <returns>A ChunkMetrics object containing aggregated metrics.</returns>
        public ChunkMetrics GetChunkMetrics()
        {
            lock (_metricsLock)
            {
                return new ChunkMetrics
                {
                    TotalChunksPresent = _totalChunksPresent,
                    TotalChunksIterated = _totalChunksIterated,
                    InitialChunkLatencyMs = _initialChunkLatencyMs,
                    SlowestChunkLatencyMs = _slowestChunkLatencyMs,
                    SumChunksDownloadTimeMs = _sumChunksDownloadTimeMs
                };
            }
        }
    }
}
