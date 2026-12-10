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
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Apache.Arrow.Adbc;
using Apache.Arrow.Adbc.Tracing;

namespace AdbcDrivers.Databricks
{
    /// <summary>
    /// HTTP handler that implements retry behavior for retryable HTTP responses and transient transport errors.
    /// Retries 408, 429, 502, 503, and 504 responses using Retry-After header if present, otherwise exponential backoff.
    /// Also retries transient transport-level errors (connection refused, TCP reset, DNS failure, etc.)
    /// with exponential backoff. A per-request timeout detects dead connections (e.g., half-open TCP)
    /// that would otherwise hang indefinitely.
    /// </summary>
    internal class RetryHttpHandler : DelegatingHandler, IActivityTracer
    {
        private readonly IActivityTracer _activityTracer;
        private readonly int _retryTimeoutSeconds;
        private readonly int _rateLimitRetryTimeoutSeconds;
        private readonly bool _retryTemporarilyUnavailableEnabled;
        private readonly bool _rateLimitRetryEnabled;
        private readonly bool _transportErrorRetryEnabled;
        private readonly int _httpRequestTimeoutSeconds;
        private readonly int _initialBackoffSeconds = 1;
        private readonly int _maxBackoffSeconds = 32;

        /// <summary>
        /// Initializes a new instance of the <see cref="RetryHttpHandler"/> class.
        /// </summary>
        /// <param name="innerHandler">The inner handler to delegate to.</param>
        /// <param name="activityTracer">The activity tracer for logging retry attempts.</param>
        /// <param name="retryTimeoutSeconds">Maximum total time in seconds to retry retryable responses (408, 502, 503, 504) before failing.</param>
        /// <param name="rateLimitRetryTimeoutSeconds">Maximum total time in seconds to retry HTTP 429 responses before failing.</param>
        public RetryHttpHandler(HttpMessageHandler innerHandler, IActivityTracer activityTracer, int retryTimeoutSeconds, int rateLimitRetryTimeoutSeconds)
            : this(innerHandler, activityTracer, retryTimeoutSeconds, rateLimitRetryTimeoutSeconds, true, true, true, DatabricksConstants.DefaultHttpRequestTimeout)
        {
        }

        /// <summary>
        /// Initializes a new instance of the <see cref="RetryHttpHandler"/> class.
        /// </summary>
        /// <param name="innerHandler">The inner handler to delegate to.</param>
        /// <param name="activityTracer">The activity tracer for logging retry attempts.</param>
        /// <param name="retryTimeoutSeconds">Maximum total time in seconds to retry retryable responses (408, 502, 503, 504) before failing.</param>
        /// <param name="rateLimitRetryTimeoutSeconds">Maximum total time in seconds to retry 429 (rate limit) responses before failing.</param>
        /// <param name="retryTemporarilyUnavailableEnabled">Whether to retry temporarily unavailable (408, 502, 503, 504) responses.</param>
        /// <param name="rateLimitRetryEnabled">Whether to retry HTTP 429 responses.</param>
        /// <param name="transportErrorRetryEnabled">Whether to retry transport-level errors (connection reset, DNS failure, etc.).</param>
        /// <param name="httpRequestTimeoutSeconds">Per-request timeout in seconds to detect dead connections. Default 900s (15 min) matches JDBC socketTimeout.</param>
        public RetryHttpHandler(HttpMessageHandler innerHandler, IActivityTracer activityTracer, int retryTimeoutSeconds, int rateLimitRetryTimeoutSeconds, bool retryTemporarilyUnavailableEnabled, bool rateLimitRetryEnabled, bool transportErrorRetryEnabled = true, int httpRequestTimeoutSeconds = DatabricksConstants.DefaultHttpRequestTimeout)
            : base(innerHandler)
        {
            _activityTracer = activityTracer ?? throw new ArgumentNullException(nameof(activityTracer));
            _retryTimeoutSeconds = retryTimeoutSeconds;
            _rateLimitRetryTimeoutSeconds = rateLimitRetryTimeoutSeconds;
            _retryTemporarilyUnavailableEnabled = retryTemporarilyUnavailableEnabled;
            _rateLimitRetryEnabled = rateLimitRetryEnabled;
            _transportErrorRetryEnabled = transportErrorRetryEnabled;
            _httpRequestTimeoutSeconds = httpRequestTimeoutSeconds;
        }

        /// <summary>
        /// Sends an HTTP request to the inner handler with retry logic for retryable status codes.
        /// </summary>
        protected override async Task<HttpResponseMessage> SendAsync(
            HttpRequestMessage request,
            CancellationToken cancellationToken)
        {
            HttpContent? requestContent = request.Content;
            if (requestContent != null)
            {
                Type contentType = requestContent.GetType();
                if (contentType != typeof(ByteArrayContent) && contentType != typeof(StringContent)
#if NET8_0_OR_GREATER
                    && contentType != typeof(ReadOnlyMemoryContent)
#endif
                    )
                {
                    Stream? source = contentType == typeof(StreamContent)
                        ? await requestContent.ReadAsStreamAsync()
                        : null;
                    if (source != null && source.CanSeek)
                    {
                        request.Content = new ReplayableStreamContent(requestContent, source);
                    }
                    else
                    {
                        await requestContent.LoadIntoBufferAsync();
                    }
                }
            }

            HttpResponseMessage response;
            string? lastErrorMessage = null;
            Exception? lastTransportException = null;
            int attemptCount = 0;
            int currentBackoffSeconds = _initialBackoffSeconds;
            int totalServiceUnavailableRetrySeconds = 0;
            int totalTooManyRequestsRetrySeconds = 0;
            int totalTransportErrorRetrySeconds = 0;

            // Use TraceActivityAsync to wrap the entire retry logic
            return await this.TraceActivityAsync(async activity =>
            {
                do
                {
                    // Try to send the request, catching transport-level errors for retry.
                    // Use a per-request timeout to detect dead connections (e.g., TCP half-open).
                    // This is separate from the caller's cancellation token (query timeout).
                    using var requestTimeoutCts = _httpRequestTimeoutSeconds > 0
                        ? new CancellationTokenSource(TimeSpan.FromSeconds(_httpRequestTimeoutSeconds))
                        : null;
                    using var linkedCts = requestTimeoutCts != null
                        ? CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, requestTimeoutCts.Token)
                        : null;
                    var requestToken = linkedCts?.Token ?? cancellationToken;
                    if (request.Content is ReplayableStreamContent replayableContent)
                    {
                        replayableContent.CancellationToken = requestToken;
                    }

                    try
                    {
                        response = await base.SendAsync(request, requestToken);
                    }
                    catch (Exception ex) when (!cancellationToken.IsCancellationRequested
                        && _transportErrorRetryEnabled
                        && IsTransientTransportException(ex, cancellationToken))
                    {

                        attemptCount++;
                        lastTransportException = ex;

                        int transportWaitSeconds = CalculateBackoffWithJitter(currentBackoffSeconds);
                        lastErrorMessage = $"Transport error ({ex.GetType().Name}: {ex.Message}). Using exponential backoff of {transportWaitSeconds} seconds. Attempt {attemptCount}.";

                        // Check if we would exceed the transport error retry timeout
                        if (_retryTimeoutSeconds > 0 && totalTransportErrorRetrySeconds + transportWaitSeconds > _retryTimeoutSeconds)
                        {
                            activity?.SetTag("http.retry.outcome", "transport_error_timeout_exceeded");
                            activity?.SetTag("http.retry.total_attempts", attemptCount);
                            break;
                        }
                        totalTransportErrorRetrySeconds += transportWaitSeconds;

                        // Issue #479: emit a per-retry event BEFORE we sleep so the
                        // trace makes the retry visible even if the process dies
                        // during the delay. The event is self-contained — it carries
                        // the per-retry detail that used to be written as overwritten
                        // span tags (attempt number, error type via reason, error message).
                        activity?.AddEvent("retry.attempt", new List<KeyValuePair<string, object?>>
                        {
                            new("http.retry.attempt_number", attemptCount),
                            new("http.retry.delay_ms", (long)transportWaitSeconds * 1000L),
                            new("http.retry.reason", $"transport_error_{ex.GetType().Name}"),
                            new("http.retry.error_message", ex.Message)
                        });

                        await Task.Delay(TimeSpan.FromSeconds(transportWaitSeconds), cancellationToken);
                        currentBackoffSeconds = Math.Min(currentBackoffSeconds * 2, _maxBackoffSeconds);
                        continue;
                    }

                    // We got a response — clear any earlier transport error so the final
                    // exception (if we later exceed the HTTP retry budget) reflects the
                    // actual HTTP failure, not a stale transport error.
                    lastTransportException = null;

                    // If it's not a retryable status code, return immediately
                    if (!IsRetryableStatusCode(response.StatusCode))
                    {
                        return response;
                    }

                    attemptCount++;

                    // Capture status code before disposing the response
                    HttpStatusCode statusCode = response.StatusCode;
                    bool isTooManyRequests = statusCode == (HttpStatusCode)429;

                    int waitSeconds;

                    // Issue #479: derive a reason string the retry.attempt
                    // event below will carry. We thread it alongside the
                    // existing lastErrorMessage so the event tag and the
                    // exception text stay consistent.
                    string retryReason;

                    // Check for Retry-After header
                    if (response.Headers.TryGetValues("Retry-After", out var retryAfterValues))
                    {
                        // Parse the Retry-After value
                        string retryAfterValue = string.Join(",", retryAfterValues);
                        if (int.TryParse(retryAfterValue, out int retryAfterSeconds) && retryAfterSeconds > 0)
                        {
                            // Use the Retry-After value
                            waitSeconds = retryAfterSeconds;
                            lastErrorMessage = $"Service temporarily unavailable (HTTP {(int)statusCode}). Using server-specified retry after {waitSeconds} seconds. Attempt {attemptCount}.";
                            retryReason = $"retry_after_{(int)statusCode}";
                        }
                        else
                        {
                            // Invalid Retry-After value, use exponential backoff
                            waitSeconds = CalculateBackoffWithJitter(currentBackoffSeconds);
                            lastErrorMessage = $"Service temporarily unavailable (HTTP {(int)statusCode}). Invalid Retry-After header, using exponential backoff of {waitSeconds} seconds. Attempt {attemptCount}.";
                            retryReason = $"retry_after_{(int)statusCode}_invalid_header";
                        }
                    }
                    else
                    {
                        // No Retry-After header, use exponential backoff
                        waitSeconds = CalculateBackoffWithJitter(currentBackoffSeconds);
                        lastErrorMessage = $"Service temporarily unavailable (HTTP {(int)statusCode}). Using exponential backoff of {waitSeconds} seconds. Attempt {attemptCount}.";
                        retryReason = $"retry_after_{(int)statusCode}_no_header";
                    }

                    // Dispose the response before retrying
                    response.Dispose();

                    // Check if we would exceed the timeout after waiting, based on error type
                    if (isTooManyRequests)
                    {
                        // Check 429 rate limit timeout
                        if (_rateLimitRetryTimeoutSeconds > 0 && totalTooManyRequestsRetrySeconds + waitSeconds > _rateLimitRetryTimeoutSeconds)
                        {
                            // We've exceeded the rate limit retry timeout, so break out of the loop
                            activity?.SetTag("http.retry.outcome", "rate_limit_timeout_exceeded");
                            activity?.SetTag("http.retry.total_attempts", attemptCount);
                            break;
                        }
                        totalTooManyRequestsRetrySeconds += waitSeconds;
                    }
                    else
                    {
                        // Check service unavailable timeout for other retryable errors (408, 502, 503, 504)
                        if (_retryTimeoutSeconds > 0 && totalServiceUnavailableRetrySeconds + waitSeconds > _retryTimeoutSeconds)
                        {
                            // We've exceeded the retry timeout, so break out of the loop
                            activity?.SetTag("http.retry.outcome", "timeout_exceeded");
                            activity?.SetTag("http.retry.total_attempts", attemptCount);
                            break;
                        }
                        totalServiceUnavailableRetrySeconds += waitSeconds;
                    }

                    // Issue #479: emit a retry.attempt event BEFORE Task.Delay
                    // below. This lives on the SendAsync activity (created by
                    // TraceActivityAsync above) so a single completed activity
                    // carries all its retry attempts as ordered events. The event is
                    // self-contained — it carries the per-retry detail that used to be
                    // written as overwritten span tags (attempt number, status code).
                    // Attribute keys are namespaced to match the driver's telemetry
                    // vocabulary (http.retry.* / OTel http.response.status_code).
                    activity?.AddEvent("retry.attempt", new List<KeyValuePair<string, object?>>
                    {
                        new("http.retry.attempt_number", attemptCount),
                        new("http.retry.delay_ms", (long)waitSeconds * 1000L),
                        new("http.retry.reason", retryReason),
                        new("http.response.status_code", (int)statusCode)
                    });

                    // Wait for the calculated time
                    await Task.Delay(TimeSpan.FromSeconds(waitSeconds), cancellationToken);

                    // Increase backoff for next attempt (exponential backoff)
                    currentBackoffSeconds = Math.Min(currentBackoffSeconds * 2, _maxBackoffSeconds);
                } while (!cancellationToken.IsCancellationRequested);

                // If we get here, we've either exceeded the timeout or been cancelled
                if (cancellationToken.IsCancellationRequested)
                {
                    activity?.SetTag("http.retry.outcome", "cancelled");
                    activity?.SetTag("http.retry.total_attempts", attemptCount);
                    throw new OperationCanceledException("Request cancelled during retry wait", cancellationToken);
                }

                // If the last error was a transport error, wrap and rethrow the original exception
                if (lastTransportException != null)
                {
                    throw new DatabricksException(
                        lastErrorMessage ?? $"Transport error and retry timeout exceeded: {lastTransportException.Message}",
                        AdbcStatusCode.IOError,
                        lastTransportException)
                        .SetSqlState("08001");
                }

                throw new DatabricksException(lastErrorMessage ?? "Service temporarily unavailable and retry timeout exceeded", AdbcStatusCode.IOError)
                    .SetSqlState("08001");
            });
        }

        // IActivityTracer implementation - delegates to the activity tracer (connection)
        ActivityTrace IActivityTracer.Trace => _activityTracer.Trace;

        string? IActivityTracer.TraceParent => _activityTracer.TraceParent;

        public string AssemblyVersion => _activityTracer.AssemblyVersion;

        public string AssemblyName => _activityTracer.AssemblyName;

        /// <summary>
        /// Determines if the status code is one that should be retried.
        /// </summary>
        private bool IsRetryableStatusCode(HttpStatusCode statusCode)
        {
            // Check too many requests separately
            if (statusCode == (HttpStatusCode)429)         // 429 Too Many Requests
                return _rateLimitRetryEnabled;

            // Check other retryable codes
            if (statusCode == HttpStatusCode.RequestTimeout ||        // 408
                statusCode == HttpStatusCode.BadGateway ||            // 502
                statusCode == HttpStatusCode.ServiceUnavailable ||    // 503
                statusCode == HttpStatusCode.GatewayTimeout)          // 504
                return _retryTemporarilyUnavailableEnabled;

            return false;
        }

        /// <summary>
        /// Calculates backoff time with jitter to avoid thundering herd problem.
        /// </summary>
        private int CalculateBackoffWithJitter(int baseBackoffSeconds)
        {
            // Add jitter by randomizing between 80-120% of the base backoff time
            Random random = new Random();
            double jitterFactor = 0.8 + (random.NextDouble() * 0.4); // Between 0.8 and 1.2
            return (int)Math.Max(1, baseBackoffSeconds * jitterFactor);
        }

        /// <summary>
        /// Determines if an exception represents a transient transport-level error
        /// that should be retried (e.g., connection reset, DNS failure, TCP errors).
        /// Excludes user-initiated cancellations.
        /// </summary>
        private static bool IsTransientTransportException(Exception ex, CancellationToken cancellationToken)
        {
            // Never retry if the caller explicitly cancelled
            if (cancellationToken.IsCancellationRequested)
            {
                return false;
            }

            // HttpRequestException: connection refused, TCP reset, etc.
            if (ex is HttpRequestException httpEx)
            {
#if NET8_0_OR_GREATER
                if (httpEx.HttpRequestError == HttpRequestError.NameResolutionError)
                {
                    return false;
                }
#endif
                return httpEx.InnerException == null || IsTransientTransportException(httpEx.InnerException, cancellationToken);
            }

            // IOException: connection dropped mid-transfer
            if (ex is IOException)
            {
                return true;
            }

            // SocketException/WebException: low-level network errors (wrapped or standalone)
            if (ex is SocketException sockEx)
            {
                if (sockEx.SocketErrorCode == SocketError.HostNotFound)
                {
                    return false;
                }

                return sockEx.InnerException == null
                    || IsTransientTransportException(sockEx.InnerException, cancellationToken);
            }
            if (ex is WebException webEx)
            {
                if (webEx.Status == WebExceptionStatus.NameResolutionFailure)
                {
                    return false;
                }

                return webEx.InnerException == null
                    || IsTransientTransportException(webEx.InnerException, cancellationToken);
            }

            // TaskCanceledException NOT caused by the caller's token.
            // Only treat as transient if the associated token has actually been canceled.
            if (ex is TaskCanceledException tce
                && tce.CancellationToken != cancellationToken
                && tce.CancellationToken.CanBeCanceled
                && tce.CancellationToken.IsCancellationRequested)
            {
                return true;
            }

            // Check inner exceptions — transport errors are often wrapped
            if (ex.InnerException != null)
            {
                return IsTransientTransportException(ex.InnerException, cancellationToken);
            }

            return false;
        }

        private sealed class ReplayableStreamContent : HttpContent
        {
            private readonly HttpContent _original;
            private readonly Stream _source;
            private readonly long _startPosition;
            private readonly int _bufferSize;

            public CancellationToken CancellationToken { get; set; }

            public ReplayableStreamContent(HttpContent original, Stream source)
            {
                _original = original;
                _source = source;
                _startPosition = source.Position;
                _bufferSize = (int)Math.Max(1, Math.Min(81920, source.Length - _startPosition));
                foreach (KeyValuePair<string, IEnumerable<string>> header in original.Headers)
                {
                    Headers.TryAddWithoutValidation(header.Key, header.Value);
                }
            }

            protected override bool TryComputeLength(out long length)
            {
                length = _source.Length - _startPosition;
                return true;
            }

            protected override Task SerializeToStreamAsync(Stream stream, TransportContext? context)
            {
                _source.Position = _startPosition;
                return _source.CopyToAsync(stream, _bufferSize, CancellationToken);
            }

#if NET8_0_OR_GREATER
            protected override Task SerializeToStreamAsync(Stream stream, TransportContext? context, CancellationToken cancellationToken)
            {
                _source.Position = _startPosition;
                return _source.CopyToAsync(stream, _bufferSize, cancellationToken.CanBeCanceled ? cancellationToken : CancellationToken);
            }
#endif

            protected override void Dispose(bool disposing)
            {
                if (disposing)
                {
                    _original.Dispose();
                }
                base.Dispose(disposing);
            }
        }
    }
}
