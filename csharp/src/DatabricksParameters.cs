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

using AdbcDrivers.HiveServer2.Spark;

namespace AdbcDrivers.Databricks
{
    /// <summary>
    /// Parameters used for connecting to Databricks data sources.
    /// </summary>
    public class DatabricksParameters : SparkParameters
    {
        // CloudFetch configuration parameters
        /// <summary>
        /// Whether to use CloudFetch for retrieving results.
        /// Default value is true if not specified.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.Boolean)]
        public const string UseCloudFetch = "adbc.databricks.cloudfetch.enabled";

        /// <summary>
        /// Whether the client can decompress LZ4 compressed results.
        /// Default value is true if not specified.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.Boolean)]
        public const string CanDecompressLz4 = "adbc.databricks.cloudfetch.lz4.enabled";

        /// <summary>
        /// Maximum bytes per file for CloudFetch.
        /// The value can be specified with unit suffixes: B (bytes), KB (kilobytes), MB (megabytes), GB (gigabytes).
        /// If no unit is specified, the value is treated as bytes.
        /// Default value is 20MB if not specified.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.PositiveLong)]
        public const string MaxBytesPerFile = "adbc.databricks.cloudfetch.max_bytes_per_file";

        /// <summary>
        /// Maximum number of retry attempts for CloudFetch downloads (total attempts, including first try).
        /// Default value is 0 (no limit, use timeout only).
        /// When set to a positive value, the retry loop exits if either this count or the timeout is reached.
        /// </summary>
        public const string CloudFetchMaxRetries = "adbc.databricks.cloudfetch.max_retries";

        /// <summary>
        /// Maximum time in seconds to retry failed CloudFetch downloads.
        /// Uses exponential backoff with jitter within this time budget.
        /// Default value is 300 (5 minutes) if not specified.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.PositiveInt)]
        public const string CloudFetchRetryTimeoutSeconds = "adbc.databricks.cloudfetch.retry_timeout_seconds";

        /// <summary>
        /// Delay in milliseconds between CloudFetch retry attempts.
        /// Default value is 500ms if not specified.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.PositiveInt)]
        public const string CloudFetchRetryDelayMs = "adbc.databricks.cloudfetch.retry_delay_ms";

        /// <summary>
        /// Timeout in minutes for CloudFetch HTTP operations.
        /// Default value is 5 minutes if not specified.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.PositiveInt)]
        public const string CloudFetchTimeoutMinutes = "adbc.databricks.cloudfetch.timeout_minutes";

        /// <summary>
        /// Buffer time in seconds before URL expiration to trigger refresh.
        /// Default value is 60 seconds if not specified.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.PositiveInt)]
        public const string CloudFetchUrlExpirationBufferSeconds = "adbc.databricks.cloudfetch.url_expiration_buffer_seconds";

        /// <summary>
        /// Maximum number of URL refresh attempts for CloudFetch downloads.
        /// Default value is 3 if not specified.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.PositiveInt)]
        public const string CloudFetchMaxUrlRefreshAttempts = "adbc.databricks.cloudfetch.max_url_refresh_attempts";

        /// <summary>
        /// Whether to enable the use of direct results when executing queries.
        /// Default value is true if not specified.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.Boolean)]
        public const string EnableDirectResults = "adbc.databricks.enable_direct_results";

        /// <summary>
        /// Maximum bytes requested in Thrift <c>GetDirectResults</c>.
        /// Supports optional unit suffixes (B, KB, MB, GB) and must be positive (0 is rejected because
        /// the server returns an empty direct result set with <c>HasMoreRows=true</c>).
        /// Default value is 10MB if not specified. When explicitly set, takes precedence over
        /// <see cref="ScaleDirectResultMaxBytesForCloudFetch"/>.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.PositiveByteSize)]
        public const string DirectResultMaxBytes = "adbc.databricks.direct_result.max_bytes";

        /// <summary>
        /// Opt-in flag (default false) to scale Thrift <c>GetDirectResults.MaxBytes</c> for CloudFetch
        /// <c>ExecuteStatement</c> requests (<c>CanDownloadResult == true</c>) to
        /// <c>clamp((ParallelDownloads + 1) * MaxBytesPerFile, 10MB, MaxBytesPerFetchRequest)</c>.
        /// Eliminates 1-link initial download starvation without bloating metadata or non-CloudFetch
        /// requests (which stay at 10MB) and without incurring unnecessary synchronous URL-signing cost.
        /// Ignored when <see cref="DirectResultMaxBytes"/> is explicitly configured.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.Boolean)]
        public const string ScaleDirectResultMaxBytesForCloudFetch = "adbc.databricks.direct_result.scale_for_cloudfetch";

        /// <summary>
        /// Whether to apply service side properties (SSP) with queries. If false, SSP will be applied
        /// by setting the Thrift configuration when the session is opened.
        /// Default value is false if not specified.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.Boolean)]
        public const string ApplySSPWithQueries = "adbc.databricks.apply_ssp_with_queries";

        /// <summary>
        /// Whether the SEA (Statement Execution API) HTTP client requests response compression (gzip)
        /// via Accept-Encoding. SEA inline results are base64-encoded LZ4-compressed Arrow wrapped in
        /// JSON; the API proxy then gzips that JSON envelope, which is wasteful double-compression on
        /// already-compressed data and measurably slower for multi-MB inline results in-region
        /// (~40ms server-side; the gzipped wire is even larger than the Thrift binary). Disabling it
        /// makes the proxy return the body uncompressed. Default is false (compression disabled) for
        /// best in-region performance; set to true for bandwidth-constrained clients where the smaller
        /// gzipped body outweighs the compression cost. Only affects the SEA statements client — not
        /// CloudFetch (S3) or the Thrift path.
        /// Default value is false if not specified.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.Boolean)]
        public const string SeaResponseCompressionEnabled = "adbc.databricks.sea_response_compression_enabled";

        /// <summary>
        /// Prefix for server-side properties. Properties with this prefix will be passed to the server
        /// by executing a "set key=value" query when opening a session.
        /// For example, a property with key "adbc.databricks.ssp_use_cached_result"
        /// and value "true" will result in executing "set use_cached_result=true" on the server.
        /// </summary>
        public const string ServerSidePropertyPrefix = "adbc.databricks.ssp_";

        /// <summary>
        /// Query tags to be sent with the statement execution.
        /// Tags are sent to the server in the confOverlay and apply to the statement only.
        /// Format: comma-separated key:value pairs, e.g., "team:analytics,app:myapp"
        /// </summary>
        public const string QueryTags = "adbc.databricks.query_tags";

        /// <summary>
        /// Controls whether to retry requests that receive retryable responses (408, 502, 503, 504).
        /// Default value is true (enabled). Set to false to disable retry behavior.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.Boolean)]
        public const string TemporarilyUnavailableRetry = "adbc.spark.temporarily_unavailable_retry";

        /// <summary>
        /// Maximum total time in seconds to retry retryable responses (408, 502, 503, 504) before failing.
        /// Default value is 900 seconds (15 minutes). Set to 0 to retry indefinitely.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.Int)]
        public const string TemporarilyUnavailableRetryTimeout = "adbc.spark.temporarily_unavailable_retry_timeout";

        /// <summary>
        /// Controls whether to retry requests that receive HTTP 429 (TooManyRequests) response.
        /// Default value is true. Set to false to disable rate limit retry behavior.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.Boolean)]
        public const string RateLimitRetry = "adbc.databricks.rate_limit_retry";

        /// <summary>
        /// The number of seconds that the connector waits before stopping an attempt to retry an operation
        /// when the operation receives an HTTP 429 response.
        /// Default value is 120 seconds. Set to 0 to retry indefinitely.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.Int)]
        public const string RateLimitRetryTimeout = "adbc.databricks.rate_limit_retry_timeout";

        /// <summary>
        /// Controls whether to retry requests that fail due to transport-level errors
        /// (connection refused, TCP reset, DNS failure, dead connections).
        /// Default value is true (enabled). Set to false to disable transport error retry behavior.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.Boolean)]
        public const string TransportErrorRetry = "adbc.databricks.transport_error_retry";

        /// <summary>
        /// Per-request timeout in seconds to detect dead connections (e.g., half-open TCP).
        /// When a connection hangs without sending data, this timeout fires to cancel the request
        /// and allow retry. Default value is 900 seconds (15 minutes), matching JDBC socketTimeout.
        /// Set to 0 to disable the per-request timeout.
        /// </summary>
        public const string HttpRequestTimeout = "adbc.databricks.http_request_timeout";

        /// <summary>
        /// Maximum number of parallel downloads for CloudFetch operations.
        /// Default value is 3 if not specified.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.PositiveInt)]
        public const string CloudFetchParallelDownloads = "adbc.databricks.cloudfetch.parallel_downloads";

        /// <summary>
        /// Number of files to prefetch in CloudFetch operations.
        /// Default value is 2 if not specified.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.PositiveInt)]
        public const string CloudFetchPrefetchCount = "adbc.databricks.cloudfetch.prefetch_count";

        /// <summary>
        /// Maximum memory buffer size in MB for CloudFetch prefetched files.
        /// Default value is 200MB if not specified.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.PositiveInt)]
        public const string CloudFetchMemoryBufferSize = "adbc.databricks.cloudfetch.memory_buffer_size_mb";

        /// <summary>
        /// Whether CloudFetch prefetch functionality is enabled.
        /// Default value is true if not specified.
        /// </summary>
        public const string CloudFetchPrefetchEnabled = "adbc.databricks.cloudfetch.prefetch_enabled";

        /// <summary>
        /// Whether straggler download mitigation is enabled for CloudFetch operations.
        /// When enabled, the driver monitors download speeds and cancels stragglers to retry them.
        /// Default value is false if not specified.
        /// </summary>
        public const string CloudFetchStragglerMitigationEnabled = "adbc.databricks.cloudfetch.straggler_mitigation_enabled";

        /// <summary>
        /// Straggler throughput multiplier for CloudFetch operations.
        /// A download is considered a straggler if it takes more than (multiplier × expected_time) to complete.
        /// Default value is 1.5 if not specified.
        /// Must be greater than 1.0.
        /// </summary>
        public const string CloudFetchStragglerMultiplier = "adbc.databricks.cloudfetch.straggler_multiplier";

        /// <summary>
        /// Minimum completion quantile before straggler detection starts for CloudFetch operations.
        /// Detection only begins after this fraction of downloads have completed (e.g., 0.6 = 60%).
        /// Default value is 0.6 if not specified.
        /// Must be between 0.0 and 1.0.
        /// </summary>
        public const string CloudFetchStragglerQuantile = "adbc.databricks.cloudfetch.straggler_quantile";

        /// <summary>
        /// Straggler detection padding time in seconds for CloudFetch operations.
        /// Extra buffer time added before declaring a download as a straggler.
        /// Default value is 5 seconds if not specified.
        /// </summary>
        public const string CloudFetchStragglerPaddingSeconds = "adbc.databricks.cloudfetch.straggler_padding_seconds";

        /// <summary>
        /// Maximum number of stragglers allowed per query before triggering synchronous fallback.
        /// When this threshold is exceeded, CloudFetch switches from parallel to sequential downloads.
        /// Default value is 10 if not specified.
        /// </summary>
        public const string CloudFetchMaxStragglersPerQuery = "adbc.databricks.cloudfetch.max_stragglers_per_query";

        /// <summary>
        /// Whether synchronous (sequential) fallback is enabled after detecting excessive stragglers.
        /// When enabled, CloudFetch switches to downloading one file at a time after hitting the straggler threshold.
        /// Default value is false if not specified.
        /// </summary>
        public const string CloudFetchSynchronousFallbackEnabled = "adbc.databricks.cloudfetch.synchronous_fallback_enabled";

        /// <summary>
        /// Whether reading a result fails when it decodes to fewer rows than the server declared, instead of
        /// returning the partial result. When false, the rows that were decoded are returned and the shortfall is
        /// recorded only: in traces, and on Thrift also in statement telemetry (SEA sends no statement telemetry).
        /// Currently checked for CloudFetch results (per file for Thrift,
        /// for the whole result for SEA); inline results are not checked yet.
        /// More rows than declared are not an error: the driver trims them (for example, the last batch of a LIMIT query).
        /// Default value is false if not specified.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.Boolean)]
        public const string FailOnRowCountMismatch = "adbc.databricks.fail_on_row_count_mismatch";

        /// <summary>
        /// Maximum bytes per fetch request when retrieving query results from servers.
        /// The value can be specified with unit suffixes: B (bytes), KB (kilobytes), MB (megabytes), GB (gigabytes).
        /// If no unit is specified, the value is treated as bytes.
        /// Default value is 400MB if not specified.
        /// </summary>
        public const string MaxBytesPerFetchRequest = "adbc.databricks.max_bytes_per_fetch_request";

        /// <summary>
        /// The OAuth grant type to use for authentication.
        /// Supported values:
        /// - "access_token": Use a pre-generated Databricks personal access token (default)
        /// - "client_credentials": Use OAuth client credentials flow for m2m authentication
        /// When using "client_credentials", the driver will automatically handle token acquisition,
        /// renewal, and authentication with the Databricks service.
        /// </summary>
        public const string OAuthGrantType = "adbc.databricks.oauth.grant_type";

        /// <summary>
        /// The OAuth client ID for client credentials flow.
        /// Required when grant_type is "client_credentials".
        /// This is the client ID you obtained when registering your application with Databricks.
        /// </summary>
        public const string OAuthClientId = "adbc.databricks.oauth.client_id";

        /// <summary>
        /// The OAuth client secret for client credentials flow.
        /// Required when grant_type is "client_credentials".
        /// This is the client secret you obtained when registering your application with Databricks.
        /// </summary>
        public const string OAuthClientSecret = "adbc.databricks.oauth.client_secret";

        /// <summary>
        /// The OAuth scope for client credentials flow.
        /// Optional when grant_type is "client_credentials".
        /// Default value is "sql" if not specified.
        /// </summary>
        public const string OAuthScope = "adbc.databricks.oauth.scope";

        /// <summary>
        /// Whether to use multiple catalogs.
        /// Default value is true if not specified.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.Boolean)]
        public const string EnableMultipleCatalogSupport = "adbc.databricks.enable_multiple_catalog_support";

        /// <summary>
        /// Whether to enable primary key foreign key metadata call.
        /// Default value is true if not specified.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.Boolean)]
        public const string EnablePKFK = "adbc.databricks.enable_pk_fk";

        /// <summary>
        /// Whether to use query DESC TABLE EXTENDED to get extended column metadata when the current DBR supports it
        /// Default value is true if not specified.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.Boolean)]
        public const string UseDescTableExtended = "adbc.databricks.use_desc_table_extended";

        /// <summary>
        /// Whether to opt into the fast metadata query path for DESC TABLE EXTENDED.
        /// When enabled, the driver emits <c>DESC TABLE EXTENDED &lt;t&gt; AS JSON STATIC ONLY</c>
        /// (runtime PR #198486), which tells the server to skip Delta log access, Mesa RPCs,
        /// and other expensive I/O. The driver also pairs the SQL change with the matching
        /// off-WLM signal per protocol:
        /// <list type="bullet">
        /// <item>Thrift: sets <c>RunAsync=false</c> on the descStmt, only when the connection
        /// targets a DBSQL warehouse (/sql/1.0/warehouses/{id} or /sql/1.0/endpoints/{id}).
        /// On general clusters the flag is ignored entirely.</item>
        /// <item>SEA: relies on the existing <c>x-databricks-sea-can-run-fully-sync</c>
        /// header that <c>ExecuteMetadataSqlAsync</c> already sends. SEA always targets
        /// a warehouse, so the flag alone gates the SQL change.</item>
        /// </list>
        /// Both signals (SQL keyword + off-WLM routing) are required together — STATIC ONLY
        /// alone still goes through WLM; off-WLM routing alone still does the full scan.
        /// Default value is false if not specified.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.Boolean)]
        public const string EnableFastMetadataQuery = "adbc.databricks.enable_fast_metadata_query";

        /// <summary>
        /// Whether to enable RunAsync flag in Thrift operation
        /// Default value is true if not specified.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.Boolean)]
        public const string EnableRunAsyncInThriftOp = "adbc.databricks.enable_run_async_thrift";

        /// <summary>
        /// Whether to propagate trace parent headers in HTTP requests.
        /// Default value is true if not specified.
        /// When enabled, the driver will add W3C Trace Context headers to all HTTP requests.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.Boolean)]
        public const string TracePropagationEnabled = "adbc.databricks.trace_propagation.enabled";

        /// <summary>
        /// The name of the HTTP header to use for trace parent propagation.
        /// Default value is "traceparent" (W3C standard) if not specified.
        /// This allows customization for systems that use different header names.
        /// </summary>
        public const string TraceParentHeaderName = "adbc.databricks.trace_propagation.header_name";

        /// <summary>
        /// Whether to include trace state header in HTTP requests.
        /// Default value is false if not specified.
        /// When enabled, the driver will also propagate the tracestate header if available.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.Boolean)]
        public const string TraceStateEnabled = "adbc.databricks.trace_propagation.state_enabled";

        /// <summary>
        /// The minutes before token expiration when we should start renewing the token.
        /// Default value is 0 (disabled) if not specified.
        /// </summary>
        public const string TokenRenewLimit = "adbc.databricks.token_renew_limit";

        /// <summary>
        /// The client ID of the service principal when using workload identity federation.
        /// Default value is empty if not specified.
        /// </summary>
        public const string IdentityFederationClientId = "adbc.databricks.identity_federation_client_id";

        /// <summary>
        /// Controls whether driver configuration takes precedence over passed-in properties during configuration merging.
        /// When "true": Environment/driver config properties override passed-in constructor properties.
        /// When "false" (default): Passed-in constructor properties override environment/driver config properties.
        /// This property can be set either in the environment configuration file or in passed-in properties.
        /// When set in both places, the value in passed-in properties takes precedence.
        /// Default value is false if not specified.
        /// </summary>
        public const string DriverConfigTakePrecedence = "adbc.databricks.driver_config_take_precedence";

        /// <summary>
        /// The interval in seconds for heartbeat polling during long-running operations.
        /// This prevents queries from timing out by periodically checking operation status.
        /// Default value is 60 seconds if not specified.
        /// Must be a positive integer value.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.PositiveInt)]
        public const string FetchHeartbeatInterval = "adbc.databricks.fetch_heartbeat_interval";

        /// <summary>
        /// The timeout in seconds for operation status polling requests.
        /// This controls how long to wait for each individual polling request to complete.
        /// Default value is 30 seconds if not specified.
        /// Must be a positive integer value.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.PositiveInt)]
        public const string OperationStatusRequestTimeout = "adbc.databricks.operation_status_request_timeout";


        // Statement Execution API configuration parameters

        /// <summary>
        /// The warehouse ID to use for query execution.
        /// Required when using Statement Execution REST API (Protocol = "rest").
        /// Optional for Thrift protocol.
        /// </summary>
        public const string WarehouseId = "adbc.databricks.warehouse_id";

        /// <summary>
        /// The protocol to use for statement execution.
        /// Supported values:
        /// - "thrift": Use Thrift/HiveServer2 protocol (default)
        /// - "rest": Use Statement Execution REST API
        /// Default value is "thrift" if not specified.
        ///
        /// Note: "thrift" is best-effort. Some warehouses (Reyden / Lakehouse-RT) do not support
        /// Thrift; against such a warehouse the driver transparently falls back to the Statement
        /// Execution (REST) API even when "thrift" is requested explicitly. The fallback is cached
        /// per warehouse for a bounded TTL and self-heals afterward. This is intentional so a
        /// connection succeeds rather than hard-failing on the unsupported protocol.
        /// </summary>
        public const string Protocol = "adbc.databricks.protocol";

        /// <summary>
        /// Result disposition for Statement Execution API.
        /// Supported values:
        /// - "inline": Results returned directly in response (≤25 MiB)
        /// - "external_links": Results via presigned URLs (≤100 GiB)
        /// - "inline_or_external_links": Hybrid mode - server decides based on size (default, recommended)
        /// Default value is "inline_or_external_links" if not specified.
        /// Only applicable when Protocol is "rest".
        /// </summary>
        public const string ResultDisposition = "adbc.databricks.rest.result_disposition";

        /// <summary>
        /// Result format for Statement Execution API.
        /// Supported values:
        /// - "arrow_stream": Apache Arrow IPC format (default, recommended)
        /// - "json_array": JSON array format
        /// - "csv": CSV format
        /// Default value is "arrow_stream" if not specified.
        /// Only applicable when Protocol is "rest".
        /// </summary>
        public const string ResultFormat = "adbc.databricks.rest.result_format";

        /// <summary>
        /// Deprecated and ignored. This key is recognized but inert: it is no longer read, and
        /// setting it has no effect. Result compression is derived solely from the
        /// "adbc.databricks.cloudfetch.lz4.enabled" capability flag: "LZ4_FRAME" is requested
        /// whenever the client can decompress it (the default), regardless of result format, and
        /// "NONE" is requested when LZ4 is disabled. The single LZ4 capability flag drives
        /// compression across both the Thrift/CloudFetch and REST paths. The server ignores the
        /// codec for non-Arrow formats (e.g. JSON_ARRAY, CSV) and still returns results
        /// uncompressed when it chooses to (e.g. small inline results); the reader honors the
        /// response manifest either way.
        /// Only applicable when Protocol is "rest".
        /// </summary>
        [System.Obsolete("Ignored: result compression is controlled by adbc.databricks.cloudfetch.lz4.enabled. This key has no effect and will be removed in a future major release.")]
        public const string ResultCompression = "adbc.databricks.rest.result_compression";

        /// <summary>
        /// Deprecated and ignored. This key is recognized but inert: it is no longer read, and
        /// setting it has no effect. The request wait_timeout is now derived solely from the
        /// enable_direct_results flag (see StatementExecutionConnection.ValidateProperties):
        /// - enable_direct_results=true: wait_timeout is not set (server waits until complete).
        /// - enable_direct_results=false: wait_timeout="0s" (fully async, then poll).
        /// A non-zero wait_timeout is deliberately never sent, since a positive value routes the
        /// request to the SEA sync-hybrid results path, which truncates multi-chunk results.
        /// Only applicable when Protocol is "rest".
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.Int)]
        public const string WaitTimeout = "adbc.databricks.rest.wait_timeout";

        /// <summary>
        /// Enable session management for Statement Execution API.
        /// When true, creates and reuses session across statements in a connection.
        /// When false, each statement executes without session context.
        /// Default: true
        /// Only applicable when Protocol is "rest".
        /// </summary>
        public const string EnableSessionManagement = "adbc.databricks.rest.enable_session_management";

        /// <summary>
        /// Whether to enable the feature flag cache for fetching remote configuration from the server.
        /// When enabled, the driver fetches feature flags from the Databricks server and merges them with local properties.
        /// Default value is true if not specified; set to "false" to disable.
        /// </summary>
        public const string FeatureFlagCacheEnabled = "adbc.databricks.feature_flag_cache_enabled";

        /// <summary>
        /// Timeout in seconds for feature flag API requests.
        /// Default value is 5 seconds if not specified.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.PositiveInt)]
        public const string FeatureFlagTimeoutSeconds = "adbc.databricks.feature_flag_timeout_seconds";

        /// <summary>
        /// Sliding expiration TTL in seconds for feature flag cache entries.
        /// When a cache entry is read, its expiration is extended by this duration.
        /// Default value is 900 seconds (15 minutes) if not specified.
        /// </summary>
        public const string FeatureFlagCacheTtlSeconds = "adbc.databricks.feature_flag_cache_ttl_seconds";

        /// <summary>
        /// Whether to return complex types (ARRAY, MAP, STRUCT) as native Arrow types.
        /// When false (default): complex types are serialized to JSON strings, matching legacy behavior.
        /// When true: complex types are returned as native Arrow types (ListType, MapType, StructType).
        /// This applies to both Thrift and SEA protocols, providing consistent behavior across protocols.
        /// Default value is false if not specified.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.Boolean)]
        public const string EnableComplexDatatypeSupport = "adbc.databricks.enable_complex_datatype_support";

        /// <summary>
        /// Whether GEOMETRY and GEOGRAPHY results use GeoArrow WKB.
        /// When true, values are returned as binary with the geoarrow.wkb extension;
        /// legacy server-provided WKT / EWKT is converted locally. When false, native values are
        /// rendered locally as WKT / EWKT strings, while legacy text is returned verbatim without
        /// normalizing its formatting or revalidating an embedded SRID. The default is false to
        /// preserve the existing string result contract. This is a client-side setting and is
        /// never forwarded to SEA.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.Boolean)]
        public const string EnableGeospatialSupport = "adbc.databricks.enable_geospatial_support";

        /// <summary>
        /// Connection option (boolean, default false): opt in to statement-level catalog scoping.
        /// When enabled, a non-metadata statement whose catalog (adbc.get_metadata.target_catalog,
        /// i.e. CatalogName) differs from the session's current catalog causes the driver to issue
        /// a standalone USE CATALOG on the session before executing — so a query using a bare
        /// 2-level `schema`.`table` name resolves against that catalog. Issued only on change
        /// (the current catalog is tracked in memory), matching the ODBC driver. When disabled
        /// (default), no USE CATALOG is issued (pre-fix behavior). Not applied to metadata
        /// commands, driver-internal statements, the SPARK legacy alias, or when multiple-catalog
        /// support is off. See ES-2115589.
        ///
        /// This scopes session-global state (the server-side current catalog is per session, and
        /// all statements on one connection share that session) and is best-effort, not
        /// per-statement isolated: the check-then-USE-CATALOG-then-track sequence is not atomic.
        /// If two statements run concurrently on the same connection, their USE CATALOG and query
        /// can interleave, so a query may execute against the other statement's catalog. Do not
        /// assume per-statement catalog isolation when executing statements concurrently on a
        /// single connection.
        /// </summary>
        [FeatureFlagType(FeatureFlagValueKind.Boolean)]
        public const string ScopeCurrentCatalog = "adbc.databricks.scope_current_catalog";
    }

    /// <summary>
    /// Constants used for default parameter values.
    /// </summary>
    public class DatabricksConstants
    {
        /// <summary>
        /// HTTP header for passing the Databricks organization ID on REST requests.
        /// </summary>
        public const string OrgIdHeader = "x-databricks-org-id";

        /// <summary>
        /// Default heartbeat interval in seconds for long-running operations.
        /// </summary>
        public const int DefaultOperationStatusPollingIntervalSeconds = 60;

        /// <summary>
        /// Default timeout in seconds for operation status polling requests.
        /// </summary>
        public const int DefaultOperationStatusRequestTimeoutSeconds = 30;

        /// <summary>
        /// Default query timeout in seconds for the Statement Execution (REST) path. Applies to both
        /// regular queries (poll-until-complete) and metadata operations (which are just queries).
        /// Matches the Thrift path's Databricks default (<c>DatabricksConnection.DefaultQueryTimeSeconds</c>)
        /// so a long-running query is bounded consistently across protocols. 0 disables the timeout.
        /// </summary>
        public const int DefaultQueryTimeoutSeconds = 3 * 60 * 60; // 3 hours

        /// <summary>
        /// Default async execution poll interval in milliseconds.
        /// </summary>
        public const int DefaultAsyncExecPollIntervalMs = 100;

        /// <summary>
        /// Default timeout in seconds for retrying temporarily unavailable responses (408, 502, 503, 504).
        /// </summary>
        public const int DefaultTemporarilyUnavailableRetryTimeout = 900; // 15 minutes

        /// <summary>
        /// Default timeout in seconds for retrying rate-limited responses (429).
        /// </summary>
        public const int DefaultRateLimitRetryTimeout = 120; // 2 minutes

        /// <summary>
        /// Default per-request timeout in seconds to detect dead connections.
        /// Matches JDBC driver's socketTimeout=900.
        /// </summary>
        public const int DefaultHttpRequestTimeout = 900; // 15 minutes

        /// <summary>
        /// Default timeout in minutes for CloudFetch HTTP operations.
        /// Covers both HttpClient.Timeout (SendAsync/headers) and body read timeout.
        /// Set to 15 minutes because ReadAsByteArrayAsync is a separate call from SendAsync
        /// and HttpClient.Timeout does not protect body reads when ResponseHeadersRead is used.
        /// </summary>
        public const int DefaultCloudFetchTimeoutMinutes = 15;

        /// <summary>
        /// OAuth grant type constants
        /// </summary>
        public static class OAuthGrantTypes
        {
            /// <summary>
            /// Use a pre-generated Databricks personal access token for authentication.
            /// When using this grant type, you must provide the token via the
            /// adbc.spark.oauth.access_token parameter.
            /// </summary>
            public const string AccessToken = "access_token";

            /// <summary>
            /// Use OAuth client credentials flow for m2m authentication.
            /// When using this grant type, you must provide:
            /// - adbc.databricks.oauth.client_id: The OAuth client ID
            /// - adbc.databricks.oauth.client_secret: The OAuth client secret
            /// The driver will automatically handle token acquisition, renewal, and
            /// authentication with the Databricks service.
            /// </summary>
            public const string ClientCredentials = "client_credentials";
        }
    }
}
