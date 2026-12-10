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
using System.Diagnostics;
using System.Linq;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using AdbcDrivers.Databricks.Auth;
using AdbcDrivers.Databricks.Http;
using AdbcDrivers.Databricks.Reader;
using AdbcDrivers.Databricks.Reader.CloudFetch;
using AdbcDrivers.Databricks.Telemetry;
using AdbcDrivers.Databricks.Telemetry.TagDefinitions;
using Apache.Arrow;
using Apache.Arrow.Adbc;
using AdbcDrivers.HiveServer2;
using AdbcDrivers.HiveServer2.Hive2;
using AdbcDrivers.HiveServer2.Spark;
using AdbcDrivers.HiveServer2.Thrift;
using Apache.Arrow.Adbc.Tracing;
using Apache.Arrow.Ipc;
using Apache.Hive.Service.Rpc.Thrift;

namespace AdbcDrivers.Databricks
{
    internal class DatabricksConnection : SparkHttpConnection
    {
        internal const string DatabricksDriverName = "ADBC Databricks Driver";
        internal static new readonly string s_assemblyName = ApacheUtility.GetAssemblyName(typeof(DatabricksConnection));
        internal static new readonly string s_assemblyVersion = ApacheUtility.GetAssemblyVersion(typeof(DatabricksConnection));
        internal static readonly string DriverVersion = s_assemblyVersion;

        /// <summary>
        /// The environment variable name that contains the path to the default Databricks configuration file.
        /// Takes precedence over <see cref="DefaultConfigEnvironmentVariable"/> when both are set.
        /// </summary>
        public const string AdbcConfigEnvironmentVariable = "ADBC_DATABRICKS_CONFIG_FILE";

        /// <summary>
        /// The environment variable name that contains the path to the default Databricks configuration file.
        /// </summary>
        public const string DefaultConfigEnvironmentVariable = "DATABRICKS_CONFIG_FILE";

        public const string DefaultInitialSchema = "default";

        internal static readonly Dictionary<string, string> timestampConfig = new Dictionary<string, string>
        {
            { "spark.thriftserver.arrowBasedRowSet.timestampAsString", "false" },
        };
        private bool _applySSPWithQueries = false;
        private bool _enableDirectResults = true;
        private bool _enableMultipleCatalogSupport = true;
        private bool _scopeCurrentCatalog = false;
        private bool _enablePKFK = true;
        private bool _runAsyncInThrift = true;
        private bool _enableComplexDatatypeSupport = false;
        private bool _enableGeospatialSupport;

        // DirectQuery configuration
        internal const long DefaultDirectResultMaxBytes = 10 * 1024 * 1024; // 10MB for direct query results size limit
        private const long DefaultDirectResultMaxRows = 500 * 1000; // upper limit for 10MB result assume smallest 20 Byte column
        private long _directResultMaxBytes = DefaultDirectResultMaxBytes;
        private long _directResultMaxRows = DefaultDirectResultMaxRows;
        private bool _hasExplicitDirectResultMaxBytes = false;
        private bool _scaleDirectResultMaxBytesForCloudFetch = false;
        // CloudFetch configuration
        private const long DefaultMaxBytesPerFile = 20 * 1024 * 1024; // 20MB
        private const int DefaultQueryTimeSeconds = DatabricksConstants.DefaultQueryTimeoutSeconds; // 3 hours (shared with SEA path)
        private bool _useCloudFetch = true;
        private bool _canDecompressLz4 = true;
        private long _maxBytesPerFile = DefaultMaxBytesPerFile;
        private int _cloudFetchParallelDownloads = CloudFetchConfiguration.DefaultParallelDownloads;
        private const long DefaultMaxBytesPerFetchRequest = 400 * 1024 * 1024; // 400MB
        private long _maxBytesPerFetchRequest = DefaultMaxBytesPerFetchRequest;
        private const bool DefaultRetryOnUnavailable = true;
        private const bool DefaultRateLimitRetry = true;
        private const bool DefaultTransportErrorRetry = true;
        private bool _useDescTableExtended = false;
        private bool _enableFastMetadataQuery = false;

        // Trace propagation configuration
        private bool _tracePropagationEnabled = true;
        private string _traceParentHeaderName = "traceparent";
        private bool _traceStateEnabled = false;

        // Identity federation client ID for token exchange
        private string? _identityFederationClientId;

        // Heartbeat interval configuration
        private int _fetchHeartbeatIntervalSeconds = DatabricksConstants.DefaultOperationStatusPollingIntervalSeconds;

        // Request timeout configuration
        private int _operationStatusRequestTimeoutSeconds = DatabricksConstants.DefaultOperationStatusRequestTimeoutSeconds;

        // Default namespace
        private TNamespace? _defaultNamespace;

        // Shared OAuth token provider for connection-wide token caching
        private OAuthClientCredentialsProvider? _oauthTokenProvider;

        // Shared HttpClient for CloudFetch downloads (created once, reused across queries)
        private HttpClient? _cloudFetchHttpClient;

        // Telemetry
        private IConnectionTelemetry _telemetry = NoOpConnectionTelemetry.Instance;
        // Stopwatch covering the connection lifetime; started at construction and used to
        // measure session-open latency for the CREATE_SESSION telemetry event. The wall-clock
        // time between construction and HandleOpenSessionResponse encompasses transport setup
        // and the OpenSession RPC. This is wider than the OpenSession RPC alone (which is
        // what JDBC measures); cross-driver dashboards should account for the difference.
        private readonly Stopwatch _connectionLifetimeStopwatch = Stopwatch.StartNew();
        private bool _sessionOpenTelemetryEmitted;
        private bool _sessionDeleteTelemetryEmitted;
        internal TelemetrySessionContext? TelemetrySession => _telemetry.Session;

        /// <summary>
        /// RecyclableMemoryStreamManager for LZ4 decompression.
        /// If provided by Database, this is shared across all connections for optimal pooling.
        /// If created directly, each connection has its own pool.
        /// </summary>
        internal Microsoft.IO.RecyclableMemoryStreamManager RecyclableMemoryStreamManager { get; }

        /// <summary>
        /// LZ4 buffer pool for decompression.
        /// If provided by Database, this is shared across all connections for optimal pooling.
        /// If created directly, each connection has its own pool.
        /// </summary>
        internal System.Buffers.ArrayPool<byte> Lz4BufferPool { get; }

        public DatabricksConnection(IReadOnlyDictionary<string, string> properties)
            : this(properties, null, null)
        {
        }

        internal DatabricksConnection(
            IReadOnlyDictionary<string, string> properties,
            Microsoft.IO.RecyclableMemoryStreamManager? memoryStreamManager,
            System.Buffers.ArrayPool<byte>? lz4BufferPool)
            : base(properties)
        {
            // Use provided manager (from Database) or create new instance (for direct construction)
            RecyclableMemoryStreamManager = memoryStreamManager ?? new Microsoft.IO.RecyclableMemoryStreamManager();
            // Use provided pool (from Database) or create new instance (for direct construction)
            Lz4BufferPool = lz4BufferPool ?? System.Buffers.ArrayPool<byte>.Create(maxArrayLength: 4 * 1024 * 1024, maxArraysPerBucket: 10);

            ValidateProperties();
        }

        private void LogConnectionProperties(Activity? activity)
        {
            if (activity == null) return;

            foreach (var kvp in Properties)
            {
                string key = kvp.Key;
                string value = kvp.Value;

                // Sanitize sensitive properties - only mask actual credentials/tokens, not configuration
                bool isSensitive = key.IndexOf("password", StringComparison.OrdinalIgnoreCase) >= 0 ||
                                   key.IndexOf("secret", StringComparison.OrdinalIgnoreCase) >= 0 ||
                                   key.IndexOf("token", StringComparison.OrdinalIgnoreCase) >= 0 ||
                                   key.Equals(AdbcOptions.Password, StringComparison.OrdinalIgnoreCase) ||
                                   key.Equals(SparkParameters.Token, StringComparison.OrdinalIgnoreCase) ||
                                   key.Equals(DatabricksParameters.OAuthClientSecret, StringComparison.OrdinalIgnoreCase);

                string logValue = isSensitive ? "***" : value;

                activity.SetTag(key, logValue);
            }
        }

        public override IEnumerable<KeyValuePair<string, object?>>? GetActivitySourceTags(IReadOnlyDictionary<string, string> properties)
        {
            IEnumerable<KeyValuePair<string, object?>>? tags = base.GetActivitySourceTags(properties);
            // TODO: Add any additional tags specific to Databricks connection
            //tags ??= [];
            //tags.Concat([new("key", "value")]);
            return tags;
        }

        private void ValidateProperties()
        {
            _enablePKFK = PropertyHelper.GetBooleanPropertyWithValidation(Properties, DatabricksParameters.EnablePKFK, _enablePKFK);
            _enableMultipleCatalogSupport = PropertyHelper.GetBooleanPropertyWithValidation(Properties, DatabricksParameters.EnableMultipleCatalogSupport, _enableMultipleCatalogSupport);
            _scopeCurrentCatalog = PropertyHelper.GetBooleanPropertyWithValidation(Properties, DatabricksParameters.ScopeCurrentCatalog, _scopeCurrentCatalog);
            _applySSPWithQueries = PropertyHelper.GetBooleanPropertyWithValidation(Properties, DatabricksParameters.ApplySSPWithQueries, _applySSPWithQueries);
            _enableDirectResults = PropertyHelper.GetBooleanPropertyWithValidation(Properties, DatabricksParameters.EnableDirectResults, _enableDirectResults);
            _scaleDirectResultMaxBytesForCloudFetch = PropertyHelper.GetBooleanPropertyWithValidation(Properties, DatabricksParameters.ScaleDirectResultMaxBytesForCloudFetch, _scaleDirectResultMaxBytesForCloudFetch);

            if (Properties.TryGetValue(DatabricksParameters.DirectResultMaxBytes, out string? directResultMaxBytesStr))
            {
                try
                {
                    long directResultMaxBytesValue = ParseBytesWithUnits(directResultMaxBytesStr);
                    if (directResultMaxBytesValue <= 0)
                    {
                        throw new ArgumentOutOfRangeException(
                            nameof(Properties),
                            directResultMaxBytesValue,
                            $"Parameter '{DatabricksParameters.DirectResultMaxBytes}' value must be a positive integer.");
                    }
                    _directResultMaxBytes = directResultMaxBytesValue;
                    _hasExplicitDirectResultMaxBytes = true;
                }
                catch (FormatException)
                {
                    throw new ArgumentException($"Parameter '{DatabricksParameters.DirectResultMaxBytes}' value '{directResultMaxBytesStr}' could not be parsed. Valid formats: number with optional unit suffix (B, KB, MB, GB). Examples: '10MB', '80MB', '10485760'.");
                }
            }

            // Parse CloudFetch options from connection properties
            _useCloudFetch = PropertyHelper.GetBooleanPropertyWithValidation(Properties, DatabricksParameters.UseCloudFetch, _useCloudFetch);
            _canDecompressLz4 = PropertyHelper.GetBooleanPropertyWithValidation(Properties, DatabricksParameters.CanDecompressLz4, _canDecompressLz4);
            _cloudFetchParallelDownloads = PropertyHelper.GetPositiveIntPropertyWithValidation(Properties, DatabricksParameters.CloudFetchParallelDownloads, _cloudFetchParallelDownloads);
            _useDescTableExtended = PropertyHelper.GetBooleanPropertyWithValidation(Properties, DatabricksParameters.UseDescTableExtended, _useDescTableExtended);
            _enableFastMetadataQuery = PropertyHelper.GetBooleanPropertyWithValidation(Properties, DatabricksParameters.EnableFastMetadataQuery, _enableFastMetadataQuery);
            _runAsyncInThrift = PropertyHelper.GetBooleanPropertyWithValidation(Properties, DatabricksParameters.EnableRunAsyncInThriftOp, _runAsyncInThrift);
            _enableComplexDatatypeSupport = PropertyHelper.GetBooleanPropertyWithValidation(Properties, DatabricksParameters.EnableComplexDatatypeSupport, _enableComplexDatatypeSupport);
            _enableGeospatialSupport = PropertyHelper.GetBooleanPropertyWithValidation(Properties, DatabricksParameters.EnableGeospatialSupport, _enableGeospatialSupport);

            if (Properties.ContainsKey(DatabricksParameters.MaxBytesPerFile))
            {
                _maxBytesPerFile = PropertyHelper.GetPositiveLongPropertyWithValidation(Properties, DatabricksParameters.MaxBytesPerFile, _maxBytesPerFile);
            }

            if (Properties.TryGetValue(DatabricksParameters.MaxBytesPerFetchRequest, out string? maxBytesPerFetchRequestStr))
            {
                try
                {
                    long maxBytesPerFetchRequestValue = ParseBytesWithUnits(maxBytesPerFetchRequestStr);
                    if (maxBytesPerFetchRequestValue < 0)
                    {
                        throw new ArgumentOutOfRangeException(
                            nameof(Properties),
                            maxBytesPerFetchRequestValue,
                            $"Parameter '{DatabricksParameters.MaxBytesPerFetchRequest}' value must be a non-negative integer. Use 0 for no limit.");
                    }
                    _maxBytesPerFetchRequest = maxBytesPerFetchRequestValue;
                }
                catch (FormatException)
                {
                    throw new ArgumentException($"Parameter '{DatabricksParameters.MaxBytesPerFetchRequest}' value '{maxBytesPerFetchRequestStr}' could not be parsed. Valid formats: number with optional unit suffix (B, KB, MB, GB). Examples: '400MB', '1024KB', '1073741824'.");
                }
            }

            // Parse default namespace
            string? defaultCatalog = null;
            string? defaultSchema = null;
            // only if enableMultipleCatalogSupport is true, do we supply catalog from connection properties
            if (_enableMultipleCatalogSupport)
            {
                Properties.TryGetValue(AdbcOptions.Connection.CurrentCatalog, out defaultCatalog);
            }
            Properties.TryGetValue(AdbcOptions.Connection.CurrentDbSchema, out defaultSchema);

            // This maintains backward compatibility with older workspaces, where the Hive metastore was accessed via the spark catalog name.
            // In newer DBR versions with Unity Catalog, the default catalog is typically hive_metastore.
            // Passing null here allows the runtime to fall back to the workspace-defined default catalog for the session.
            defaultCatalog = HandleSparkCatalog(defaultCatalog);
            var ns = new TNamespace();

            ns.SchemaName = string.IsNullOrWhiteSpace(defaultSchema) ? DefaultInitialSchema : defaultSchema;

            if (!string.IsNullOrWhiteSpace(defaultCatalog))
                ns.CatalogName = defaultCatalog!;
            _defaultNamespace = ns;

            // Parse trace propagation options
            _tracePropagationEnabled = PropertyHelper.GetBooleanPropertyWithValidation(Properties, DatabricksParameters.TracePropagationEnabled, _tracePropagationEnabled);
            if (Properties.TryGetValue(DatabricksParameters.TraceParentHeaderName, out string? traceParentHeaderName))
            {
                if (!string.IsNullOrWhiteSpace(traceParentHeaderName))
                {
                    _traceParentHeaderName = traceParentHeaderName;
                }
                else
                {
                    throw new ArgumentException($"Parameter '{DatabricksParameters.TraceParentHeaderName}' cannot be empty.");
                }
            }
            _traceStateEnabled = PropertyHelper.GetBooleanPropertyWithValidation(Properties, DatabricksParameters.TraceStateEnabled, _traceStateEnabled);

            if (!Properties.ContainsKey(ApacheParameters.QueryTimeoutSeconds))
            {
                // Default QueryTimeSeconds in Hive2Connection is only 60s, which is too small for lots of long running query
                QueryTimeoutSeconds = DefaultQueryTimeSeconds;
            }

            if (Properties.TryGetValue(DatabricksParameters.IdentityFederationClientId, out string? identityFederationClientId))
            {
                _identityFederationClientId = identityFederationClientId;
            }

            if (Properties.ContainsKey(DatabricksParameters.FetchHeartbeatInterval))
            {
                _fetchHeartbeatIntervalSeconds = PropertyHelper.GetPositiveIntPropertyWithValidation(Properties, DatabricksParameters.FetchHeartbeatInterval, _fetchHeartbeatIntervalSeconds);
            }

            if (Properties.ContainsKey(DatabricksParameters.OperationStatusRequestTimeout))
            {
                _operationStatusRequestTimeoutSeconds = PropertyHelper.GetPositiveIntPropertyWithValidation(Properties, DatabricksParameters.OperationStatusRequestTimeout, _operationStatusRequestTimeoutSeconds);
            }
        }

        /// <summary>
        /// Gets whether server side properties should be applied using queries.
        /// </summary>
        internal bool ApplySSPWithQueries => _applySSPWithQueries;

        /// <summary>
        /// Gets whether direct results are enabled.
        /// </summary>
        internal bool EnableDirectResults => _enableDirectResults;

        /// <inheritdoc/>
        protected internal override bool TrySetGetDirectResults(IRequest request)
        {
            return TrySetGetDirectResults(request, _maxBytesPerFetchRequest);
        }

        /// <summary>
        /// Sets <see cref="IRequest.GetDirectResults"/> when direct results are enabled, scaling
        /// <c>MaxBytes</c> for CloudFetch <see cref="TExecuteStatementReq"/> requests when
        /// <see cref="ScaleDirectResultMaxBytesForCloudFetch"/> is enabled and no explicit
        /// <see cref="DatabricksParameters.DirectResultMaxBytes"/> override was configured.
        /// </summary>
        internal bool TrySetGetDirectResults(IRequest request, long maxBytesPerFetchRequest)
        {
            if (EnableDirectResults)
            {
                long maxBytes = _directResultMaxBytes;
                if (_scaleDirectResultMaxBytesForCloudFetch
                    && !_hasExplicitDirectResultMaxBytes
                    && request is TExecuteStatementReq execReq
                    && execReq.CanDownloadResult)
                {
                    long effectiveMaxBytesPerFile = execReq.__isset.maxBytesPerFile && execReq.MaxBytesPerFile > 0
                        ? execReq.MaxBytesPerFile
                        : _maxBytesPerFile;
                    maxBytes = ComputeCloudFetchDirectResultMaxBytes(
                        _cloudFetchParallelDownloads,
                        effectiveMaxBytesPerFile,
                        maxBytesPerFetchRequest);
                }

                request.GetDirectResults = new()
                {
                    MaxRows = _directResultMaxRows,
                    MaxBytes = maxBytes
                };
                return true;
            }
            return false;
        }

        /// <summary>
        /// Computes <c>GetDirectResults.MaxBytes</c> for CloudFetch queries as
        /// <c>clamp((parallelDownloads + 1) * maxBytesPerFile, 10MB, maxBytesPerFetchRequest)</c>.
        /// Sizes the initial direct-result link batch to saturate all parallel download slots on the
        /// first wave without signing unnecessary extra links synchronously inside ExecuteStatement.
        /// Never returns 0 (the server treats MaxBytes=0 as an empty direct result set with
        /// HasMoreRows=true, breaking CloudFetch detection).
        /// </summary>
        internal static long ComputeCloudFetchDirectResultMaxBytes(
            int parallelDownloads,
            long maxBytesPerFile,
            long maxBytesPerFetchRequest)
        {
            long lowerBound = DefaultDirectResultMaxBytes;
            long upperBound = maxBytesPerFetchRequest > 0
                ? Math.Max(lowerBound, maxBytesPerFetchRequest)
                : long.MaxValue;

            if (parallelDownloads <= 0 || maxBytesPerFile <= 0)
            {
                return lowerBound;
            }

            long multiplier = (long)parallelDownloads + 1L;
            long desired = multiplier > long.MaxValue / maxBytesPerFile
                ? long.MaxValue
                : multiplier * maxBytesPerFile;

            if (desired < lowerBound)
            {
                return lowerBound;
            }

            return desired > upperBound ? upperBound : desired;
        }

        /// <summary>
        /// Gets the maximum bytes per fetch block for directResult
        /// </summary>
        internal long DirectResultMaxBytes => _directResultMaxBytes;

        /// <summary>
        /// Gets whether CloudFetch direct-result MaxBytes scaling is enabled.
        /// </summary>
        internal bool ScaleDirectResultMaxBytesForCloudFetch => _scaleDirectResultMaxBytesForCloudFetch;

        /// <summary>
        /// Gets the maximum rows per fetch block for directResult
        /// </summary>
        internal long DirectResultMaxRows => _directResultMaxRows;

        /// <summary>
        /// Gets whether CloudFetch is enabled.
        /// </summary>
        internal bool UseCloudFetch => _useCloudFetch;

        /// <summary>
        /// Gets whether LZ4 decompression is enabled.
        /// </summary>
        internal bool CanDecompressLz4 => _canDecompressLz4;

        /// <summary>
        /// Gets the maximum bytes per file for CloudFetch.
        /// </summary>
        internal long MaxBytesPerFile => _maxBytesPerFile;

        /// <summary>
        /// Gets the maximum bytes per fetch request.
        /// </summary>
        internal long MaxBytesPerFetchRequest => _maxBytesPerFetchRequest;

        /// <summary>
        /// Gets the default namespace to use for SQL queries.
        /// </summary>
        internal TNamespace? DefaultNamespace => _defaultNamespace;

        /// <summary>
        /// Whether statement-level catalog scoping (adbc.databricks.scope_current_catalog) is opted in.
        /// </summary>
        internal bool ScopeCurrentCatalog => _scopeCurrentCatalog;

        // The session's current catalog, so a statement-level USE CATALOG (see
        // DatabricksStatement.EnsureCatalogScopedAsync) is issued only when the target differs —
        // matching the ODBC driver, which issues USE CATALOG on change, not per query. Seeded once
        // from the open-time namespace (UpdateCurrentCatalog, called at session open) and thereafter
        // mutated only by a USE CATALOG the driver itself issues; a user's own USE CATALOG in
        // native SQL is not observed (accepted, opt-in-only staleness). Volatile for cross-thread
        // visibility on a shared connection.
        private string? _currentCatalog;

        /// <summary>
        /// The session's current catalog, seeded from the open-time namespace and updated whenever
        /// the driver issues a USE CATALOG on this connection.
        /// </summary>
        internal string? CurrentCatalog => Volatile.Read(ref _currentCatalog);

        /// <summary>
        /// Records the session's current catalog — both the one-time seed from the open-time
        /// namespace and each subsequent change after the driver issues a USE CATALOG, so a
        /// statement skips a redundant USE CATALOG to the catalog already in effect.
        /// </summary>
        internal void UpdateCurrentCatalog(string? catalog) => Volatile.Write(ref _currentCatalog, HandleSparkCatalog(catalog));

        /// <summary>
        /// Gets the heartbeat interval in seconds for long-running operations.
        /// </summary>
        internal int FetchHeartbeatIntervalSeconds => _fetchHeartbeatIntervalSeconds;

        /// <summary>
        /// Gets the request timeout in seconds for operation status polling requests.
        /// </summary>
        internal int OperationStatusRequestTimeoutSeconds => _operationStatusRequestTimeoutSeconds;

        /// <summary>
        /// Gets whether multiple catalog is supported
        /// </summary>
        internal bool EnableMultipleCatalogSupport => _enableMultipleCatalogSupport;

        /// <summary>
        /// Check if current connection can use `DESC TABLE EXTENDED` query
        /// </summary>
        internal bool CanUseDescTableExtended => _useDescTableExtended && ServerProtocolVersion != null && FeatureVersionNegotiator.SupportsDESCTableExtended(ServerProtocolVersion.Value);

        private static readonly System.Text.RegularExpressions.Regex s_warehousePathPattern =
            new System.Text.RegularExpressions.Regex(@"^/sql/1\.0/(warehouses|endpoints)/[^/]+/?$");

        /// <summary>
        /// True when the configured connection path targets a DBSQL warehouse
        /// (/sql/1.0/warehouses/{id} or /sql/1.0/endpoints/{id}). False for general
        /// clusters (/sql/protocolv1/o/{orgId}/{clusterId}) or when no path is set.
        /// </summary>
        internal bool IsWarehousePath
        {
            get
            {
                string? path = null;
                if (Properties.TryGetValue(SparkParameters.Path, out string? rawPath) && !string.IsNullOrEmpty(rawPath))
                {
                    path = rawPath;
                    // Only the raw-Path branch can carry a query string; Uri.AbsolutePath strips it.
                    int q = path!.IndexOf('?');
                    if (q >= 0) path = path.Substring(0, q);
                }
                else if (Properties.TryGetValue(AdbcOptions.Uri, out string? uri)
                    && !string.IsNullOrEmpty(uri)
                    && Uri.TryCreate(uri, UriKind.Absolute, out Uri? parsedUri))
                {
                    path = parsedUri.AbsolutePath;
                }

                return !string.IsNullOrEmpty(path) && s_warehousePathPattern.IsMatch(path!);
            }
        }

        /// <summary>
        /// True when the driver should opt into the fast metadata query path. Requires
        /// both the connection flag and a DBSQL warehouse path; otherwise false.
        /// See <see cref="DatabricksParameters.EnableFastMetadataQuery"/>.
        /// </summary>
        internal bool UseFastMetadataQuery => _enableFastMetadataQuery && IsWarehousePath;

        /// <summary>
        /// Gets whether PK/FK metadata call is enabled
        /// </summary>
        public bool EnablePKFK => _enablePKFK;

        /// <summary>
        /// Enable RunAsync flag in Thrift Operation
        /// </summary>
        public bool RunAsyncInThrift => _runAsyncInThrift;

        /// <summary>
        /// Whether to return complex types as native Arrow types (true) or JSON strings (false).
        /// </summary>
        internal bool EnableComplexDatatypeSupport => _enableComplexDatatypeSupport;

        /// <summary>
        /// Whether to return GeoArrow WKB values for GEOMETRY / GEOGRAPHY.
        /// </summary>
        internal bool EnableGeospatialSupport => _enableGeospatialSupport;

        /// <summary>
        /// Gets a value indicating whether to retry requests that receive retryable responses (408, 502, 503, 504) .
        /// </summary>
        protected bool TemporarilyUnavailableRetry { get; private set; } = DefaultRetryOnUnavailable;

        /// <summary>
        /// Gets the maximum total time in seconds to retry retryable responses (408, 502, 503, 504) before failing.
        /// </summary>
        protected int TemporarilyUnavailableRetryTimeout { get; private set; } = DatabricksConstants.DefaultTemporarilyUnavailableRetryTimeout;

        /// <summary>
        /// Gets a value indicating whether to retry requests that receive HTTP 429 responses.
        /// </summary>
        protected bool RateLimitRetry { get; private set; } = DefaultRateLimitRetry;

        /// <summary>
        /// Gets the number of seconds to wait before stopping an attempt to retry HTTP 429 responses.
        /// </summary>
        protected int RateLimitRetryTimeout { get; private set; } = DatabricksConstants.DefaultRateLimitRetryTimeout;

        /// <summary>
        /// Gets a value indicating whether to retry requests that fail due to transport-level errors.
        /// </summary>
        protected bool TransportErrorRetry { get; private set; } = DefaultTransportErrorRetry;

        /// <summary>
        /// Gets the per-request timeout in seconds to detect dead connections.
        /// </summary>
        protected int HttpRequestTimeout { get; private set; } = DatabricksConstants.DefaultHttpRequestTimeout;

        protected override HttpMessageHandler CreateHttpHandler()
        {
            HttpMessageHandler baseHandler = base.CreateHttpHandler();
            HttpMessageHandler baseAuthHandler = HiveServer2TlsImpl.NewHttpClientHandler(TlsOptions, _proxyConfigurator);

            var config = new HttpHandlerFactory.HandlerConfig
            {
                BaseHandler = baseHandler,
                BaseAuthHandler = baseAuthHandler,
                Properties = Properties,
                Host = GetHost(),
                ActivityTracer = this,
                TracePropagationEnabled = _tracePropagationEnabled,
                TraceParentHeaderName = _traceParentHeaderName,
                TraceStateEnabled = _traceStateEnabled,
                IdentityFederationClientId = _identityFederationClientId,
                TemporarilyUnavailableRetry = TemporarilyUnavailableRetry,
                TemporarilyUnavailableRetryTimeout = TemporarilyUnavailableRetryTimeout,
                RateLimitRetry = RateLimitRetry,
                RateLimitRetryTimeout = RateLimitRetryTimeout,
                TransportErrorRetry = TransportErrorRetry,
                HttpRequestTimeout = HttpRequestTimeout,
                TimeoutMinutes = 1,
                AddThriftErrorHandler = true
            };

            var result = HttpHandlerFactory.CreateHandlersWithTokenProvider(config);
            _oauthTokenProvider = result.TokenProvider;
            return result.Handler;
        }

        protected override bool GetObjectsPatternsRequireLowerCase => true;

        protected override string DriverName => DatabricksDriverName;
        protected override string ProductVersionDefault => DriverVersion;

        /// <summary>
        /// Overrides GetObjects to emit telemetry with appropriate operation type based on depth.
        /// </summary>
        public override IArrowArrayStream GetObjects(
            GetObjectsDepth depth,
            string? catalogPattern,
            string? dbSchemaPattern,
            string? tableNamePattern,
            IReadOnlyList<string>? tableTypes,
            string? columnNamePattern)
        {
            var operationType = depth switch
            {
                GetObjectsDepth.Catalogs => Telemetry.Proto.Operation.Types.Type.ListCatalogs,
                GetObjectsDepth.DbSchemas => Telemetry.Proto.Operation.Types.Type.ListSchemas,
                GetObjectsDepth.Tables => Telemetry.Proto.Operation.Types.Type.ListTables,
                GetObjectsDepth.All => Telemetry.Proto.Operation.Types.Type.ListColumns,
                _ => Telemetry.Proto.Operation.Types.Type.Unspecified
            };

            // Empty (non-null) tableTypes → match no table types (zero rows); null →
            // all. This is enforced by the shared HiveServer2 base (see
            // adbc-drivers/hiveserver2#83), which short-circuits an empty filter before
            // the RPC. No Databricks-layer handling is required.
            return this.TraceActivity(activity =>
                _telemetry.ExecuteWithMetadataTelemetry(
                    operationType,
                    () => base.GetObjects(depth, catalogPattern, dbSchemaPattern, tableNamePattern, tableTypes, columnNamePattern),
                    activity));
        }

        /// <summary>
        /// Overrides GetTableTypes to emit telemetry with LIST_TABLE_TYPES operation type.
        /// </summary>
        public override IArrowArrayStream GetTableTypes()
        {
            return this.TraceActivity(activity =>
                _telemetry.ExecuteWithMetadataTelemetry(
                    Telemetry.Proto.Operation.Types.Type.ListTableTypes,
                    () => base.GetTableTypes(),
                    activity));
        }

        internal override IArrowArrayStream NewReader<T>(T statement, Schema schema, IResponse response, TGetResultSetMetadataResp? metadataResp = null)
        {
            bool isLz4Compressed = false;

            DatabricksStatement? databricksStatement = statement as DatabricksStatement;

            if (databricksStatement == null)
            {
                throw new InvalidOperationException("Cannot obtain a reader for Databricks");
            }

            if (metadataResp != null && metadataResp.__isset.lz4Compressed)
            {
                isLz4Compressed = metadataResp.Lz4Compressed;
            }

            // Capture statement ID from server response for telemetry
            if (response.OperationHandle?.OperationId?.Guid != null)
            {
                databricksStatement.StatementId = new Guid(response.OperationHandle.OperationId.Guid).ToString();
            }

            // Reuse the shared CloudFetch HttpClient (created once per connection, disposed with connection)
            _cloudFetchHttpClient ??= HttpClientFactory.CreateCloudFetchHttpClient(Properties);
            // Forward the in-flight per-statement telemetry context so the operation status poller
            // can populate n_operation_status_calls and operation_status_latency_millis (PECO-2992).
            return new DatabricksCompositeReader(
                databricksStatement,
                schema,
                response,
                isLz4Compressed,
                _cloudFetchHttpClient,
                telemetryContext: databricksStatement.PendingTelemetryContext);
        }

        internal override SchemaParser SchemaParser => new DatabricksSchemaParser();

        public override AdbcStatement CreateStatement()
        {
            DatabricksStatement statement = new DatabricksStatement(this);
            return statement;
        }

        protected override TOpenSessionReq CreateSessionRequest()
        {
            return this.TraceActivity(activity =>
            {
                // Log driver information at the beginning of the connection
                activity?.AddEvent("connection.driver.info", [
                    new("driver.name", "Apache Arrow ADBC Databricks Driver"),
                    new("driver.version", s_assemblyVersion),
                    new("driver.assembly", s_assemblyName)
                ]);

                // Add telemetry tags for driver version and environment
                activity?.SetTag(ConnectionOpenEvent.DriverVersion, s_assemblyVersion);
                activity?.SetTag(ConnectionOpenEvent.DriverOS, GetOperatingSystemInfo());
                activity?.SetTag(ConnectionOpenEvent.DriverRuntime, GetRuntimeInfo());

                // Log connection properties (sanitize sensitive values)
                LogConnectionProperties(activity);

                var req = new TOpenSessionReq
                {
                    Client_protocol = TProtocolVersion.SPARK_CLI_SERVICE_PROTOCOL_V7,
                    Client_protocol_i64 = (long)TProtocolVersion.SPARK_CLI_SERVICE_PROTOCOL_V7,
                    CanUseMultipleCatalogs = _enableMultipleCatalogSupport,
                };

                // Log OpenSession request details
                activity?.SetTag("connection.client_protocol", req.Client_protocol.ToString());

                // Set default namespace if available
                if (_defaultNamespace != null)
                {
                    req.InitialNamespace = _defaultNamespace;
                    activity?.SetTag("connection.initial_namespace.catalog", _defaultNamespace.CatalogName ?? "(none)");
                    activity?.SetTag("connection.initial_namespace.schema", _defaultNamespace.SchemaName ?? "(none)");
                }
                req.Configuration = new Dictionary<string, string>();
                // merge timestampConfig with serverSideProperties
                foreach (var kvp in timestampConfig)
                {
                    req.Configuration[kvp.Key] = kvp.Value;
                }
                // If not using queries to set server-side properties, include them in Configuration
                if (!_applySSPWithQueries)
                {
                    var serverSideProperties = GetServerSideProperties(activity);
                    foreach (var property in serverSideProperties)
                    {
                        req.Configuration[property.Key] = property.Value;
                    }
                }

                activity?.SetTag("connection.configuration_count", req.Configuration.Count);

                return req;
            });
        }

        protected override async Task HandleOpenSessionResponse(TOpenSessionResp? session, Activity? activity = default)
        {

            await base.HandleOpenSessionResponse(session, activity);

            if (session == null)
            {
                activity?.SetTag("error.type", "NullSessionResponse");
                return;
            }

            var version = session.ServerProtocolVersion;

            // Log server protocol version
            activity?.SetTag("connection.server_protocol_version", version.ToString());

            // Validate it's a Databricks server
            if (!FeatureVersionNegotiator.IsDatabricksProtocolVersion(version))
            {
                var exception = new DatabricksException("Attempted to use databricks driver with a non-databricks server");
                activity?.AddException(exception, [
                    new("error.type", "InvalidServerProtocol")
                ]);
                throw exception;
            }

            // Log protocol version capabilities (what the server supports)
            bool protocolSupportsPKFK = FeatureVersionNegotiator.SupportsPKFK(version);
            bool protocolSupportsDescTableExtended = FeatureVersionNegotiator.SupportsDESCTableExtended(version);

            activity?.SetTag("connection.protocol.supports_pk_fk", protocolSupportsPKFK);
            activity?.SetTag("connection.protocol.supports_desc_table_extended", protocolSupportsDescTableExtended);

            // Apply protocol constraints to user settings
            bool pkfkBefore = _enablePKFK;
            _enablePKFK = _enablePKFK && protocolSupportsPKFK;

            if (pkfkBefore && !_enablePKFK)
            {
                activity?.SetTag("connection.feature_downgrade.pk_fk", true);
                activity?.SetTag("connection.feature_downgrade.pk_fk.reason", "Protocol version does not support PK/FK");
            }

            // Handle multiple catalog support from server response
            _enableMultipleCatalogSupport = session.__isset.canUseMultipleCatalogs ? session.CanUseMultipleCatalogs : false;

            // Log final feature flags as tags
            activity?.SetTag("connection.feature.enable_pk_fk", _enablePKFK);
            activity?.SetTag("connection.feature.enable_multiple_catalog_support", _enableMultipleCatalogSupport);
            activity?.SetTag("connection.feature.enable_direct_results", _enableDirectResults);
            activity?.SetTag("connection.feature.use_cloud_fetch", _useCloudFetch);
            activity?.SetTag("connection.feature.use_desc_table_extended", _useDescTableExtended);
            activity?.SetTag("connection.feature.enable_run_async_in_thrift_op", _runAsyncInThrift);

            // Add telemetry tags for feature flags
            activity?.SetTag(ConnectionOpenEvent.FeatureCloudFetch, _useCloudFetch);
            activity?.SetTag(ConnectionOpenEvent.FeatureLz4, _canDecompressLz4);

            // Handle default namespace
            if (session.__isset.initialNamespace)
            {
                _defaultNamespace = session.InitialNamespace;
                activity?.AddEvent("connection.namespace.set_from_server", [
                    new("catalog", _defaultNamespace.CatalogName ?? "(none)"),
                    new("schema", _defaultNamespace.SchemaName ?? "(none)")
                ]);
            }
            else if (_defaultNamespace != null && !string.IsNullOrEmpty(_defaultNamespace.SchemaName))
            {
                // catalog in namespace is introduced when SET CATALOG is introduced, so we don't need to fallback
                // server version is too old. Explicitly set the schema using queries
                activity?.AddEvent("connection.namespace.fallback_to_use_schema", [
                    new("schema_name", _defaultNamespace.SchemaName),
                    new("reason", "Server does not support initialNamespace in OpenSessionResp")
                ]);
                await SetSchema(_defaultNamespace.SchemaName);
            }

            // Seed the current-catalog tracker from the open-time namespace so statement-level
            // catalog scoping (EnsureCatalogScopedAsync) issues USE CATALOG only on a genuine change.
            UpdateCurrentCatalog(_defaultNamespace?.CatalogName);

            // Initialize telemetry after successful session creation
            InitializeTelemetry(activity);

            EmitCreateSessionTelemetry(activity);
        }

        /// <summary>
        /// Emits the CREATE_SESSION telemetry event. Internal so unit tests can call this
        /// directly after injecting a fake <see cref="IConnectionTelemetry"/> via the
        /// <see cref="TelemetryForTesting"/> seam, without needing to drive a full Thrift
        /// session-open RPC.
        /// </summary>
        internal void EmitCreateSessionTelemetry(Activity? activity = null)
        {
            try
            {
                long elapsedMs = _connectionLifetimeStopwatch.ElapsedMilliseconds;
                _telemetry.EmitOperationTelemetry(
                    Telemetry.Proto.Operation.Types.Type.CreateSession,
                    Telemetry.Proto.Statement.Types.Type.Unspecified,
                    statementId: null,
                    elapsedMs: elapsedMs,
                    error: null);
                _sessionOpenTelemetryEmitted = true;
            }
            catch (Exception ex)
            {
                activity?.AddEvent(new ActivityEvent("telemetry.emit.error",
                    tags: new ActivityTagsCollection
                    {
                        { "error.type", ex.GetType().Name },
                        { "error.message", ex.Message },
                        { "operation_type", "CREATE_SESSION" }
                    }));
            }
        }

        /// <summary>
        /// Test seam allowing unit tests to substitute a fake <see cref="IConnectionTelemetry"/>
        /// so they can verify the production code calls <c>EmitOperationTelemetry</c> at the
        /// right lifecycle hooks. Production code never sets this property.
        /// </summary>
        internal IConnectionTelemetry TelemetryForTesting
        {
            get => _telemetry;
            set => _telemetry = value;
        }

        /// <summary>
        /// Initializes telemetry via the ConnectionTelemetry factory.
        /// Returns NoOpConnectionTelemetry if telemetry is disabled or initialization fails.
        /// </summary>
        private void InitializeTelemetry(Activity? activity = null)
        {
            // Convert TSessionHandle -> string at the transport boundary so
            // ConnectionTelemetry.Create stays transport-agnostic. SEA will pass its
            // server-assigned session id string directly.
            //
            // Wrap the byte[] -> Guid conversion locally: `new Guid(byte[])` throws
            // ArgumentException on a wrong-length array, and that must not propagate
            // to connection-open.
            //
            // Behavior on conversion failure: sessionId stays empty, and
            // ConnectionTelemetry.Create maps that to SessionId = null on a live
            // TelemetrySessionContext (see ConnectionTelemetry.cs ~L133). Telemetry
            // remains enabled — only the session-id field is unset. This is a small,
            // deliberate behavior change from pre-refactor, where the same conversion
            // sat inside Create's outer try/catch and a bad GUID returned the NoOp
            // telemetry instance. Both paths keep the *connection* fail-open; the new
            // path additionally keeps telemetry on so we still emit driver_connection_params,
            // driver_system_configuration, and error events for the affected session.
            string sessionId = string.Empty;
            try
            {
                if (SessionHandle?.SessionId?.Guid != null)
                {
                    sessionId = new Guid(SessionHandle.SessionId.Guid).ToString();
                }
            }
            catch
            {
                // Intentionally swallowed. Leaves sessionId = string.Empty, which
                // Create maps to SessionId = null on a live ConnectionTelemetry.
                // See block comment above for the deliberate behavior choice.
            }

            _telemetry = Telemetry.ConnectionTelemetry.Create(
                properties: Properties,
                host: GetHost(),
                assemblyVersion: s_assemblyVersion,
                oauthTokenProvider: _oauthTokenProvider,
                sessionId: sessionId,
                mode: Telemetry.Proto.DriverMode.Types.Type.Thrift,
                enableDirectResults: _enableDirectResults,
                enableComplexDatatypeSupport: _enableComplexDatatypeSupport,
                connectTimeoutMilliseconds: ConnectTimeoutMilliseconds,
                activity: activity,
                enableGeospatialSupport: _enableGeospatialSupport);
        }

        // Since Databricks Namespace was introduced in newer versions, we fallback to USE SCHEMA to set default schema
        // in case the server version is too old.
        private async Task SetSchema(string schemaName)
        {
            using var statement = new DatabricksStatement(this);
            statement.SqlQuery = $"USE {schemaName}";
            statement.IsInternalCall = true; // Mark as internal driver operation
            await statement.ExecuteUpdateAsync();
        }

        /// <summary>
        /// Gets a dictionary of server-side properties extracted from connection properties.
        /// Only includes properties with valid property names (letters, numbers, dots, and underscores).
        /// Invalid property names are logged to the activity trace and filtered out.
        /// </summary>
        /// <param name="activity">Optional activity for tracing filtered properties.</param>
        /// <returns>Dictionary of server-side properties with prefix removed from keys and invalid names filtered out.</returns>
        private Dictionary<string, string> GetServerSideProperties(Activity? activity = null)
        {
            var result = new Dictionary<string, string>();

            foreach (var property in Properties.Where(p => p.Key.ToLowerInvariant().StartsWith(DatabricksParameters.ServerSidePropertyPrefix)))
            {
                string propertyName = property.Key.Substring(DatabricksParameters.ServerSidePropertyPrefix.Length);

                if (!IsValidPropertyName(propertyName))
                {
                    activity?.AddEvent("connection.server_side_property.filtered", [
                        new("property_name", propertyName),
                        new("reason", "Invalid property name format")
                    ]);
                    continue;
                }

                result[propertyName] = property.Value;
            }

            return result;
        }

        /// <summary>
        /// Applies server-side properties by executing "set key=value" queries.
        /// </summary>
        /// <returns>A task representing the asynchronous operation.</returns>
        public async Task ApplyServerSidePropertiesAsync()
        {
            await this.TraceActivityAsync(async activity =>
            {
                if (!_applySSPWithQueries)
                {
                    return;
                }

                var serverSideProperties = GetServerSideProperties(activity);

                if (serverSideProperties.Count == 0)
                {
                    return;
                }

                activity?.SetTag("connection.server_side_properties.count", serverSideProperties.Count);

                using var statement = new DatabricksStatement(this);
                statement.IsInternalCall = true; // Mark driver-initiated SET statements as internal

                foreach (var property in serverSideProperties)
                {
                    string escapedValue = EscapeSqlString(property.Value);
                    string query = $"SET {property.Key}={escapedValue}";
                    statement.SqlQuery = query;

                    try
                    {
                        await statement.ExecuteUpdateAsync();
                    }
                    catch (Exception ex)
                    {
                        activity?.AddEvent("connection.server_side_property.set_failed", [
                            new("property_name", property.Key),
                            new("error_message", ex.Message)
                        ]);
                    }
                }
            });
        }

        internal bool IsValidPropertyName(string propertyName)
        {
            // Allow property names with letters, numbers, dots, and underscores
            // Examples: spark.sql.adaptive.enabled, spark.executor.instances, my_property123
            return System.Text.RegularExpressions.Regex.IsMatch(
                propertyName,
                @"^[a-zA-Z0-9_.]+$");
        }

        private string EscapeSqlString(string value)
        {
            return "`" + value.Replace("`", "``") + "`";
        }

        /// <summary>
        /// Parses a byte value that may include unit suffixes (B, KB, MB, GB).
        /// </summary>
        /// <param name="value">The value to parse, e.g., "400MB", "1024KB", "1073741824"</param>
        /// <returns>The value in bytes</returns>
        /// <exception cref="FormatException">Thrown when the value cannot be parsed</exception>
        internal static long ParseBytesWithUnits(string value)
        {
            if (string.IsNullOrWhiteSpace(value))
            {
                throw new FormatException("Value cannot be null or empty");
            }

            value = value.Trim().ToUpperInvariant();

            // Check for unit suffixes
            long multiplier = 1;
            string numberPart = value;

            if (value.EndsWith("GB"))
            {
                multiplier = 1024L * 1024L * 1024L;
                numberPart = value.Substring(0, value.Length - 2);
            }
            else if (value.EndsWith("MB"))
            {
                multiplier = 1024L * 1024L;
                numberPart = value.Substring(0, value.Length - 2);
            }
            else if (value.EndsWith("KB"))
            {
                multiplier = 1024L;
                numberPart = value.Substring(0, value.Length - 2);
            }
            else if (value.EndsWith("B"))
            {
                multiplier = 1L;
                numberPart = value.Substring(0, value.Length - 1);
            }

            if (!long.TryParse(numberPart.Trim(), out long number))
            {
                throw new FormatException($"Invalid number format: {numberPart}");
            }

            try
            {
                return checked(number * multiplier);
            }
            catch (OverflowException)
            {
                throw new FormatException($"Value {value} results in overflow when converted to bytes");
            }
        }

        protected override void ValidateOptions()
        {
            base.ValidateOptions();

            if (Properties.TryGetValue(DatabricksParameters.TemporarilyUnavailableRetry, out string? tempUnavailableRetryStr))
            {
                if (!bool.TryParse(tempUnavailableRetryStr, out bool tempUnavailableRetryValue))
                {
                    throw new ArgumentOutOfRangeException(DatabricksParameters.TemporarilyUnavailableRetry, tempUnavailableRetryStr,
                        $"must be a value of false (disabled) or true (enabled). Default is true.");
                }

                TemporarilyUnavailableRetry = tempUnavailableRetryValue;
            }

            if (Properties.TryGetValue(DatabricksParameters.RateLimitRetry, out string? rateLimitRetryStr))
            {
                if (!bool.TryParse(rateLimitRetryStr, out bool rateLimitRetryValue))
                {
                    throw new ArgumentOutOfRangeException(DatabricksParameters.RateLimitRetry, rateLimitRetryStr,
                        $"must be a value of false (disabled) or true (enabled). Default is true.");
                }

                RateLimitRetry = rateLimitRetryValue;
            }

            if (Properties.TryGetValue(DatabricksParameters.TemporarilyUnavailableRetryTimeout, out string? tempUnavailableRetryTimeoutStr))
            {
                if (!int.TryParse(tempUnavailableRetryTimeoutStr, out int tempUnavailableRetryTimeoutValue) ||
                    tempUnavailableRetryTimeoutValue < 0)
                {
                    throw new ArgumentOutOfRangeException(DatabricksParameters.TemporarilyUnavailableRetryTimeout, tempUnavailableRetryTimeoutStr,
                        $"must be a value of 0 (retry indefinitely) or a positive integer representing seconds. Default is 900 seconds (15 minutes).");
                }
                TemporarilyUnavailableRetryTimeout = tempUnavailableRetryTimeoutValue;
            }

            if (Properties.TryGetValue(DatabricksParameters.RateLimitRetryTimeout, out string? rateLimitRetryTimeoutStr))
            {
                if (!int.TryParse(rateLimitRetryTimeoutStr, out int rateLimitRetryTimeoutValue) ||
                    rateLimitRetryTimeoutValue < 0)
                {
                    throw new ArgumentOutOfRangeException(DatabricksParameters.RateLimitRetryTimeout, rateLimitRetryTimeoutStr,
                        $"must be a value of 0 (retry indefinitely) or a positive integer representing seconds. Default is 120 seconds (2 minutes).");
                }
                RateLimitRetryTimeout = rateLimitRetryTimeoutValue;
            }

            if (Properties.TryGetValue(DatabricksParameters.TransportErrorRetry, out string? transportErrorRetryStr))
            {
                if (!bool.TryParse(transportErrorRetryStr, out bool transportErrorRetryValue))
                {
                    throw new ArgumentOutOfRangeException(DatabricksParameters.TransportErrorRetry, transportErrorRetryStr,
                        $"must be a value of false (disabled) or true (enabled). Default is true.");
                }

                TransportErrorRetry = transportErrorRetryValue;
            }

            if (Properties.TryGetValue(DatabricksParameters.HttpRequestTimeout, out string? httpRequestTimeoutStr))
            {
                if (!int.TryParse(httpRequestTimeoutStr, out int httpRequestTimeoutValue) ||
                    httpRequestTimeoutValue < 0)
                {
                    throw new ArgumentOutOfRangeException(DatabricksParameters.HttpRequestTimeout, httpRequestTimeoutStr,
                        $"must be a value of 0 (disabled) or a positive integer representing seconds. Default is 900 seconds (15 minutes).");
                }
                HttpRequestTimeout = httpRequestTimeoutValue;
            }

            // When TemporarilyUnavailableRetry is enabled, we need to make sure connection timeout (which is used to cancel the HttpConnection) is equal
            // or greater than TemporarilyUnavailableRetryTimeout so that it won't timeout before server startup timeout (TemporarilyUnavailableRetryTimeout)
            if (TemporarilyUnavailableRetry && TemporarilyUnavailableRetryTimeout * 1000 > ConnectTimeoutMilliseconds)
            {
                ConnectTimeoutMilliseconds = TemporarilyUnavailableRetryTimeout * 1000;
            }
        }

        protected override Task<TGetResultSetMetadataResp> GetResultSetMetadataAsync(IResponse response, CancellationToken cancellationToken = default) =>
            Task.FromResult(response.DirectResults!.ResultSetMetadata);

        protected override Task<TRowSet> GetRowSetAsync(IResponse response, CancellationToken cancellationToken = default) =>
            Task.FromResult(response.DirectResults!.ResultSet.Results);

        protected override AuthenticationHeaderValue? GetAuthenticationHeaderValue(SparkAuthType authType)
        {
            // All authentication is handled by delegating handlers in HttpHandlerFactory:
            // - Token authentication -> StaticBearerTokenHandler
            // - OAuth authentication -> OAuthDelegatingHandler / TokenRefreshDelegatingHandler / StaticBearerTokenHandler
            // Return null to let handlers manage authentication rather than setting default headers
            return null;
        }

        protected override void ValidateOAuthParameters()
        {
            Properties.TryGetValue(DatabricksParameters.OAuthGrantType, out string? grantTypeStr);
            DatabricksOAuthGrantType grantType;

            if (!DatabricksOAuthGrantTypeParser.TryParse(grantTypeStr, out grantType))
            {
                throw new ArgumentOutOfRangeException(
                    DatabricksParameters.OAuthGrantType,
                    grantTypeStr,
                    $"Unsupported {DatabricksParameters.OAuthGrantType} value. Refer to the Databricks documentation for valid values."
                );
            }

            // If we have a valid grant type, validate the required parameters
            if (grantType == DatabricksOAuthGrantType.ClientCredentials)
            {
                Properties.TryGetValue(DatabricksParameters.OAuthClientId, out string? clientId);
                Properties.TryGetValue(DatabricksParameters.OAuthClientSecret, out string? clientSecret);

                if (string.IsNullOrEmpty(clientId))
                {
                    throw new ArgumentException(
                        $"Parameter '{DatabricksParameters.OAuthGrantType}' is set to '{DatabricksConstants.OAuthGrantTypes.ClientCredentials}' but parameter '{DatabricksParameters.OAuthClientId}' is not set. Please provide a value for '{DatabricksParameters.OAuthClientId}'.",
                        nameof(Properties));
                }
                if (string.IsNullOrEmpty(clientSecret))
                {
                    throw new ArgumentException(
                        $"Parameter '{DatabricksParameters.OAuthGrantType}' is set to '{DatabricksConstants.OAuthGrantTypes.ClientCredentials}' but parameter '{DatabricksParameters.OAuthClientSecret}' is not set. Please provide a value for '{DatabricksParameters.OAuthClientSecret}'.",
                        nameof(Properties));
                }
            }
            else
            {
                // For other auth flows, use default OAuth validation
                base.ValidateOAuthParameters();
            }
        }

        /// <summary>
        /// Gets the host from the connection properties.
        /// </summary>
        /// <returns>The host, or empty string if not found.</returns>
        private string GetHost()
        {
            if (Properties.TryGetValue(SparkParameters.HostName, out string? host) && !string.IsNullOrEmpty(host))
            {
                return host;
            }

            if (Properties.TryGetValue(AdbcOptions.Uri, out string? uri) && !string.IsNullOrEmpty(uri))
            {
                // Parse the URI to extract the host
                if (Uri.TryCreate(uri, UriKind.Absolute, out Uri? parsedUri))
                {
                    return parsedUri.Host;
                }
            }

            throw new ArgumentException("Host not found in connection properties. Please provide a valid host using either 'HostName' or 'Uri' property.");
        }

        public override string AssemblyName => s_assemblyName;

        public override string AssemblyVersion => s_assemblyVersion;

        internal static string? HandleSparkCatalog(string? CatalogName)
        {
            if (CatalogName != null && CatalogName.Equals("SPARK", StringComparison.OrdinalIgnoreCase))
            {
                return null;
            }
            return CatalogName;
        }

        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                // Dispose the shared CloudFetch HttpClient before closing the session so any
                // in-flight CloudFetch HTTP work is torn down first (PR #385: concurrent Dispose deadlock fix).
                _cloudFetchHttpClient?.Dispose();
                _cloudFetchHttpClient = null;

                // Order matters here:
                // 1. base.Dispose runs the TCloseSessionReq RPC (in HiveServer2Connection.DisposeClient);
                //    time it so DELETE_SESSION can report real operation_latency_ms.
                // 2. Emit DELETE_SESSION with the captured latency (telemetry client is still alive).
                // 3. Release telemetry with a bounded wait; the host's last connection drains it.
                //    A remaining final drain completes in the background with the telemetry client's own HttpClient.
                long closeSessionElapsedMs = 0;
                Exception? closeSessionError = null;
                var closeStopwatch = Stopwatch.StartNew();
                try
                {
                    base.Dispose(disposing);
                }
                catch (Exception ex)
                {
                    closeSessionError = ex;
                    throw;
                }
                finally
                {
                    closeStopwatch.Stop();
                    closeSessionElapsedMs = closeStopwatch.ElapsedMilliseconds;
                    EmitDeleteSessionTelemetry(closeSessionElapsedMs, closeSessionError);

                    try
                    {
                        if (!DisposeTelemetryAsync().Wait(ConnectionTelemetry.DisposeWaitTimeout))
                        {
                            Activity.Current?.AddEvent(new ActivityEvent("telemetry.dispose.timeout"));
                        }
                    }
                    catch (Exception ex)
                    {
                        Activity.Current?.AddEvent(new ActivityEvent("telemetry.dispose.error",
                            tags: new ActivityTagsCollection { { "error", ex.GetType().Name } }));
                    }
                }
                return;
            }

            base.Dispose(disposing);
        }

        /// <summary>
        /// Emits the DELETE_SESSION telemetry event when a session was previously opened.
        /// <paramref name="elapsedMs"/> is the measured duration of <c>base.Dispose</c>,
        /// which is dominated by the <c>TCloseSessionReq</c> RPC in
        /// <see cref="AdbcDrivers.HiveServer2.HiveServer2Connection.DisposeClient"/>.
        /// Idempotent across repeated <see cref="Dispose(bool)"/> calls. Internal for test access.
        /// </summary>
        internal void EmitDeleteSessionTelemetry(long elapsedMs = 0, Exception? error = null)
        {
            try
            {
                if (_sessionOpenTelemetryEmitted && !_sessionDeleteTelemetryEmitted)
                {
                    _sessionDeleteTelemetryEmitted = true;
                    _telemetry.EmitOperationTelemetry(
                        Telemetry.Proto.Operation.Types.Type.DeleteSession,
                        Telemetry.Proto.Statement.Types.Type.Unspecified,
                        statementId: null,
                        elapsedMs: elapsedMs,
                        error: error);
                }
            }
            catch (Exception ex)
            {
                Activity.Current?.AddEvent(new ActivityEvent("telemetry.emit.error",
                    tags: new ActivityTagsCollection
                    {
                        { "error.type", ex.GetType().Name },
                        { "error.message", ex.Message },
                        { "operation_type", "DELETE_SESSION" }
                    }));
            }
        }

        /// <summary>
        /// Disposes telemetry client asynchronously.
        /// </summary>
        private Task DisposeTelemetryAsync() => _telemetry.DisposeAsync();

        /// <summary>
        /// Statement-facing entry point for emitting telemetry for discrete statement
        /// operations (CANCEL_STATEMENT, CLOSE_STATEMENT) that don't have their own
        /// execute path. Delegates to the connection's telemetry implementation.
        /// </summary>
        internal void EmitStatementOperationTelemetry(
            Telemetry.Proto.Operation.Types.Type operationType,
            Telemetry.Proto.Statement.Types.Type statementType,
            string? statementId,
            long elapsedMs,
            Exception? error)
        {
            _telemetry.EmitOperationTelemetry(
                operationType,
                statementType,
                statementId,
                elapsedMs,
                error);
        }

        /// <summary>
        /// Gets operating system information.
        /// </summary>
        /// <returns>Operating system description.</returns>
        private static string GetOperatingSystemInfo()
        {
            return RuntimeInformation.OSDescription;
        }

        /// <summary>
        /// Gets .NET runtime information.
        /// </summary>
        /// <returns>.NET runtime description.</returns>
        private static string GetRuntimeInfo()
        {
            return RuntimeInformation.FrameworkDescription;
        }
    }
}
