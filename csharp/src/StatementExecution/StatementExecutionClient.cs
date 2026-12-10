// test: dummy change to verify SEA path triggers REST integration tests (PECO-2945)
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
using System.Linq;
using System.Net.Http;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;
using Apache.Arrow.Adbc;

namespace AdbcDrivers.Databricks.StatementExecution
{
    /// <summary>
    /// Interface for Statement Execution API operations.
    /// </summary>
    internal interface IStatementExecutionClient
    {
        /// <summary>
        /// Creates a new SQL session.
        /// </summary>
        /// <param name="request">The session creation request.</param>
        /// <param name="cancellationToken">A cancellation token.</param>
        /// <returns>The session creation response.</returns>
        Task<CreateSessionResponse> CreateSessionAsync(CreateSessionRequest request, CancellationToken cancellationToken);

        /// <summary>
        /// Deletes the SQL session created by this client.
        /// </summary>
        /// <param name="cancellationToken">A cancellation token.</param>
        /// <returns>A task representing the asynchronous operation.</returns>
        Task DeleteSessionAsync(CancellationToken cancellationToken);

        /// <summary>
        /// Executes a SQL statement.
        /// </summary>
        /// <param name="request">The statement execution request.</param>
        /// <param name="cancellationToken">A cancellation token.</param>
        /// <returns>The statement execution response.</returns>
        Task<ExecuteStatementResponse> ExecuteStatementAsync(ExecuteStatementRequest request, CancellationToken cancellationToken);

        /// <summary>
        /// Gets the status and results of a SQL statement.
        /// </summary>
        /// <param name="statementId">The statement ID.</param>
        /// <param name="cancellationToken">A cancellation token.</param>
        /// <returns>The statement status and results.</returns>
        Task<GetStatementResponse> GetStatementAsync(string statementId, CancellationToken cancellationToken);

        /// <summary>
        /// Gets a specific result chunk by index (for incremental fetching).
        /// </summary>
        /// <param name="statementId">The statement ID.</param>
        /// <param name="chunkIndex">The zero-based chunk index.</param>
        /// <param name="cancellationToken">A cancellation token.</param>
        /// <returns>The result chunk data.</returns>
        Task<ResultData> GetResultChunkAsync(string statementId, long chunkIndex, CancellationToken cancellationToken);

        /// <summary>
        /// Cancels a running SQL statement.
        /// </summary>
        /// <param name="statementId">The statement ID to cancel.</param>
        /// <param name="cancellationToken">A cancellation token.</param>
        /// <returns>A task representing the asynchronous operation.</returns>
        Task CancelStatementAsync(string statementId, CancellationToken cancellationToken);

        /// <summary>
        /// Closes a SQL statement and releases its resources.
        /// </summary>
        /// <param name="statementId">The statement ID to close.</param>
        /// <param name="cancellationToken">A cancellation token.</param>
        /// <returns>A task representing the asynchronous operation.</returns>
        Task CloseStatementAsync(string statementId, CancellationToken cancellationToken);
    }

    /// <summary>
    /// Client for communicating with the Databricks Statement Execution API.
    /// </summary>
    internal class StatementExecutionClient : IStatementExecutionClient
    {
        private readonly HttpClient _httpClient;
        private readonly string _baseUrl;
        private readonly object _sessionVersionLock = new object();
        private long? _sessionVersionId;
        private string? _sessionUrl;
        private bool _isRealtimeSession;

        private const string SessionsEndpoint = "/api/2.0/sql/sessions";
        private const string StatementsEndpoint = "/api/2.0/sql/statements";
        private const string RealtimeSessionHeader = "x-databricks-rt-session";

        private string StatementCollectionUrl => _isRealtimeSession
            ? $"{_sessionUrl}/statements"
            : $"{_baseUrl}{StatementsEndpoint}";

        // JSON serialization options - ignore null values when writing
        private static readonly JsonSerializerOptions s_jsonOptions = new JsonSerializerOptions
        {
            DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull
        };

        internal static string SerializeExecuteStatementRequest(ExecuteStatementRequest request) =>
            JsonSerializer.Serialize(request, s_jsonOptions);

        internal static ExecuteStatementResponse? DeserializeExecuteStatementResponse(ReadOnlySpan<byte> utf8Json) =>
            JsonSerializer.Deserialize<ExecuteStatementResponse>(utf8Json, s_jsonOptions);

        /// <summary>
        /// Warms the Statement Execution API JSON serializer metadata cache using in-memory sample
        /// payloads through the same serializer call path as <see cref="ExecuteStatementAsync"/>.
        /// </summary>
        internal static ExecuteStatementResponse? WarmUpJsonSerialization(byte[] sampleResponseJson)
        {
            ExecuteStatementRequest sampleRequest = new ExecuteStatementRequest
            {
                Statement = "SELECT 1",
                WarehouseId = "w",
                SessionId = "s",
                SessionVersion = new SessionVersion { VersionId = 1 },
                Disposition = "INLINE_OR_EXTERNAL_LINKS",
                Format = "ARROW_STREAM",
                ResultCompression = "LZ4_FRAME",
                OnWaitTimeout = "CONTINUE",
            };
            _ = SerializeExecuteStatementRequest(sampleRequest);
            return DeserializeExecuteStatementResponse(sampleResponseJson);
        }

        /// <summary>
        /// Initializes a new instance of the <see cref="StatementExecutionClient"/> class.
        /// </summary>
        /// <param name="httpClient">The HTTP client to use for requests.</param>
        /// <param name="host">The Databricks workspace host.</param>
        public StatementExecutionClient(HttpClient httpClient, string host)
        {
            _httpClient = httpClient ?? throw new ArgumentNullException(nameof(httpClient));

            if (string.IsNullOrWhiteSpace(host))
            {
                throw new ArgumentException("Host cannot be null or whitespace.", nameof(host));
            }

            // Ensure the host doesn't have a trailing slash and has https://
            host = host.TrimEnd('/');
            if (!host.StartsWith("http://") && !host.StartsWith("https://"))
            {
                host = "https://" + host;
            }

            _baseUrl = host;
        }

        /// <summary>
        /// Creates a new SQL session.
        /// </summary>
        /// <param name="request">The session creation request.</param>
        /// <param name="cancellationToken">A cancellation token.</param>
        /// <returns>The session creation response.</returns>
        public async Task<CreateSessionResponse> CreateSessionAsync(
            CreateSessionRequest request,
            CancellationToken cancellationToken)
        {
            if (request == null)
            {
                throw new ArgumentNullException(nameof(request));
            }

            if (string.IsNullOrWhiteSpace(request.WarehouseId))
            {
                throw new ArgumentException("Warehouse ID cannot be null or whitespace.", nameof(request));
            }

            var warehouseId = Uri.EscapeDataString(request.WarehouseId);
            var url = $"{_baseUrl}/api/2.0/sql/warehouses/{warehouseId}/sessions";
            var jsonContent = JsonSerializer.Serialize(request, s_jsonOptions);
            var content = new StringContent(jsonContent, Encoding.UTF8, "application/json");

            var httpRequest = new HttpRequestMessage(HttpMethod.Post, url)
            {
                Content = content
            };

            var response = await _httpClient.SendAsync(httpRequest, cancellationToken).ConfigureAwait(false);

            await EnsureSuccessStatusCodeAsync(response).ConfigureAwait(false);

            var responseContent = await response.Content.ReadAsStringAsync().ConfigureAwait(false);
            var sessionResponse = JsonSerializer.Deserialize<CreateSessionResponse>(responseContent, s_jsonOptions);

            if (sessionResponse == null || string.IsNullOrWhiteSpace(sessionResponse.SessionId))
            {
                throw new DatabricksException("CreateSessionResponse did not contain a session ID");
            }

            UpdateSessionVersion(sessionResponse.SessionVersion);
            bool realtimeSession = response.Headers.TryGetValues(RealtimeSessionHeader, out var values)
                && string.Equals(values.FirstOrDefault()?.Trim(), "true", StringComparison.OrdinalIgnoreCase);
            var sessionId = Uri.EscapeDataString(sessionResponse.SessionId);
            _sessionUrl = realtimeSession
                ? $"{url}/{sessionId}"
                : $"{_baseUrl}{SessionsEndpoint}/{sessionId}?warehouse_id={warehouseId}";
            _isRealtimeSession = realtimeSession;

            return sessionResponse;
        }

        /// <summary>
        /// Deletes the SQL session created by this client.
        /// </summary>
        /// <param name="cancellationToken">A cancellation token.</param>
        /// <returns>A task representing the asynchronous operation.</returns>
        public async Task DeleteSessionAsync(CancellationToken cancellationToken)
        {
            var url = _sessionUrl
                ?? throw new InvalidOperationException("A session must be created before it can be deleted.");
            var httpRequest = new HttpRequestMessage(HttpMethod.Delete, url);

            var response = await _httpClient.SendAsync(httpRequest, cancellationToken).ConfigureAwait(false);

            await EnsureSuccessStatusCodeAsync(response).ConfigureAwait(false);
        }

        /// <summary>
        /// Executes a SQL statement.
        /// </summary>
        /// <param name="request">The statement execution request.</param>
        /// <param name="cancellationToken">A cancellation token.</param>
        /// <returns>The statement execution response.</returns>
        public async Task<ExecuteStatementResponse> ExecuteStatementAsync(
            ExecuteStatementRequest request,
            CancellationToken cancellationToken)
        {
            if (request == null)
            {
                throw new ArgumentNullException(nameof(request));
            }

            var url = StatementCollectionUrl;
            var body = request.WithSessionVersion(GetSessionVersion());
            if (_isRealtimeSession)
            {
                body = body.WithoutRoutingIds();
            }
            var jsonContent = SerializeExecuteStatementRequest(body);
            var content = new StringContent(jsonContent, Encoding.UTF8, "application/json");

            var httpRequest = new HttpRequestMessage(HttpMethod.Post, url)
            {
                Content = content
            };

            if (request.IsMetadata)
            {
                httpRequest.Headers.TryAddWithoutValidation("x-databricks-sea-can-run-fully-sync", "true");
            }

            if (request.IsMetadata && request.MetadataOperation is MetadataOperation operation)
            {
                httpRequest.Headers.TryAddWithoutValidation("x-databricks-metadata-operation-type", operation switch
                {
                    MetadataOperation.GetCatalogs => "GetCatalogs",
                    MetadataOperation.GetSchemas => "GetSchemas",
                    MetadataOperation.GetTables => "GetTables",
                    MetadataOperation.GetColumns => "GetColumns",
                    MetadataOperation.GetPrimaryKeys => "GetPrimaryKeys",
                    MetadataOperation.GetCrossReference => "GetCrossReference",
                    _ => throw new ArgumentOutOfRangeException(nameof(operation), operation, null),
                });
                httpRequest.Headers.TryAddWithoutValidation("x-databricks-require-thrift-native-metadata", "true");
            }

            var response = await _httpClient.SendAsync(httpRequest, cancellationToken).ConfigureAwait(false);

            await EnsureSuccessStatusCodeAsync(response).ConfigureAwait(false);

            var responseBytes = await response.Content.ReadAsByteArrayAsync().ConfigureAwait(false);
            var executeResponse = DeserializeExecuteStatementResponse(responseBytes);

            if (executeResponse == null)
            {
                throw new DatabricksException("Failed to deserialize ExecuteStatementResponse");
            }

            UpdateSessionVersion(executeResponse.Status?.SessionVersion);

            // Check for FAILED state and throw exception (like JDBC driver does).
            // SEA throws its own DatabricksException — the natural type for the REST/SEA
            // path. Cross-protocol parity is enforced by the comparator on Status +
            // SqlState (the ADBC contract consumers branch on), NOT on the concrete
            // AdbcException subclass, so a semantically-honest DatabricksException here
            // is equivalent to the Thrift path's HiveServer2Exception. (The shared E2E
            // base TestVarcharExceptionData in the hiveserver2 submodule asserts the
            // exact HiveServer2Exception type; the SEA variant is skipped for that
            // reason — see StringValueTests + PECO-3014 — since the submodule base
            // cannot be relaxed from here.)
            // This fires for ANY execution (metadata or not) whose initial response is
            // immediately FAILED — it is not gated on request.IsMetadata. A regular
            // query that fails synchronously (e.g. a VARCHAR-limit violation) surfaces
            // this exception; the FAILED check in StatementExecutionStatement (which
            // throws AdbcException) only applies on the async polling path via
            // GetStatementAsync, when the initial response was PENDING/RUNNING.
            if (executeResponse.Status?.State == "FAILED")
            {
                var error = executeResponse.Status.Error;
                var errorMessage = $"Statement execution failed. State: {executeResponse.Status.State}";
                if (error != null)
                {
                    errorMessage += $". Error Code: {error.ErrorCode}, Message: {error.Message}";
                }
                var ex = new DatabricksException(errorMessage, AdbcStatusCode.InternalError);
                // The SEA response carries sql_state at the status level (sibling of error),
                // not inside error; fall back to error.SqlState only if the status-level one is
                // absent (defensive against future response shapes).
                var sqlState = executeResponse.Status.SqlState ?? error?.SqlState;
                if (sqlState != null)
                    ex.SetSqlState(sqlState);
                if (error?.ErrorCode != null && int.TryParse(error.ErrorCode, out int nativeError))
                    ex.SetNativeError(nativeError);
                throw ex;
            }

            return executeResponse;
        }

        /// <summary>
        /// Gets the status and results of a SQL statement.
        /// </summary>
        /// <param name="statementId">The statement ID.</param>
        /// <param name="cancellationToken">A cancellation token.</param>
        /// <returns>The statement status and results.</returns>
        public async Task<GetStatementResponse> GetStatementAsync(
            string statementId,
            CancellationToken cancellationToken)
        {
            if (string.IsNullOrWhiteSpace(statementId))
            {
                throw new ArgumentException("Statement ID cannot be null or whitespace.", nameof(statementId));
            }

            var url = $"{StatementCollectionUrl}/{Uri.EscapeDataString(statementId)}";
            var httpRequest = new HttpRequestMessage(HttpMethod.Get, url);

            var response = await _httpClient.SendAsync(httpRequest, cancellationToken).ConfigureAwait(false);

            await EnsureSuccessStatusCodeAsync(response).ConfigureAwait(false);

            var responseBytes = await response.Content.ReadAsByteArrayAsync().ConfigureAwait(false);
            var getResponse = JsonSerializer.Deserialize<GetStatementResponse>(responseBytes, s_jsonOptions);

            if (getResponse == null)
            {
                throw new DatabricksException("Failed to deserialize GetStatementResponse");
            }

            UpdateSessionVersion(getResponse.Status?.SessionVersion);

            return getResponse;
        }

        private SessionVersion? GetSessionVersion()
        {
            lock (_sessionVersionLock)
            {
                return _sessionVersionId.HasValue
                    ? new SessionVersion { VersionId = _sessionVersionId.Value }
                    : null;
            }
        }

        private void UpdateSessionVersion(SessionVersion? version)
        {
            var versionId = version?.VersionId;
            if (!versionId.HasValue)
            {
                return;
            }

            lock (_sessionVersionLock)
            {
                if (!_sessionVersionId.HasValue || versionId.Value > _sessionVersionId.Value)
                {
                    _sessionVersionId = versionId.Value;
                }
            }
        }

        /// <summary>
        /// Gets a specific result chunk by index (for incremental fetching).
        /// </summary>
        /// <param name="statementId">The statement ID.</param>
        /// <param name="chunkIndex">The zero-based chunk index.</param>
        /// <param name="cancellationToken">A cancellation token.</param>
        /// <returns>The result chunk data.</returns>
        public async Task<ResultData> GetResultChunkAsync(
            string statementId,
            long chunkIndex,
            CancellationToken cancellationToken)
        {
            if (string.IsNullOrWhiteSpace(statementId))
            {
                throw new ArgumentException("Statement ID cannot be null or whitespace.", nameof(statementId));
            }

            if (chunkIndex < 0)
            {
                throw new ArgumentException("Chunk index must be non-negative.", nameof(chunkIndex));
            }

            var url = $"{StatementCollectionUrl}/{Uri.EscapeDataString(statementId)}/result/chunks/{chunkIndex}";
            var httpRequest = new HttpRequestMessage(HttpMethod.Get, url);

            var response = await _httpClient.SendAsync(httpRequest, cancellationToken).ConfigureAwait(false);

            await EnsureSuccessStatusCodeAsync(response).ConfigureAwait(false);

            var responseBytes = await response.Content.ReadAsByteArrayAsync().ConfigureAwait(false);
            var resultData = JsonSerializer.Deserialize<ResultData>(responseBytes, s_jsonOptions);

            if (resultData == null)
            {
                throw new DatabricksException("Failed to deserialize ResultData");
            }

            return resultData;
        }

        /// <summary>
        /// Cancels a running SQL statement.
        /// </summary>
        /// <param name="statementId">The statement ID to cancel.</param>
        /// <param name="cancellationToken">A cancellation token.</param>
        /// <returns>A task representing the asynchronous operation.</returns>
        public async Task CancelStatementAsync(string statementId, CancellationToken cancellationToken)
        {
            if (string.IsNullOrWhiteSpace(statementId))
            {
                throw new ArgumentException("Statement ID cannot be null or whitespace.", nameof(statementId));
            }

            var url = $"{StatementCollectionUrl}/{Uri.EscapeDataString(statementId)}/cancel";
            var httpRequest = new HttpRequestMessage(HttpMethod.Post, url);

            var response = await _httpClient.SendAsync(httpRequest, cancellationToken).ConfigureAwait(false);

            await EnsureSuccessStatusCodeAsync(response).ConfigureAwait(false);
        }

        /// <summary>
        /// Closes a SQL statement and releases its resources.
        /// Note: Uses DELETE method on /statements/{statement_id}, not POST to /close endpoint.
        /// </summary>
        /// <param name="statementId">The statement ID to close.</param>
        /// <param name="cancellationToken">A cancellation token.</param>
        /// <returns>A task representing the asynchronous operation.</returns>
        public async Task CloseStatementAsync(string statementId, CancellationToken cancellationToken)
        {
            if (string.IsNullOrWhiteSpace(statementId))
            {
                throw new ArgumentException("Statement ID cannot be null or whitespace.", nameof(statementId));
            }

            // Databricks uses DELETE on /statements/{statement_id}, not POST to /close
            var url = $"{StatementCollectionUrl}/{Uri.EscapeDataString(statementId)}";
            var httpRequest = new HttpRequestMessage(HttpMethod.Delete, url);

            var response = await _httpClient.SendAsync(httpRequest, cancellationToken).ConfigureAwait(false);

            await EnsureSuccessStatusCodeAsync(response).ConfigureAwait(false);
        }

        /// <summary>
        /// Ensures that the HTTP response indicates success, otherwise throws an exception.
        /// </summary>
        /// <param name="response">The HTTP response message.</param>
        /// <returns>A task representing the asynchronous operation.</returns>
        private async Task EnsureSuccessStatusCodeAsync(HttpResponseMessage response)
        {
            if (response.IsSuccessStatusCode)
            {
                return;
            }

            var errorContent = await response.Content.ReadAsStringAsync().ConfigureAwait(false);
            var errorMessage = $"Statement Execution API request failed with status code {(int)response.StatusCode} ({response.StatusCode})";

            // Try to parse error details from JSON response
            try
            {
                var errorResponse = JsonSerializer.Deserialize<ServiceError>(errorContent, s_jsonOptions);
                if (errorResponse?.ErrorCode != null || errorResponse?.Message != null)
                {
                    errorMessage = $"{errorMessage}. Error Code: {errorResponse.ErrorCode ?? "Unknown"}, Message: {errorResponse.Message ?? "Unknown"}";
                }
                else
                {
                    errorMessage = $"{errorMessage}. Response: {errorContent}";
                }
            }
            catch
            {
                // If JSON parsing fails, include raw error content
                errorMessage = $"{errorMessage}. Response: {errorContent}";
            }

            var statusCode = response.StatusCode switch
            {
                System.Net.HttpStatusCode.Unauthorized or System.Net.HttpStatusCode.Forbidden
                    => AdbcStatusCode.Unauthorized,
                System.Net.HttpStatusCode.NotFound
                    => AdbcStatusCode.NotFound,
                System.Net.HttpStatusCode.Conflict
                    => AdbcStatusCode.AlreadyExists,
                System.Net.HttpStatusCode.BadRequest
                    => AdbcStatusCode.InvalidArgument,
                _ => AdbcStatusCode.IOError,
            };
            throw new DatabricksException(errorMessage, statusCode);
        }
    }
}
