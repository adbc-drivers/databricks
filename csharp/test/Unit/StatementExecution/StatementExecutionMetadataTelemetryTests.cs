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
using AdbcDrivers.Databricks.Telemetry;
using AdbcDrivers.Databricks.Telemetry.Proto;
using AdbcDrivers.Databricks.Tests.E2E.Telemetry;
using AdbcDrivers.HiveServer2;
using AdbcDrivers.HiveServer2.Spark;
using Apache.Arrow;
using Apache.Arrow.Adbc;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Moq;
using Moq.Protected;
using Xunit;
using OperationType = AdbcDrivers.Databricks.Telemetry.Proto.Operation.Types.Type;
using StatementType = AdbcDrivers.Databricks.Telemetry.Proto.Statement.Types.Type;

namespace AdbcDrivers.Databricks.Tests.Unit.StatementExecution
{
    public sealed class StatementExecutionMetadataTelemetryTests : IDisposable
    {
        private readonly CapturingTelemetryExporter _exporter = new CapturingTelemetryExporter { CaptureLifecycleEvents = true };
        private readonly List<string> _submittedSql = new List<string>();
        private readonly List<string> _closedStatements = new List<string>();
        private StatementExecutionConnection _connection = null!;
        private HttpClient _http = null!;
        private int _polls;

        private async Task OpenAsync(bool failSubmit = false, bool failWithStatementId = false, bool pollFirst = false, bool scopeCurrentCatalog = false)
        {
            Mock<HttpMessageHandler> handler = new Mock<HttpMessageHandler>();
            handler.Protected().Setup<Task<HttpResponseMessage>>("SendAsync",
                ItExpr.IsAny<HttpRequestMessage>(), ItExpr.IsAny<CancellationToken>())
                .Returns<HttpRequestMessage, CancellationToken>(async (request, cancellationToken) =>
                {
                    if (request.Method == HttpMethod.Delete && request.RequestUri!.AbsolutePath.Contains("/statements/"))
                    {
                        _closedStatements.Add(request.RequestUri.AbsolutePath.Split('/').Last());
                    }
                    if (request.Method == HttpMethod.Delete || request.RequestUri!.AbsolutePath.EndsWith("/sessions"))
                    {
                        return Json(new { session_id = "session" });
                    }
                    if (request.Method == HttpMethod.Get)
                    {
                        _polls++;
                        return Json(Success(_submittedSql.Last(), $"statement-{_submittedSql.Count}"));
                    }
                    using JsonDocument body = JsonDocument.Parse(await request.Content!.ReadAsStringAsync());
                    string sql = body.RootElement.GetProperty("statement").GetString()!;
                    _submittedSql.Add(sql);
                    if (failSubmit && failWithStatementId)
                    {
                        return Json(new
                        {
                            statement_id = "statement-1",
                            status = new { state = "FAILED", error = new { error_code = "BAD_REQUEST", message = "Failed" } }
                        });
                    }
                    if (failSubmit)
                    {
                        return Json(new { error_code = "TEMPORARILY_UNAVAILABLE", message = "Unavailable" }, HttpStatusCode.ServiceUnavailable);
                    }
                    if (pollFirst && _submittedSql.Count == 1)
                    {
                        return Json(new { statement_id = "statement-1", status = new { state = "RUNNING" } });
                    }
                    return Json(Success(sql, $"statement-{_submittedSql.Count}"));
                });
            _http = new HttpClient(handler.Object);
            Dictionary<string, string> properties = new Dictionary<string, string>
            {
                { SparkParameters.HostName, "test.databricks.com" },
                { DatabricksParameters.WarehouseId, "warehouse" },
                { SparkParameters.AuthType, SparkAuthTypeConstants.Token },
                { SparkParameters.Token, "test-token" },
                { AdbcOptions.Connection.CurrentCatalog, "catalog" },
                { DatabricksParameters.ScopeCurrentCatalog, scopeCurrentCatalog ? "true" : "false" },
                { ApacheParameters.PollTimeMilliseconds, "1" },
                { TelemetryConfiguration.PropertyKeyEnabled, "true" },
                { TelemetryConfiguration.PropertyKeyBatchSize, "100" },
                { TelemetryConfiguration.PropertyKeyFlushIntervalMs, "60000" }
            };
            TelemetryClientManager.ExporterOverride = _exporter;
            _connection = new StatementExecutionConnection(properties, _http);
            await _connection.OpenAsync();
        }

        private static HttpResponseMessage Json(object body, HttpStatusCode status = HttpStatusCode.OK) => new HttpResponseMessage(status)
        {
            Content = new StringContent(JsonSerializer.Serialize(body))
        };

        private static ExecuteStatementResponse Success(string sql, string statementId)
        {
            ExecuteStatementResponse response = new ExecuteStatementResponse
            {
                StatementId = statementId,
                Status = new StatementStatus { State = "SUCCEEDED" },
                Manifest = new ResultManifest { TotalRowCount = 0 }
            };
            if (sql.StartsWith("SHOW CATALOGS", StringComparison.Ordinal))
            {
                Schema schema = new Schema(new[] { new Field("catalog", StringType.Default, false) }, null);
                using MemoryStream buffer = new MemoryStream();
                using (ArrowStreamWriter writer = new ArrowStreamWriter(buffer, schema, leaveOpen: true))
                {
                    using RecordBatch batch = new RecordBatch(schema, new IArrowArray[] { new StringArray.Builder().Append("catalog").Build() }, 1);
                    writer.WriteRecordBatch(batch);
                    writer.WriteEnd();
                }
                response.Manifest.TotalRowCount = 1;
                response.Manifest.Schema = new ResultSchema
                {
                    Columns = new List<ColumnInfo> { new ColumnInfo { Name = "catalog", TypeName = "STRING", Position = 0 } }
                };
                response.Result = new ResultData { Attachment = buffer.ToArray() };
            }
            return response;
        }

        private async Task<List<OssSqlDriverTelemetryLog>> LogsAsync()
        {
            await TelemetryTestHelpers.FlushTelemetryAsync(_connection);
            return _exporter.ExportedLogs.Select(entry => entry.Entry.SqlDriverLog!)
                .Where(log => log.SqlOperation?.OperationDetail?.OperationType is OperationType operation
                    && operation != OperationType.CreateSession && operation != OperationType.DeleteSession).ToList();
        }

        [Fact]
        public async Task GetObjectsCatalogs_EmitsOneMetadataEventAndSilentChild()
        {
            await OpenAsync();
            using IArrowArrayStream result = _connection.GetObjects(AdbcConnection.GetObjectsDepth.Catalogs, null, null, null, null, null);
            OssSqlDriverTelemetryLog log = Assert.Single(await LogsAsync());
            Assert.Equal(OperationType.ListCatalogs, log.SqlOperation.OperationDetail.OperationType);
            Assert.Equal(StatementType.Metadata, log.SqlOperation.StatementType);
            Assert.Equal("statement-1", log.SqlStatementId);
            Assert.Equal(ExecutionResult.Types.Format.InlineArrow, log.SqlOperation.ExecutionResult);
            Assert.True(log.SqlOperation.ResultLatency.HasResultSetReadyLatencyMillis);
            Assert.False(log.SqlOperation.ResultLatency.HasResultSetConsumptionLatencyMillis);
            Assert.Single(_submittedSql);
        }

        [Fact]
        public async Task GetObjectsCatalogs_CatalogScopingEmitsOnlyParentAndAggregatesProgress()
        {
            await OpenAsync(pollFirst: true, scopeCurrentCatalog: true);
            _connection.UpdateCurrentCatalog("other_catalog");
            using IArrowArrayStream result = _connection.GetObjects(AdbcConnection.GetObjectsDepth.Catalogs, null, null, null, null, null);
            OssSqlDriverTelemetryLog log = Assert.Single(await LogsAsync());
            Assert.Equal(OperationType.ListCatalogs, log.SqlOperation.OperationDetail.OperationType);
            Assert.Equal(StatementType.Metadata, log.SqlOperation.StatementType);
            Assert.False(log.HasSqlStatementId);
            Assert.Equal(1, _polls);
            Assert.Equal(_polls, log.SqlOperation.OperationDetail.NOperationStatusCalls);
            Assert.Equal(new[] { "USE CATALOG `catalog`", "SHOW CATALOGS" }, _submittedSql);
            Assert.Equal("catalog", _connection.CurrentCatalog);
        }

        [Fact]
        public async Task GetObjectsAll_EmitsOneMetadataEventWithoutStatementId()
        {
            await OpenAsync();
            using IArrowArrayStream result = _connection.GetObjects(AdbcConnection.GetObjectsDepth.All, null, null, null, null, null);
            OssSqlDriverTelemetryLog log = Assert.Single(await LogsAsync());
            Assert.Equal(OperationType.ListColumns, log.SqlOperation.OperationDetail.OperationType);
            Assert.False(log.HasSqlStatementId);
            Assert.Contains(_submittedSql, sql => sql.StartsWith("SHOW COLUMNS", StringComparison.Ordinal));
            Assert.True(_submittedSql.Count > 1);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task SubmitFailure_EmitsOnlyMetadataErrorAndClosesIssuedStatement(bool issued)
        {
            await OpenAsync(failSubmit: true, failWithStatementId: issued);
            Exception error = Assert.ThrowsAny<Exception>(() => _connection.GetObjects(AdbcConnection.GetObjectsDepth.Catalogs, null, null, null, null, null));
            OssSqlDriverTelemetryLog log = Assert.Single(await LogsAsync());
            Assert.Equal(OperationType.ListCatalogs, log.SqlOperation.OperationDetail.OperationType);
            Assert.Equal(StatementType.Metadata, log.SqlOperation.StatementType);
            Assert.Equal(error.GetType().Name, log.ErrorInfo.ErrorName);
            Assert.Equal(issued, log.HasSqlStatementId);
            Assert.False(log.SqlOperation.HasExecutionResult);
            Assert.Null(log.SqlOperation.ResultLatency);
            Assert.Equal(issued ? new[] { "statement-1" } : System.Array.Empty<string>(), _closedStatements);
        }

        [Fact]
        public async Task StatementMetadataReuse_AndClientSideTableTypes_EmitOneEventPerCall()
        {
            await OpenAsync();
            using AdbcStatement statement = _connection.CreateStatement();
            statement.SqlQuery = "SELECT 1";
            using IArrowArrayStream unread = statement.ExecuteQuery().Stream;
            statement.SetOption(ApacheParameters.IsMetadataCommand, "true");
            statement.SqlQuery = "getcatalogs";
            statement.ExecuteQuery().Stream.Dispose();
            statement.SqlQuery = "gettables";
            statement.SetOption(ApacheParameters.CatalogName, "catalog");
            statement.ExecuteQuery().Stream.Dispose();
            using IArrowArrayStream types = _connection.GetTableTypes();
            using IArrowArrayStream info = _connection.GetInfo(new[] { AdbcInfoCode.DriverName });
            List<OssSqlDriverTelemetryLog> logs = await LogsAsync();
            Assert.Single(logs, log => log.SqlOperation.OperationDetail.OperationType == OperationType.ExecuteStatement);
            List<OssSqlDriverTelemetryLog> metadata = logs.Where(log => log.SqlOperation.StatementType == StatementType.Metadata).ToList();
            Assert.Equal(3, metadata.Count);
            Assert.Single(metadata, log => log.SqlOperation.OperationDetail.OperationType == OperationType.ListCatalogs);
            Assert.Single(metadata, log => log.SqlOperation.OperationDetail.OperationType == OperationType.ListTables);
            Assert.False(Assert.Single(metadata, log => log.SqlOperation.OperationDetail.OperationType == OperationType.ListTableTypes).HasSqlStatementId);
        }

        public void Dispose()
        {
            _connection?.Dispose();
            _http?.Dispose();
            TelemetryClientManager.ExporterOverride = null;
        }
    }
}
