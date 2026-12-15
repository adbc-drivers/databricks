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
using System.Buffers;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using AdbcDrivers.Databricks.StatementExecution;
using AdbcDrivers.Databricks.Telemetry;
using AdbcDrivers.Databricks.Telemetry.Proto;
using AdbcDrivers.Databricks.Telemetry.TagDefinitions;
using AdbcDrivers.Databricks.Tests.E2E.Telemetry;
using AdbcDrivers.HiveServer2;
using AdbcDrivers.HiveServer2.Spark;
using Apache.Arrow;
using Apache.Arrow.Adbc;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Microsoft.IO;
using Moq;
using Moq.Protected;
using Xunit;
using OperationType = AdbcDrivers.Databricks.Telemetry.Proto.Operation.Types.Type;
using StatementType = AdbcDrivers.Databricks.Telemetry.Proto.Statement.Types.Type;

namespace AdbcDrivers.Databricks.Tests.Unit.StatementExecution
{
    public sealed class StatementExecutionStatementTelemetryTests : IDisposable
    {
        private readonly Mock<IStatementExecutionClient> _client = new Mock<IStatementExecutionClient>();
        private readonly CapturingTelemetryExporter _exporter = new CapturingTelemetryExporter { CaptureLifecycleEvents = true };
        private readonly RecyclableMemoryStreamManager _memory = new RecyclableMemoryStreamManager();
        private readonly HttpClient _http;
        private StatementExecutionConnection _connection = null!;

        public StatementExecutionStatementTelemetryTests()
        {
            Mock<HttpMessageHandler> handler = new Mock<HttpMessageHandler>();
            handler.Protected().Setup<Task<HttpResponseMessage>>("SendAsync",
                ItExpr.IsAny<HttpRequestMessage>(), ItExpr.IsAny<CancellationToken>())
                .Returns(() => Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = new StringContent("{\"session_id\":\"session\"}")
                }));
            _http = new HttpClient(handler.Object);
            TelemetryClientManager.ExporterOverride = _exporter;
        }

        private async Task<StatementExecutionStatement> OpenAsync(bool enabled = true)
        {
            Dictionary<string, string> properties = new Dictionary<string, string>
            {
                { SparkParameters.HostName, "test.databricks.com" },
                { DatabricksParameters.WarehouseId, "warehouse" },
                { SparkParameters.AuthType, SparkAuthTypeConstants.Token },
                { SparkParameters.Token, "test-token" },
                { AdbcOptions.Connection.CurrentCatalog, "catalog" },
                { TelemetryConfiguration.PropertyKeyEnabled, enabled ? "true" : "false" },
                { TelemetryConfiguration.PropertyKeyBatchSize, "100" },
                { TelemetryConfiguration.PropertyKeyFlushIntervalMs, "60000" }
            };
            _connection = new StatementExecutionConnection(properties, _http);
            await _connection.OpenAsync();
            return new StatementExecutionStatement(_client.Object, "session", "warehouse", null, null,
                "INLINE_OR_EXTERNAL_LINKS", "ARROW_STREAM", null, "0s", 1, properties,
                _memory, ArrayPool<byte>.Shared, _http, _connection) { SqlQuery = "SELECT 1" };
        }

        private static ExecuteStatementResponse Success(string statementId = "statement", string state = "SUCCEEDED")
        {
            Schema schema = new Schema(new[] { new Field("value", Int64Type.Default, false) }, null);
            using MemoryStream buffer = new MemoryStream();
            using (ArrowStreamWriter writer = new ArrowStreamWriter(buffer, schema, leaveOpen: true))
            {
                using RecordBatch batch = new RecordBatch(schema, new IArrowArray[] { new Int64Array.Builder().Append(1).Build() }, 1);
                writer.WriteRecordBatch(batch);
                writer.WriteRecordBatch(batch);
                writer.WriteEnd();
            }
            return new ExecuteStatementResponse
            {
                StatementId = statementId,
                Status = new StatementStatus { State = state },
                Manifest = new ResultManifest
                {
                    TotalRowCount = 2,
                    ResultCompression = "NONE",
                    Schema = new ResultSchema
                    {
                        Columns = new List<ColumnInfo> { new ColumnInfo { Name = "value", TypeName = "LONG", Position = 0 } }
                    }
                },
                Result = new ResultData { Attachment = buffer.ToArray() }
            };
        }

        private void SetupSuccess(string state = "SUCCEEDED") => _client
            .Setup(source => source.ExecuteStatementAsync(It.IsAny<ExecuteStatementRequest>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(() => Success(state: state));

        private async Task<List<OssSqlDriverTelemetryLog>> LogsAsync(OperationType operation = OperationType.ExecuteStatement)
        {
            if (_connection.TelemetrySession?.TelemetryClient is ITelemetryClient client)
            {
                await client.FlushAsync();
            }
            return _exporter.ExportedLogs.Select(entry => entry.Entry.SqlDriverLog!)
                .Where(log => log.SqlOperation.OperationDetail.OperationType == operation).ToList();
        }

        private static async Task DrainAsync(IArrowArrayStream reader)
        {
            while (await reader.ReadNextRecordBatchAsync() is RecordBatch batch)
            {
                batch.Dispose();
            }
        }

        [Fact]
        public async Task TerminalPost_FullRead_EmitsSqlWithResult()
        {
            using StatementExecutionStatement statement = await OpenAsync();
            SetupSuccess();
            using IArrowArrayStream reader = (await statement.ExecuteQueryAsync()).Stream;
            Assert.IsType<ObservingArrowReader>(reader);
            await DrainAsync(reader);
            reader.Dispose();
            statement.Dispose();
            OssSqlDriverTelemetryLog log = Assert.Single(await LogsAsync());
            Assert.Equal("statement", log.SqlStatementId);
            Assert.Equal(StatementType.Sql, log.SqlOperation.StatementType);
            Assert.Equal(ExecutionResult.Types.Format.InlineArrow, log.SqlOperation.ExecutionResult);
            Assert.True(log.SqlOperation.HasIsCompressed);
            Assert.False(log.SqlOperation.IsCompressed);
            Assert.True(log.SqlOperation.ResultLatency.HasResultSetReadyLatencyMillis);
            Assert.True(log.SqlOperation.ResultLatency.HasResultSetConsumptionLatencyMillis);
        }

        [Fact]
        public async Task RunningPost_CountsStatusPolls()
        {
            using StatementExecutionStatement statement = await OpenAsync();
            SetupSuccess("RUNNING");
            ExecuteStatementResponse completed = Success();
            _client.SetupSequence(source => source.GetStatementAsync("statement", It.IsAny<CancellationToken>()))
                .ReturnsAsync(new GetStatementResponse { StatementId = "statement", Status = new StatementStatus { State = "RUNNING" } })
                .ReturnsAsync(new GetStatementResponse
                {
                    StatementId = "statement", Status = completed.Status, Manifest = completed.Manifest, Result = completed.Result
                });
            using IArrowArrayStream reader = (await statement.ExecuteQueryAsync()).Stream;
            await DrainAsync(reader);
            OperationDetail detail = Assert.Single(await LogsAsync()).SqlOperation.OperationDetail;
            Assert.Equal(2, detail.NOperationStatusCalls);
            Assert.True(detail.OperationStatusLatencyMillis >= 0);
            _client.Verify(source => source.GetStatementAsync("statement", It.IsAny<CancellationToken>()), Times.Exactly(2));
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task SubmitFailure_ReportsIdOnlyWhenIssued(bool issued)
        {
            using StatementExecutionStatement statement = await OpenAsync();
            Exception failure = issued
                ? new DatabricksException("invalid SQL").SetStatementId("failed-id").SetSqlState("42601")
                : new HttpRequestException("503");
            _client.Setup(source => source.ExecuteStatementAsync(It.IsAny<ExecuteStatementRequest>(), It.IsAny<CancellationToken>()))
                .ThrowsAsync(failure);
            Assert.Same(failure, await Assert.ThrowsAnyAsync<Exception>(() => statement.ExecuteQueryAsync()));
            statement.Dispose();
            OssSqlDriverTelemetryLog log = Assert.Single(await LogsAsync());
            Assert.Equal(failure.GetType().Name, log.ErrorInfo.ErrorName);
            Assert.Equal(issued, log.HasSqlStatementId);
            if (issued)
            {
                Assert.Equal("failed-id", log.SqlStatementId);
                _client.Verify(source => source.CloseStatementAsync("failed-id", It.IsAny<CancellationToken>()), Times.Once());
                OssSqlDriverTelemetryLog close = Assert.Single(await LogsAsync(OperationType.CloseStatement));
                Assert.Equal("failed-id", close.SqlStatementId);
            }
            Assert.Null(log.SqlOperation.ResultLatency);
            Assert.False(log.SqlOperation.HasExecutionResult);
            Assert.False(log.SqlOperation.HasIsCompressed);
            if (!issued)
            {
                _client.Verify(source => source.CloseStatementAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Never());
                Assert.Empty(await LogsAsync(OperationType.CloseStatement));
            }
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task EarlyDispose_ConsumptionLatencyIsAbsent(bool readBatch)
        {
            using StatementExecutionStatement statement = await OpenAsync();
            SetupSuccess();
            using IArrowArrayStream reader = (await statement.ExecuteQueryAsync()).Stream;
            if (readBatch)
            {
                using RecordBatch? batch = await reader.ReadNextRecordBatchAsync();
                Assert.NotNull(batch);
                reader.Dispose();
            }
            else
            {
                statement.Dispose();
            }
            OssSqlDriverTelemetryLog log = Assert.Single(await LogsAsync());
            Assert.Equal(readBatch, log.SqlOperation.ResultLatency != null);
            Assert.False(log.SqlOperation.ResultLatency?.HasResultSetConsumptionLatencyMillis ?? false);
        }

        [Fact]
        public async Task ExecuteUpdate_EmitsAtReturnWithoutResultLatency()
        {
            using StatementExecutionStatement statement = await OpenAsync();
            SetupSuccess();
            await statement.ExecuteUpdateAsync();
            OssSqlDriverTelemetryLog log = Assert.Single(await LogsAsync());
            Assert.Equal(StatementType.Update, log.SqlOperation.StatementType);
            Assert.Null(log.SqlOperation.ResultLatency);
        }

        [Fact]
        public async Task Reexecute_FinalizesPreviousAndDoesNotLeakItsIdOnSubmitFailure()
        {
            using StatementExecutionStatement statement = await OpenAsync();
            _client.SetupSequence(source => source.ExecuteStatementAsync(It.IsAny<ExecuteStatementRequest>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync(Success("first"))
                .ReturnsAsync(Success("second"))
                .ThrowsAsync(new HttpRequestException("503"));
            using IArrowArrayStream first = (await statement.ExecuteQueryAsync()).Stream;
            using IArrowArrayStream second = (await statement.ExecuteQueryAsync()).Stream;
            Assert.Equal("first", Assert.Single(await LogsAsync()).SqlStatementId);
            first.Dispose();
            Assert.Single(await LogsAsync());
            await Assert.ThrowsAsync<HttpRequestException>(() => statement.ExecuteQueryAsync());
            second.Dispose();
            List<OssSqlDriverTelemetryLog> logs = await LogsAsync();
            Assert.Equal(3, logs.Count);
            Assert.Equal(new[] { "first", "second" }, logs.Where(log => log.HasSqlStatementId)
                .Select(log => log.SqlStatementId).OrderBy(statementId => statementId));
            Assert.Single(logs, log => !log.HasSqlStatementId);
        }

        [Theory]
        [InlineData("SUCCEEDED")]
        [InlineData("CLOSED")]
        public async Task Lifecycle_CancelPerCallAndCloseOnce(string state)
        {
            using StatementExecutionStatement statement = await OpenAsync();
            SetupSuccess(state);
            statement.Cancel();
            using IArrowArrayStream reader = (await statement.ExecuteQueryAsync()).Stream;
            statement.Cancel();
            statement.Cancel();
            statement.Dispose();
            statement.Dispose();
            OssSqlDriverTelemetryLog close = Assert.Single(await LogsAsync(OperationType.CloseStatement));
            Assert.Equal("statement", close.SqlStatementId);
            Assert.True(close.HasOperationLatencyMs);
            Assert.True(close.OperationLatencyMs >= 0);
            List<OssSqlDriverTelemetryLog> cancels = await LogsAsync(OperationType.CancelStatement);
            Assert.Equal(3, cancels.Count);
            Assert.All(cancels, log => Assert.True(log.OperationLatencyMs >= 0));
            _client.Verify(source => source.CloseStatementAsync("statement", It.IsAny<CancellationToken>()),
                state == "CLOSED" ? Times.Never() : Times.Once());
        }

        [Fact]
        public async Task OpenAndFailedCancel_EmitSpans()
        {
            var stopped = new ConcurrentQueue<Activity>();
            using var listener = new ActivityListener
            {
                ShouldListenTo = source => source.Name == "AdbcDrivers.Databricks",
                Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
                ActivityStopped = stopped.Enqueue
            };
            ActivitySource.AddActivityListener(listener);

            using StatementExecutionStatement statement = await OpenAsync();
            _client.Setup(source => source.ExecuteStatementAsync(It.IsAny<ExecuteStatementRequest>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync(() => Success("statement-spans"));
            _client.Setup(source => source.CancelStatementAsync("statement-spans", It.IsAny<CancellationToken>()))
                .ThrowsAsync(new InvalidOperationException("cancel failed"));
            using IArrowArrayStream reader = (await statement.ExecuteQueryAsync()).Stream;
            statement.Cancel();

            Assert.Contains(stopped, activity => activity.OperationName.EndsWith("StatementExecutionConnection.OpenAsync")
                && Equals(activity.GetTagItem("warehouse_id"), "warehouse")
                && Equals(activity.GetTagItem("session_id"), "session"));
            Activity cancel = Assert.Single(stopped, activity => activity.OperationName.EndsWith("StatementExecutionStatement.Cancel")
                && Equals(activity.GetTagItem(StatementExecutionEvent.StatementId), "statement-spans"));
            Assert.Equal(ActivityStatusCode.Error, cancel.Status);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task CancelAndClose_CarryInternalCall(bool internalCall)
        {
            using StatementExecutionStatement statement = await OpenAsync();
            statement.IsInternalCall = internalCall;
            SetupSuccess();
            using IArrowArrayStream reader = (await statement.ExecuteQueryAsync()).Stream;
            statement.Cancel();
            statement.Dispose();
            Assert.Equal(internalCall, Assert.Single(await LogsAsync()).SqlOperation.OperationDetail.IsInternalCall);
            Assert.Equal(internalCall, Assert.Single(await LogsAsync(OperationType.CancelStatement)).SqlOperation.OperationDetail.IsInternalCall);
            Assert.Equal(internalCall, Assert.Single(await LogsAsync(OperationType.CloseStatement)).SqlOperation.OperationDetail.IsInternalCall);
        }

        [Fact]
        public async Task TelemetryDisabled_DoesNotWrapOrEmit()
        {
            using StatementExecutionStatement statement = await OpenAsync(enabled: false);
            SetupSuccess();
            using IArrowArrayStream reader = (await statement.ExecuteQueryAsync()).Stream;
            Assert.IsNotType<ObservingArrowReader>(reader);
            await DrainAsync(reader);
            statement.Dispose();
            _connection.Dispose();
            Assert.Empty(_exporter.ExportedLogs);
        }

        public void Dispose()
        {
            _connection?.Dispose();
            TelemetryClientManager.ExporterOverride = null;
            _http.Dispose();
        }
    }
}
