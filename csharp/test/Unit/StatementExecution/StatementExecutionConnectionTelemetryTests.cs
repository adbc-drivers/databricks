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
using System.Net;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using AdbcDrivers.Databricks.StatementExecution;
using AdbcDrivers.Databricks.Telemetry;
using AdbcDrivers.Databricks.Telemetry.Proto;
using AdbcDrivers.Databricks.Tests.E2E.Telemetry;
using AdbcDrivers.HiveServer2.Spark;
using Apache.Arrow.Adbc;
using Moq;
using Moq.Protected;
using Xunit;

namespace AdbcDrivers.Databricks.Tests.Unit.StatementExecution
{
    public sealed class StatementExecutionConnectionTelemetryTests : IDisposable
    {
        private readonly CapturingTelemetryExporter _exporter = new CapturingTelemetryExporter
        {
            CaptureLifecycleEvents = true
        };
        private readonly HttpClient _httpClient;

        public StatementExecutionConnectionTelemetryTests()
        {
            Mock<HttpMessageHandler> handler = new Mock<HttpMessageHandler>();
            handler.Protected()
                .Setup<Task<HttpResponseMessage>>("SendAsync",
                    ItExpr.IsAny<HttpRequestMessage>(),
                    ItExpr.IsAny<CancellationToken>())
                .Returns(() => Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = new StringContent("{\"session_id\":\"session-1\"}")
                }));
            _httpClient = new HttpClient(handler.Object);
            TelemetryClientManager.ExporterOverride = _exporter;
        }

        public void Dispose()
        {
            TelemetryClientManager.ExporterOverride = null;
            _httpClient.Dispose();
        }

        private StatementExecutionConnection CreateConnection(bool failTelemetryInitialization = false)
        {
            Dictionary<string, string> properties = new Dictionary<string, string>
            {
                { SparkParameters.HostName, "test.databricks.com" },
                { DatabricksParameters.WarehouseId, "warehouse-1" },
                { SparkParameters.AuthType, failTelemetryInitialization ? SparkAuthTypeConstants.OAuth : SparkAuthTypeConstants.Token },
                { SparkParameters.Token, "test-token" },
                { AdbcOptions.Connection.CurrentCatalog, "test_catalog" },
                { TelemetryConfiguration.PropertyKeyEnabled, "true" },
                { TelemetryConfiguration.PropertyKeyBatchSize, "100" },
                { TelemetryConfiguration.PropertyKeyFlushIntervalMs, "60000" }
            };
            if (failTelemetryInitialization)
            {
                properties[DatabricksParameters.OAuthGrantType] = DatabricksConstants.OAuthGrantTypes.ClientCredentials;
            }
            return new StatementExecutionConnection(properties, _httpClient);
        }

        [Fact]
        public async Task OpenAsync_TelemetryEnabled_EmitsOneCreateSessionWithSeaMode()
        {
            using StatementExecutionConnection connection = CreateConnection();
            ITelemetryClient? client = null;
            try
            {
                await connection.OpenAsync();
                await connection.OpenAsync();
                TelemetrySessionContext session = Assert.IsType<TelemetrySessionContext>(connection.TelemetrySession);
                client = session.TelemetryClient;
                await client.FlushAsync();

                OssSqlDriverTelemetryLog log = Assert.Single(_exporter.ExportedLogs).Entry!.SqlDriverLog!;
                Assert.Equal(Operation.Types.Type.CreateSession, log.SqlOperation.OperationDetail.OperationType);
                Assert.Equal("session-1", log.SessionId);
                Assert.Equal(DriverMode.Types.Type.Sea, log.DriverConnectionParams.Mode);
                Assert.Equal(1000, log.DriverConnectionParams.AsyncPollIntervalMillis);
                Assert.True(log.DriverConnectionParams.EnableDirectResults);
                Assert.Equal("test.databricks.com", log.DriverConnectionParams.HostInfo.HostUrl);
                Assert.Same(session.SystemConfiguration, log.SystemConfiguration);
                Assert.False(string.IsNullOrWhiteSpace(log.SystemConfiguration.DriverVersion));
                Assert.Equal("pat", log.AuthType);
            }
            finally
            {
                connection.Dispose();
                if (client != null)
                {
                    await client.CloseAsync();
                }
            }
        }

        [Fact]
        public async Task Dispose_EmitsOneDeleteSessionAndExportsBeforeReturning()
        {
            using StatementExecutionConnection connection = CreateConnection();
            await connection.OpenAsync();
            ITelemetryClient client = connection.TelemetrySession!.TelemetryClient;
            try
            {
                Assert.Empty(_exporter.ExportedLogs);
                connection.Dispose();

                Assert.Equal(2, _exporter.ExportedLogs.Count);
                OssSqlDriverTelemetryLog log = Assert.Single(_exporter.ExportedLogs,
                    entry => entry.Entry!.SqlDriverLog!.SqlOperation.OperationDetail.OperationType == Operation.Types.Type.DeleteSession)
                    .Entry!.SqlDriverLog!;
                Assert.Equal("session-1", log.SessionId);
                Assert.True(log.HasOperationLatencyMs);
                Assert.True(log.OperationLatencyMs >= 0);
                Assert.Null(connection.TelemetrySession);

                connection.Dispose();
                Assert.Equal(2, _exporter.ExportedLogs.Count);
            }
            finally
            {
                connection.Dispose();
                await client.CloseAsync();
            }
        }

        [Fact]
        public async Task OpenAsync_TelemetryInitializationFails_OpensWithoutEvents()
        {
            using StatementExecutionConnection connection = CreateConnection(failTelemetryInitialization: true);
            await connection.OpenAsync();

            Assert.Null(connection.TelemetrySession);
            Assert.Same(NoOpConnectionTelemetry.Instance, connection.Telemetry);
            connection.Dispose();
            Assert.Empty(_exporter.ExportedLogs);
        }
    }
}
