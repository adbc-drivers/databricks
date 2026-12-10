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
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using AdbcDrivers.Databricks.StatementExecution;
using AdbcDrivers.Databricks.Telemetry.TagDefinitions;
using AdbcDrivers.HiveServer2;
using Apache.Arrow.Adbc;
using Apache.Arrow.Adbc.Telemetry.Traces.Listeners;
using AdbcDrivers.HiveServer2.Spark;
using Microsoft.IO;
using Moq;
using Moq.Protected;
using Xunit;

namespace AdbcDrivers.Databricks.Tests.Unit.StatementExecution
{
    /// <summary>
    /// Tests that query timeout (adbc.apache.statement.query_timeout_s) is enforced
    /// during polling in PollUntilCompleteAsync (PECO-2937).
    /// </summary>
    public class StatementExecutionQueryTimeoutTests : IDisposable
    {
        private const string StatementId = "stmt-timeout-test";
        private readonly Mock<IStatementExecutionClient> _mockClient;
        private readonly HttpClient _httpClient;
        private readonly RecyclableMemoryStreamManager _memoryManager;

        public StatementExecutionQueryTimeoutTests()
        {
            _mockClient = new Mock<IStatementExecutionClient>();
            _memoryManager = new RecyclableMemoryStreamManager();

            // Minimal HTTP client for creating StatementExecutionConnection (tracing only)
            var handler = new Mock<HttpMessageHandler>();
            handler.Protected()
                .Setup<Task<HttpResponseMessage>>("SendAsync",
                    ItExpr.IsAny<HttpRequestMessage>(),
                    ItExpr.IsAny<CancellationToken>())
                .ReturnsAsync(new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = new StringContent(JsonSerializer.Serialize(new { session_id = "s1" }))
                });
            _httpClient = new HttpClient(handler.Object);
        }

        private StatementExecutionStatement CreateStatement(int queryTimeoutSeconds, int pollingIntervalMs = 50)
        {
            return CreateStatement(queryTimeoutSeconds.ToString(), pollingIntervalMs);
        }

        private StatementExecutionStatement CreateStatement(string queryTimeoutSeconds, int pollingIntervalMs = 50)
        {
            return CreateStatement(queryTimeoutSeconds, pollingIntervalMs, null, out _);
        }

        private StatementExecutionStatement CreateStatement(
            string queryTimeoutSeconds, int pollingIntervalMs, string? tracesLocation, out StatementExecutionConnection connection)
        {
            var properties = new Dictionary<string, string>
            {
                { SparkParameters.HostName, "test.databricks.com" },
                { DatabricksParameters.WarehouseId, "wh-1" },
                { SparkParameters.AccessToken, "token" },
                { ApacheParameters.QueryTimeoutSeconds, queryTimeoutSeconds }
            };
            if (tracesLocation != null)
            {
                properties[ListenersOptions.Exporter] = ListenersOptions.Exporters.AdbcFile;
                properties[ListenersOptions.AdbcFile.Location] = tracesLocation;
            }

            connection = new StatementExecutionConnection(properties, _httpClient);

            var stmt = new StatementExecutionStatement(
                _mockClient.Object,
                sessionId: "session-1",
                warehouseId: "wh-1",
                catalog: null,
                schema: null,
                resultDisposition: "INLINE_OR_EXTERNAL_LINKS",
                resultFormat: "ARROW_STREAM",
                resultCompression: null,
                waitTimeout: "0s",
                pollingIntervalMs: pollingIntervalMs,
                properties: properties,
                recyclableMemoryStreamManager: _memoryManager,
                lz4BufferPool: System.Buffers.ArrayPool<byte>.Shared,
                httpClient: _httpClient,
                connection: connection);

            stmt.SqlQuery = "SELECT 1";
            return stmt;
        }

        [Theory]
        [InlineData("zero")]
        [InlineData("-2147483648")]
        [InlineData("2147483648")]
        [InlineData("-1")]
        public void ConnectionProperty_InvalidQueryTimeout_ThrowsArgumentOutOfRangeException(string value)
        {
            Assert.Throws<ArgumentOutOfRangeException>(() => CreateStatement(value));
        }

        [Theory]
        [InlineData("0")]
        [InlineData("1")]
        [InlineData("2147483647")]
        public void SetOption_ValidQueryTimeout_DoesNotThrow(string value)
        {
            using var statement = CreateStatement(queryTimeoutSeconds: 30);

            statement.SetOption(ApacheParameters.QueryTimeoutSeconds, value);
        }

        [Theory]
        [InlineData("zero")]
        [InlineData("-2147483648")]
        [InlineData("2147483648")]
        [InlineData("-1")]
        public void SetOption_InvalidQueryTimeout_ThrowsArgumentOutOfRangeException(string value)
        {
            using var statement = CreateStatement(queryTimeoutSeconds: 30);

            Assert.Throws<ArgumentOutOfRangeException>(() =>
                statement.SetOption(ApacheParameters.QueryTimeoutSeconds, value));
        }

        private void SetupExecuteReturnsRunning()
        {
            _mockClient
                .Setup(c => c.ExecuteStatementAsync(It.IsAny<ExecuteStatementRequest>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync(new ExecuteStatementResponse
                {
                    StatementId = StatementId,
                    Status = new StatementStatus { State = "RUNNING" }
                });
        }

        [Theory]
        [InlineData("PENDING", false)]
        [InlineData("RUNNING", false)]
        [InlineData("PENDING", true)]
        [InlineData("RUNNING", true)]
        public async Task Execution_PollsBeforeWaitingForInterval(string initialState, bool update)
        {
            _mockClient
                .Setup(client => client.ExecuteStatementAsync(It.IsAny<ExecuteStatementRequest>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync(new ExecuteStatementResponse
                {
                    StatementId = StatementId,
                    Status = new StatementStatus { State = initialState }
                });
            _mockClient
                .Setup(client => client.GetStatementAsync(StatementId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(new GetStatementResponse
                {
                    StatementId = StatementId,
                    Status = new StatementStatus { State = "SUCCEEDED" },
                    Manifest = new ResultManifest { Format = "ARROW_STREAM", Chunks = new List<ResultChunk>() }
                });

            using var statement = CreateStatement(queryTimeoutSeconds: 1, pollingIntervalMs: 10000);
            using var cancellation = new CancellationTokenSource();
            Task execution = update
                ? statement.ExecuteUpdateAsync(cancellation.Token)
                : statement.ExecuteQueryAsync(cancellation.Token);
            try
            {
                _mockClient.Verify(client => client.GetStatementAsync(StatementId, It.IsAny<CancellationToken>()), Times.Once);
                await execution;
            }
            finally
            {
                cancellation.Cancel();
                try { await execution; }
                catch (OperationCanceledException) { }
            }
        }

        [Theory]
        [InlineData("PENDING")]
        [InlineData("RUNNING")]
        public async Task Execution_WaitsBetweenIncompletePolls(string state)
        {
            SetupExecuteReturnsRunning();
            _mockClient
                .SetupSequence(client => client.GetStatementAsync(StatementId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(new GetStatementResponse { StatementId = StatementId, Status = new StatementStatus { State = state } })
                .ReturnsAsync(new GetStatementResponse
                {
                    StatementId = StatementId,
                    Status = new StatementStatus { State = "SUCCEEDED" },
                    Manifest = new ResultManifest { Format = "ARROW_STREAM", Chunks = new List<ResultChunk>() }
                });

            using var statement = CreateStatement(queryTimeoutSeconds: 0, pollingIntervalMs: 10000);
            using var cancellation = new CancellationTokenSource();
            var execution = statement.ExecuteQueryAsync(cancellation.Token);
            try
            {
                _mockClient.Verify(client => client.GetStatementAsync(StatementId, It.IsAny<CancellationToken>()), Times.Once);
                Assert.False(execution.IsCompleted);
                cancellation.Cancel();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => execution);
                _mockClient.Verify(client => client.GetStatementAsync(StatementId, It.IsAny<CancellationToken>()), Times.Once);
                _mockClient.Verify(client => client.CancelStatementAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Never);
            }
            finally
            {
                cancellation.Cancel();
                try { await execution; }
                catch (OperationCanceledException) { }
            }
        }

        [Fact]
        public async Task Execution_ConfiguredPollIntervalCanExceedQueryTimeout()
        {
            SetupExecuteReturnsRunning();
            _mockClient
                .SetupSequence(client => client.GetStatementAsync(StatementId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(new GetStatementResponse { StatementId = StatementId, Status = new StatementStatus { State = "RUNNING" } })
                .ReturnsAsync(new GetStatementResponse
                {
                    StatementId = StatementId,
                    Status = new StatementStatus { State = "SUCCEEDED" },
                    Manifest = new ResultManifest { Format = "ARROW_STREAM", Chunks = new List<ResultChunk>() }
                });
            _mockClient
                .Setup(client => client.CancelStatementAsync(StatementId, It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            using var statement = CreateStatement(queryTimeoutSeconds: 2, pollingIntervalMs: 10000);
            await Assert.ThrowsAsync<TimeoutException>(() => statement.ExecuteQueryAsync(CancellationToken.None));

            _mockClient.Verify(client => client.GetStatementAsync(StatementId, It.IsAny<CancellationToken>()), Times.Once);
            _mockClient.Verify(client => client.CancelStatementAsync(StatementId, It.IsAny<CancellationToken>()), Times.Once);
        }

        [Fact]
        public async Task ExecuteQueryAsync_NoTimeout_CompletesNormally()
        {
            SetupExecuteReturnsRunning();

            // GetStatement: first call returns RUNNING, second returns SUCCEEDED
            var callCount = 0;
            _mockClient
                .Setup(c => c.GetStatementAsync(StatementId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(() =>
                {
                    callCount++;
                    return callCount == 1
                        ? new GetStatementResponse { StatementId = StatementId, Status = new StatementStatus { State = "RUNNING" } }
                        : new GetStatementResponse
                        {
                            StatementId = StatementId,
                            Status = new StatementStatus { State = "SUCCEEDED" },
                            Manifest = new ResultManifest { Format = "ARROW_STREAM", Chunks = new System.Collections.Generic.List<ResultChunk>() }
                        };
                });

            using var stmt = CreateStatement(queryTimeoutSeconds: 0);
            var result = await stmt.ExecuteQueryAsync(CancellationToken.None);

            Assert.NotNull(result);
            Assert.Equal(0, result.RowCount);
        }

        [Fact]
        public async Task ExecuteQueryAsync_EmitsExecuteAndPollSpans()
        {
            SetupExecuteReturnsRunning();
            var callCount = 0;
            _mockClient
                .Setup(c => c.GetStatementAsync(StatementId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(() => ++callCount == 1
                    ? new GetStatementResponse { StatementId = StatementId, Status = new StatementStatus { State = "RUNNING" } }
                    : new GetStatementResponse
                    {
                        StatementId = StatementId,
                        Status = new StatementStatus { State = "SUCCEEDED" },
                        Manifest = new ResultManifest { Format = "ARROW_STREAM", Chunks = new List<ResultChunk>() }
                    });

            var stopped = new ConcurrentQueue<Activity>();
            using var listener = new ActivityListener
            {
                ShouldListenTo = source => source.Name == "AdbcDrivers.Databricks",
                Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
                ActivityStopped = stopped.Enqueue
            };
            ActivitySource.AddActivityListener(listener);

            using var stmt = CreateStatement(queryTimeoutSeconds: 0);
            await stmt.ExecuteQueryAsync(CancellationToken.None);

            Activity execute = Assert.Single(stopped, a =>
                a.OperationName.EndsWith(".ExecuteQueryInternalAsync")
                && Equals(a.GetTagItem(StatementExecutionEvent.StatementId), StatementId));
            Assert.Equal("inline", execute.GetTagItem(StatementExecutionEvent.ResultFormat));
            Assert.Equal(false, execute.GetTagItem(StatementExecutionEvent.ResultCompressionEnabled));
            Assert.Contains(execute.Events, e => e.Name == "statement.execute.submitted");
            Assert.Contains(execute.Events, e => e.Name == "statement.execute.completed");

            var polls = stopped.Where(a => a.OperationName == "PollOperationStatus" && a.ParentSpanId == execute.SpanId).ToList();
            Assert.Equal(2, polls.Count);
            Assert.All(polls, p => Assert.NotNull(p.GetTagItem(StatementExecutionEvent.PollLatencyMs)));
            Assert.Contains(polls, p => Equals(p.GetTagItem(StatementExecutionEvent.PollCount), 2));
        }

        [Fact]
        public async Task AdbcFileExporter_WritesOnlyThisConnectionsSpans()
        {
            SetupExecuteReturnsRunning();
            _mockClient
                .Setup(c => c.GetStatementAsync(StatementId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(new GetStatementResponse
                {
                    StatementId = StatementId,
                    Status = new StatementStatus { State = "SUCCEEDED" },
                    Manifest = new ResultManifest { Format = "ARROW_STREAM", Chunks = new List<ResultChunk>() }
                });
            string used = Directory.CreateDirectory(Path.Combine(Path.GetTempPath(), "adbc-traces-" + Guid.NewGuid().ToString("N"))).FullName;
            string idle = Directory.CreateDirectory(Path.Combine(Path.GetTempPath(), "adbc-traces-" + Guid.NewGuid().ToString("N"))).FullName;
            try
            {
                StatementExecutionStatement stmt = CreateStatement("0", 50, used, out StatementExecutionConnection usedConnection);
                CreateStatement("0", 50, idle, out StatementExecutionConnection idleConnection).Dispose();
                await stmt.ExecuteQueryAsync(CancellationToken.None);
                stmt.Dispose();
                usedConnection.Dispose();
                idleConnection.Dispose();

                Assert.Contains("ExecuteQueryInternalAsync", ReadTraces(used));
                Assert.DoesNotContain("ExecuteQueryInternalAsync", ReadTraces(idle));
            }
            finally
            {
                Directory.Delete(used, recursive: true);
                Directory.Delete(idle, recursive: true);
            }
        }

        private static string ReadTraces(string directory) =>
            string.Concat(Directory.GetFiles(directory, "*", SearchOption.AllDirectories).Select(File.ReadAllText));

        [Fact]
        public void ExecuteQuery_UnderBlockedSynchronizationContext_DoesNotDeadlock()
        {
            SetupExecuteReturnsRunning();
            _mockClient
                .Setup(c => c.GetStatementAsync(StatementId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(new GetStatementResponse
                {
                    StatementId = StatementId,
                    Status = new StatementStatus { State = "SUCCEEDED" },
                    Manifest = new ResultManifest { Format = "ARROW_STREAM", Chunks = new List<ResultChunk>() }
                });
            using var stmt = CreateStatement(queryTimeoutSeconds: 0);

            Exception? error = null;
            var thread = new Thread(() =>
            {
                SynchronizationContext.SetSynchronizationContext(new NeverRunsPostedWorkContext());
                try { stmt.ExecuteQuery(); }
                catch (Exception ex) { error = ex; }
            }) { IsBackground = true };
            thread.Start();

            Assert.True(thread.Join(TimeSpan.FromSeconds(10)), "ExecuteQuery deadlocked on the caller's SynchronizationContext.");
            Assert.Null(error);
        }

        // Like a UI thread blocked in ExecuteQuery(): work posted back to it never runs.
        private sealed class NeverRunsPostedWorkContext : SynchronizationContext
        {
            public override void Post(SendOrPostCallback d, object? state) { }
        }

        [Fact]
        public async Task ExecuteQueryAsync_WithTimeout_CompletesBeforeTimeout()
        {
            SetupExecuteReturnsRunning();

            // Returns SUCCEEDED on first GetStatement poll
            _mockClient
                .Setup(c => c.GetStatementAsync(StatementId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(new GetStatementResponse
                {
                    StatementId = StatementId,
                    Status = new StatementStatus { State = "SUCCEEDED" },
                    Manifest = new ResultManifest { Format = "ARROW_STREAM", Chunks = new System.Collections.Generic.List<ResultChunk>() }
                });

            using var stmt = CreateStatement(queryTimeoutSeconds: 30);
            var result = await stmt.ExecuteQueryAsync(CancellationToken.None);

            Assert.NotNull(result);
        }

        [Fact]
        public async Task ExecuteQueryAsync_TimeoutExpires_ThrowsTimeoutExceptionAndCancelsStatement()
        {
            SetupExecuteReturnsRunning();

            // GetStatement always returns RUNNING (query never finishes)
            _mockClient
                .Setup(c => c.GetStatementAsync(StatementId, It.IsAny<CancellationToken>()))
                .Returns<string, CancellationToken>(async (id, ct) =>
                {
                    await Task.Delay(Timeout.InfiniteTimeSpan, ct);
                    return null!; // never reached
                });

            _mockClient
                .Setup(c => c.CancelStatementAsync(StatementId, It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            using var stmt = CreateStatement(queryTimeoutSeconds: 1, pollingIntervalMs: 50);

            var ex = await Assert.ThrowsAsync<TimeoutException>(() =>
                stmt.ExecuteQueryAsync(CancellationToken.None));

            Assert.Contains("timed out", ex.Message, StringComparison.OrdinalIgnoreCase);
            Assert.Contains(StatementId, ex.Message);
            Assert.Contains("1", ex.Message); // timeout value
            Assert.Contains(ApacheParameters.QueryTimeoutSeconds, ex.Message);

            // Server-side cancel should have been called
            _mockClient.Verify(c =>
                c.CancelStatementAsync(StatementId, It.IsAny<CancellationToken>()),
                Times.Once);
        }

        [Fact]
        public async Task ExecuteQueryAsync_CallerCancels_ThrowsOperationCanceledNotTimeoutMessage()
        {
            SetupExecuteReturnsRunning();

            _mockClient
                .Setup(c => c.GetStatementAsync(StatementId, It.IsAny<CancellationToken>()))
                .Returns<string, CancellationToken>(async (id, ct) =>
                {
                    await Task.Delay(Timeout.InfiniteTimeSpan, ct);
                    return null!;
                });

            using var cts = new CancellationTokenSource(millisecondsDelay: 200);
            using var stmt = CreateStatement(queryTimeoutSeconds: 30, pollingIntervalMs: 50);

            // Should throw OperationCanceledException, not AdbcException with timeout message
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                stmt.ExecuteQueryAsync(cts.Token));

            // Server-side cancel should NOT have been called (it's the caller who cancelled)
            _mockClient.Verify(c =>
                c.CancelStatementAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()),
                Times.Never);
        }

        [Fact]
        public async Task ExecuteQueryAsync_ZeroTimeout_DisablesTimeout()
        {
            SetupExecuteReturnsRunning();

            var callCount = 0;
            _mockClient
                .Setup(c => c.GetStatementAsync(StatementId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(() =>
                {
                    callCount++;
                    if (callCount < 3) return new GetStatementResponse { StatementId = StatementId, Status = new StatementStatus { State = "RUNNING" } };
                    return new GetStatementResponse
                    {
                        StatementId = StatementId,
                        Status = new StatementStatus { State = "SUCCEEDED" },
                        Manifest = new ResultManifest { Format = "ARROW_STREAM", Chunks = new System.Collections.Generic.List<ResultChunk>() }
                    };
                });

            using var stmt = CreateStatement(queryTimeoutSeconds: 0);
            var result = await stmt.ExecuteQueryAsync(CancellationToken.None);

            Assert.NotNull(result);
            Assert.Equal(3, callCount);
        }

        [Fact]
        public async Task ExecuteUpdateAsync_TimeoutExpires_ThrowsTimeoutExceptionAndCancelsStatement()
        {
            SetupExecuteReturnsRunning();

            _mockClient
                .Setup(c => c.GetStatementAsync(StatementId, It.IsAny<CancellationToken>()))
                .Returns<string, CancellationToken>(async (id, ct) =>
                {
                    await Task.Delay(Timeout.InfiniteTimeSpan, ct);
                    return null!;
                });

            _mockClient
                .Setup(c => c.CancelStatementAsync(StatementId, It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            using var stmt = CreateStatement(queryTimeoutSeconds: 1, pollingIntervalMs: 50);

            var ex = await Assert.ThrowsAsync<TimeoutException>(() =>
                stmt.ExecuteUpdateAsync(CancellationToken.None));

            Assert.Contains("timed out", ex.Message, StringComparison.OrdinalIgnoreCase);
            _mockClient.Verify(c =>
                c.CancelStatementAsync(StatementId, It.IsAny<CancellationToken>()),
                Times.Once);
        }

        [Fact]
        public async Task ExecuteQueryAsync_CancelStatementFails_TimeoutExceptionStillThrown()
        {
            SetupExecuteReturnsRunning();

            _mockClient
                .Setup(c => c.GetStatementAsync(StatementId, It.IsAny<CancellationToken>()))
                .Returns<string, CancellationToken>(async (id, ct) =>
                {
                    await Task.Delay(Timeout.InfiniteTimeSpan, ct);
                    return null!;
                });

            // Cancel fails — should not suppress the timeout exception
            _mockClient
                .Setup(c => c.CancelStatementAsync(StatementId, It.IsAny<CancellationToken>()))
                .ThrowsAsync(new Exception("Network error"));

            using var stmt = CreateStatement(queryTimeoutSeconds: 1, pollingIntervalMs: 50);

            var ex = await Assert.ThrowsAsync<TimeoutException>(() =>
                stmt.ExecuteQueryAsync(CancellationToken.None));

            Assert.Contains("timed out", ex.Message, StringComparison.OrdinalIgnoreCase);
        }

        public void Dispose()
        {
            _httpClient?.Dispose();
            GC.SuppressFinalize(this);
        }
    }
}
