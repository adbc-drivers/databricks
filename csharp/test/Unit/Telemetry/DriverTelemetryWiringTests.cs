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
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdbcDrivers.Databricks.Telemetry;
using AdbcDrivers.Databricks.Telemetry.Models;
using AdbcDrivers.HiveServer2.Spark;
using OperationType = AdbcDrivers.Databricks.Telemetry.Proto.Operation.Types.Type;
using StatementType = AdbcDrivers.Databricks.Telemetry.Proto.Statement.Types.Type;
using Xunit;

namespace AdbcDrivers.Databricks.Tests.Unit.Telemetry
{
    /// <summary>
    /// Tests that the four PECO-2991 lifecycle hooks
    /// (CREATE_SESSION / DELETE_SESSION / CANCEL_STATEMENT / CLOSE_STATEMENT) actually
    /// invoke <see cref="IConnectionTelemetry.EmitOperationTelemetry"/> from the production
    /// call sites. <see cref="ConnectionTelemetryOperationEmissionTests"/> covers the
    /// emit method itself; this file covers the wiring around it.
    /// </summary>
    public class DriverTelemetryWiringTests
    {
        /// <summary>
        /// No-op <see cref="ITelemetryClient"/> used to satisfy the
        /// <c>session?.TelemetryClient != null</c> gate in <c>DatabricksStatement</c>'s
        /// Cancel/Dispose paths so the wiring tests can observe the
        /// <see cref="RecordingTelemetry"/> calls.
        /// </summary>
        private sealed class StubTelemetryClient : ITelemetryClient
        {
            public List<TelemetryFrontendLog> Logs { get; } = new();
            public void Enqueue(TelemetryFrontendLog log) => Logs.Add(log);
            public Task FlushAsync(CancellationToken ct = default) => Task.CompletedTask;
            public Task CloseAsync() => Task.CompletedTask;
            public ValueTask DisposeAsync() => default;
        }

        /// <summary>
        /// Records every <c>EmitOperationTelemetry</c> call so tests can assert which
        /// operation types fired and in what order.
        /// </summary>
        private sealed class RecordingTelemetry : IConnectionTelemetry
        {
            public List<OperationType> Calls { get; } = new();
            public List<Exception?> Errors { get; } = new();
            public List<string?> StatementIds { get; } = new();
            public List<bool> InternalCalls { get; } = new();
            public Dictionary<OperationType, long> LatenciesByOp { get; } = new();
            public TelemetrySessionContext? Session { get; }
                = new TelemetrySessionContext
                {
                    SessionId = "test-session",
                    TelemetryClient = new StubTelemetryClient(),
                };
            public int DisposeCount { get; private set; }
            public Task DisposeTask { get; set; } = Task.CompletedTask;

            public T ExecuteWithMetadataTelemetry<T>(
                OperationType operationType,
                Func<T> operation,
                System.Diagnostics.Activity? activity) => operation();

            public void EmitOperationTelemetry(
                OperationType operationType,
                StatementType statementType,
                string? statementId,
                long elapsedMs,
                Exception? error,
                bool isInternalCall = false)
            {
                Calls.Add(operationType);
                Errors.Add(error);
                StatementIds.Add(statementId);
                InternalCalls.Add(isInternalCall);
                LatenciesByOp[operationType] = elapsedMs;
            }

            public Task DisposeAsync()
            {
                DisposeCount++;
                return DisposeTask;
            }
        }

        private static DatabricksConnection CreateConnection()
        {
            var properties = new Dictionary<string, string>
            {
                [SparkParameters.HostName] = "test.databricks.com",
                [SparkParameters.Token] = "test-token",
            };
            return new DatabricksConnection(properties);
        }

        [Fact]
        public void EmitCreateSessionTelemetry_FiresCreateSession()
        {
            using var connection = CreateConnection();
            var fake = new RecordingTelemetry();
            connection.TelemetryForTesting = fake;

            connection.EmitCreateSessionTelemetry();

            Assert.Equal(new[] { OperationType.CreateSession }, fake.Calls);
            Assert.Null(fake.Errors[0]);
            Assert.Null(fake.StatementIds[0]);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task Dispose_AfterCreateSession_FiresDeleteSession(bool blockTelemetryDispose)
        {
            var connection = CreateConnection();
            var disposeGate = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var fake = new RecordingTelemetry
            {
                DisposeTask = blockTelemetryDispose ? disposeGate.Task : Task.CompletedTask
            };
            connection.TelemetryForTesting = fake;

            connection.EmitCreateSessionTelemetry();
            ActivitySource activitySource = new ActivitySource("DriverTelemetryWiringTests");
            ActivityListener listener = new ActivityListener
            {
                ShouldListenTo = source => ReferenceEquals(source, activitySource),
                Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData
            };
            ActivitySource.AddActivityListener(listener);
            Task<Activity?> disposeTask = Task.Run(() =>
            {
                using Activity? activity = activitySource.StartActivity("connection.dispose");
                connection.Dispose();
                return activity;
            });
            try
            {
                Assert.Same(disposeTask, await Task.WhenAny(disposeTask, Task.Delay(TimeSpan.FromSeconds(20))));
                Activity? activity = await disposeTask;
                Assert.NotNull(activity);
                Assert.Equal(blockTelemetryDispose, activity!.Events.Any(e => e.Name == "telemetry.dispose.timeout"));

                Assert.Equal(
                    new[] { OperationType.CreateSession, OperationType.DeleteSession },
                    fake.Calls);
            }
            finally
            {
                disposeGate.TrySetResult(true);
                await Task.WhenAny(disposeTask, Task.Delay(TimeSpan.FromSeconds(20)));
                listener.Dispose();
                activitySource.Dispose();
            }
        }

        [Fact]
        public void Dispose_WithoutCreateSession_DoesNotFireDeleteSession()
        {
            var connection = CreateConnection();
            var fake = new RecordingTelemetry();
            connection.TelemetryForTesting = fake;

            // Skip CREATE_SESSION — this models a connection that failed to open a session.
            connection.Dispose();

            Assert.DoesNotContain(OperationType.DeleteSession, fake.Calls);
        }

        [Fact]
        public void EmitDeleteSessionTelemetry_ForwardsLatencyAndError()
        {
            // Production code times base.Dispose (which runs TCloseSessionReq) and passes
            // the elapsed ms + any thrown exception to EmitDeleteSessionTelemetry. Verify
            // both flow through to the captured telemetry call.
            using var connection = CreateConnection();
            var fake = new RecordingTelemetry();
            connection.TelemetryForTesting = fake;

            connection.EmitCreateSessionTelemetry();
            var rpcError = new InvalidOperationException("close session failed");
            connection.EmitDeleteSessionTelemetry(elapsedMs: 73, error: rpcError);

            int deleteIdx = fake.Calls.IndexOf(OperationType.DeleteSession);
            Assert.True(deleteIdx >= 0);
            Assert.Equal(73, fake.LatenciesByOp[OperationType.DeleteSession]);
            Assert.Same(rpcError, fake.Errors[deleteIdx]);
        }

        [Fact]
        public void Dispose_CalledTwice_FiresDeleteSessionOnlyOnce()
        {
            var connection = CreateConnection();
            var fake = new RecordingTelemetry();
            connection.TelemetryForTesting = fake;

            connection.EmitCreateSessionTelemetry();
            connection.Dispose();
            connection.Dispose();

            int deleteCount = 0;
            foreach (var call in fake.Calls)
            {
                if (call == OperationType.DeleteSession) deleteCount++;
            }
            Assert.Equal(1, deleteCount);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task ExecuteQuery_ReportsSqlStatementType(bool async)
        {
            using var connection = CreateConnection();
            var fake = new RecordingTelemetry();
            connection.TelemetryForTesting = fake;
            using var statement = new DatabricksStatement(connection) { SqlQuery = "SELECT 1" };

            // The connection is never opened, so execution fails after the telemetry context is
            // created and the error path emits the event.
            await Assert.ThrowsAnyAsync<Exception>(async () =>
            {
                if (async)
                {
                    await statement.ExecuteQueryAsync();
                }
                else
                {
                    statement.ExecuteQuery();
                }
            });

            var log = Assert.Single(((StubTelemetryClient)fake.Session!.TelemetryClient!).Logs);
            Assert.Equal(StatementType.Sql, log.Entry!.SqlDriverLog!.SqlOperation.StatementType);
        }

        [Fact]
        public void StatementDispose_FiresCloseStatement()
        {
            using var connection = CreateConnection();
            var fake = new RecordingTelemetry();
            connection.TelemetryForTesting = fake;

            var statement = new DatabricksStatement(connection);
            statement.Dispose();

            Assert.Contains(OperationType.CloseStatement, fake.Calls);
        }

        [Fact]
        public void StatementDispose_PassesCapturedRpcLatencyToTelemetry()
        {
            // DatabricksCompositeReader stashes the TCloseOperationReq RPC latency on the
            // statement; statement Dispose should forward it as operation_latency_ms.
            using var connection = CreateConnection();
            var fake = new RecordingTelemetry();
            connection.TelemetryForTesting = fake;

            var statement = new DatabricksStatement(connection);
            statement.CloseStatementRpcLatencyMs = 42;
            statement.Dispose();

            Assert.Contains(OperationType.CloseStatement, fake.Calls);
            Assert.Equal(42, fake.LatenciesByOp[OperationType.CloseStatement]);
        }

        [Fact]
        public void StatementDispose_ForwardsCapturedRpcError()
        {
            using var connection = CreateConnection();
            var fake = new RecordingTelemetry();
            connection.TelemetryForTesting = fake;

            var statement = new DatabricksStatement(connection);
            var rpcError = new InvalidOperationException("close failed");
            statement.CloseStatementRpcLatencyMs = 5;
            statement.CloseStatementRpcError = rpcError;
            statement.Dispose();

            int closeIdx = fake.Calls.IndexOf(OperationType.CloseStatement);
            Assert.True(closeIdx >= 0);
            Assert.Same(rpcError, fake.Errors[closeIdx]);
        }

        [Fact]
        public void StatementDispose_CalledTwice_FiresCloseStatementOnlyOnce()
        {
            using var connection = CreateConnection();
            var fake = new RecordingTelemetry();
            connection.TelemetryForTesting = fake;

            var statement = new DatabricksStatement(connection);
            statement.Dispose();
            statement.Dispose();

            int closeCount = 0;
            foreach (var call in fake.Calls)
            {
                if (call == OperationType.CloseStatement) closeCount++;
            }
            Assert.Equal(1, closeCount);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public void StatementCancelAndClose_CarryInternalCall(bool internalCall)
        {
            using var connection = CreateConnection();
            var fake = new RecordingTelemetry();
            connection.TelemetryForTesting = fake;

            var statement = new DatabricksStatement(connection) { IsInternalCall = internalCall };
            statement.Cancel();
            statement.Dispose();

            Assert.Equal(new[] { OperationType.CancelStatement, OperationType.CloseStatement }, fake.Calls);
            Assert.Equal(new[] { internalCall, internalCall }, fake.InternalCalls);
        }

        [Fact]
        public void StatementCancel_FiresCancelStatement()
        {
            using var connection = CreateConnection();
            var fake = new RecordingTelemetry();
            connection.TelemetryForTesting = fake;

            using var statement = new DatabricksStatement(connection);
            statement.Cancel();

            Assert.Contains(OperationType.CancelStatement, fake.Calls);
        }

        [Fact]
        public void StatementCancel_CalledMultipleTimes_FiresOnePerInvocation()
        {
            // base.Cancel() is idempotent (just signals the token source) but each user
            // invocation is a deliberate action, so we emit one CANCEL_STATEMENT per call.
            using var connection = CreateConnection();
            var fake = new RecordingTelemetry();
            connection.TelemetryForTesting = fake;

            using var statement = new DatabricksStatement(connection);
            statement.Cancel();
            statement.Cancel();
            statement.Cancel();

            int cancelCount = 0;
            foreach (var call in fake.Calls)
            {
                if (call == OperationType.CancelStatement) cancelCount++;
            }
            Assert.Equal(3, cancelCount);
        }
    }
}
