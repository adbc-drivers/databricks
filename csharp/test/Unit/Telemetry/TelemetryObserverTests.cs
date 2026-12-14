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
using System.Threading;
using System.Threading.Tasks;
using AdbcDrivers.Databricks.Reader.CloudFetch;
using AdbcDrivers.Databricks.Telemetry;
using AdbcDrivers.Databricks.Telemetry.Models;
using AdbcDrivers.Databricks.Telemetry.Proto;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Moq;
using Xunit;
using ExecutionResultFormat = AdbcDrivers.Databricks.Telemetry.Proto.ExecutionResult.Types.Format;
using OperationType = AdbcDrivers.Databricks.Telemetry.Proto.Operation.Types.Type;
using StatementType = AdbcDrivers.Databricks.Telemetry.Proto.Statement.Types.Type;

namespace AdbcDrivers.Databricks.Tests.Unit.Telemetry
{
    public class TelemetryObserverTests
    {
        private sealed class CapturingClient : ITelemetryClient
        {
            public ConcurrentQueue<TelemetryFrontendLog> Logs { get; } = new ConcurrentQueue<TelemetryFrontendLog>();
            public void Enqueue(TelemetryFrontendLog log) => Logs.Enqueue(log);
            public Task FlushAsync(CancellationToken ct = default) => Task.CompletedTask;
            public Task CloseAsync() => Task.CompletedTask;
            public ValueTask DisposeAsync() => default;
        }

        private static TelemetryObserver Create(CapturingClient client)
        {
            TelemetrySessionContext session = new TelemetrySessionContext { SessionId = "session", TelemetryClient = client };
            return TelemetryObserver.TryCreate(session, StatementType.Sql, OperationType.ExecuteStatement, false)!;
        }

        private static OssSqlDriverTelemetryLog Log(CapturingClient client) => Assert.Single(client.Logs).Entry.SqlDriverLog!;

        [Fact]
        public async Task ConcurrentFinalization_EmitsOnceAndIgnoresLateMutations()
        {
            CapturingClient client = new CapturingClient();
            TelemetryObserver observer = Create(client);
            observer.OnStatementSubmitted("original");
            using Barrier barrier = new Barrier(2);
            Action finalize = () =>
            {
                Assert.True(barrier.SignalAndWait(TimeSpan.FromSeconds(5)));
                observer.OnFinalized();
            };
            await Task.WhenAll(Task.Run(finalize), Task.Run(finalize));
            observer.OnStatementSubmitted("late");
            observer.OnPollCompleted(99);
            observer.OnResultMetadata(ExecutionResultFormat.ExternalLinks, true, null);
            observer.OnConsumed();
            observer.OnError(new InvalidOperationException());
            observer.OnFinalized();
            OssSqlDriverTelemetryLog log = Log(client);
            Assert.Equal("original", log.SqlStatementId);
            Assert.Equal(0, log.SqlOperation.OperationDetail.NOperationStatusCalls);
            Assert.Null(log.SqlOperation.ResultLatency);
            Assert.False(log.SqlOperation.HasExecutionResult);
            Assert.Null(log.ErrorInfo);
        }

        [Theory]
        [InlineData(false, false)]
        [InlineData(true, false)]
        [InlineData(true, true)]
        [InlineData(false, true)]
        public void ResultLatency_ReflectsConsumerReads(bool firstBatch, bool consumed)
        {
            CapturingClient client = new CapturingClient();
            TelemetryObserver observer = Create(client);
            if (firstBatch)
            {
                observer.OnFirstBatchReady();
            }
            if (consumed)
            {
                observer.OnConsumed();
            }
            observer.OnFinalized();
            ResultLatency? latency = Log(client).SqlOperation.ResultLatency;
            Assert.Equal(firstBatch || consumed, latency != null);
            if (latency != null)
            {
                Assert.True(latency.HasResultSetReadyLatencyMillis);
                Assert.Equal(consumed, latency.HasResultSetConsumptionLatencyMillis);
            }
        }

        [Theory]
        [InlineData(0, false)]
        [InlineData(1, true)]
        [InlineData(2, true)]
        public void Presence_RequiresOneSubmitAndObservedMetadata(int submits, bool metadata)
        {
            CapturingClient client = new CapturingClient();
            TelemetryObserver observer = Create(client);
            for (int index = 0; index < submits; index++)
            {
                observer.OnStatementSubmitted("id");
            }
            if (metadata)
            {
                observer.OnResultMetadata(ExecutionResultFormat.ExternalLinks, true, null);
            }
            observer.OnFinalized();
            OssSqlDriverTelemetryLog log = Log(client);
            Assert.Equal(submits == 1, log.HasSqlStatementId);
            if (submits == 1)
            {
                Assert.Equal("id", log.SqlStatementId);
            }
            Assert.Equal(metadata, log.SqlOperation.HasExecutionResult);
            Assert.Equal(metadata, log.SqlOperation.HasIsCompressed);
            if (metadata)
            {
                Assert.Equal(ExecutionResultFormat.ExternalLinks, log.SqlOperation.ExecutionResult);
                Assert.True(log.SqlOperation.IsCompressed);
            }
            Assert.True(log.SqlOperation.OperationDetail.HasNOperationStatusCalls);
            Assert.True(log.SqlOperation.OperationDetail.HasOperationStatusLatencyMillis);
            Assert.Equal(0, log.SqlOperation.OperationDetail.NOperationStatusCalls);
            Assert.Equal(0, log.SqlOperation.OperationDetail.OperationStatusLatencyMillis);
        }

        [Fact]
        public void Polls_AccumulateCompletedCalls()
        {
            CapturingClient client = new CapturingClient();
            TelemetryObserver observer = Create(client);
            observer.OnPollCompleted(2);
            observer.OnPollCompleted(3);
            observer.OnPollCompleted(7);
            observer.OnFinalized();
            Assert.Equal(3, Log(client).SqlOperation.OperationDetail.NOperationStatusCalls);
            Assert.Equal(12, Log(client).SqlOperation.OperationDetail.OperationStatusLatencyMillis);
        }

        [Theory]
        [InlineData(0)]
        [InlineData(2)]
        [InlineData(-1)]
        public void ChunkMetrics_RequireIterationAndFailuresDoNotBlockEmission(int iterated)
        {
            CapturingClient client = new CapturingClient();
            TelemetryObserver observer = Create(client);
            observer.OnResultMetadata(ExecutionResultFormat.ExternalLinks, false, () => iterated < 0
                ? throw new InvalidOperationException()
                : new ChunkMetrics
                {
                    TotalChunksPresent = 3,
                    TotalChunksIterated = iterated,
                    InitialChunkLatencyMs = 2,
                    SlowestChunkLatencyMs = 5,
                    SumChunksDownloadTimeMs = 7
                });
            observer.OnFinalized();
            ChunkDetails? details = Log(client).SqlOperation.ChunkDetails;
            Assert.Equal(iterated > 0, details != null);
            if (details != null)
            {
                Assert.Equal(3, details.TotalChunksPresent);
                Assert.Equal(iterated, details.TotalChunksIterated);
                Assert.Equal(2, details.InitialChunkLatencyMillis);
                Assert.Equal(5, details.SlowestChunkLatencyMillis);
                Assert.Equal(7, details.SumChunksDownloadTimeMillis);
            }
        }

        [Fact]
        public void RowCountShortfall_ReportsNonfatalErrorName()
        {
            CapturingClient client = new CapturingClient();
            TelemetryObserver observer = Create(client);
            observer.OnResultMetadata(ExecutionResultFormat.ExternalLinks, false, () => new ChunkMetrics { RowCountShortfall = 2 });
            observer.OnConsumed();
            observer.OnFinalized();
            Assert.Equal("CloudFetchRowCountShortfall", Log(client).ErrorInfo.ErrorName);
            Assert.NotNull(Log(client).SqlOperation.ResultLatency);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task CancelledRead_OmitsErrorAndConsumptionAndEmitsOnce(bool throwsCancellation)
        {
            CapturingClient client = new CapturingClient();
            TelemetryObserver observer = Create(client);
            observer.OnFirstBatchReady();
            using CancellationTokenSource cancellation = new CancellationTokenSource();
            cancellation.Cancel();
            OperationCanceledException error = new OperationCanceledException(cancellation.Token);
            Mock<IArrowArrayStream> inner = new Mock<IArrowArrayStream>();
            inner.Setup(source => source.ReadNextRecordBatchAsync(cancellation.Token))
                .Returns(throwsCancellation
                    ? new ValueTask<RecordBatch?>(Task.FromException<RecordBatch?>(error))
                    : new ValueTask<RecordBatch?>((RecordBatch?)null));
            using ObservingArrowReader reader = new ObservingArrowReader(inner.Object, observer);
            if (throwsCancellation)
            {
                Assert.Same(error, await Assert.ThrowsAsync<OperationCanceledException>(
                    () => reader.ReadNextRecordBatchAsync(cancellation.Token).AsTask()));
            }
            else
            {
                Assert.Null(await reader.ReadNextRecordBatchAsync(cancellation.Token));
            }
            Assert.Null(Log(client).ErrorInfo);
            ResultLatency? latency = Log(client).SqlOperation.ResultLatency;
            Assert.NotNull(latency);
            Assert.True(latency.HasResultSetReadyLatencyMillis);
            Assert.False(latency.HasResultSetConsumptionLatencyMillis);
            reader.Dispose();
            Assert.Single(client.Logs);
        }

        [Fact]
        public async Task ReadError_PreservesReadyLatencyAndException()
        {
            CapturingClient client = new CapturingClient();
            TelemetryObserver observer = Create(client);
            observer.OnFirstBatchReady();
            InvalidOperationException error = new InvalidOperationException();
            Mock<IArrowArrayStream> inner = new Mock<IArrowArrayStream>();
            inner.Setup(source => source.ReadNextRecordBatchAsync(It.IsAny<CancellationToken>()))
                .Returns(new ValueTask<RecordBatch?>(Task.FromException<RecordBatch?>(error)));
            using ObservingArrowReader reader = new ObservingArrowReader(inner.Object, observer);
            Assert.Same(error, await Assert.ThrowsAsync<InvalidOperationException>(() => reader.ReadNextRecordBatchAsync().AsTask()));
            reader.Dispose();
            Assert.Equal(nameof(InvalidOperationException), Log(client).ErrorInfo.ErrorName);
            ResultLatency? latency = Log(client).SqlOperation.ResultLatency;
            Assert.NotNull(latency);
            Assert.True(latency.HasResultSetReadyLatencyMillis);
            Assert.False(latency.HasResultSetConsumptionLatencyMillis);
        }
    }
}
