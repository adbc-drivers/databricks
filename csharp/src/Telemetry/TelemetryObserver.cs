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
using AdbcDrivers.Databricks.Reader.CloudFetch;
using AdbcDrivers.Databricks.Telemetry.Models;
using AdbcDrivers.Databricks.Telemetry.Proto;
using ExecutionResultFormat = AdbcDrivers.Databricks.Telemetry.Proto.ExecutionResult.Types.Format;
using OperationType = AdbcDrivers.Databricks.Telemetry.Proto.Operation.Types.Type;
using StatementType = AdbcDrivers.Databricks.Telemetry.Proto.Statement.Types.Type;

namespace AdbcDrivers.Databricks.Telemetry
{
    internal sealed class TelemetryObserver : IStatementOperationObserver
    {
        private readonly object _sync = new object();
        private readonly StatementTelemetryContext _context;
        private readonly ITelemetryClient _client;
        private Func<ChunkMetrics?>? _chunkMetrics;
        private int _submitCount;
        private bool _hasResultMetadata;
        private bool _consumed;
        private bool _finalized;

        private TelemetryObserver(TelemetrySessionContext session, StatementType statementType, OperationType operationType, bool isInternalCall)
        {
            _client = session.TelemetryClient!;
            _context = new StatementTelemetryContext(session)
            {
                StatementType = statementType,
                OperationType = operationType,
                IsInternalCall = isInternalCall,
                PollCount = 0,
                PollLatencyMs = 0
            };
        }

        internal static TelemetryObserver? TryCreate(TelemetrySessionContext? session, StatementType statementType, OperationType operationType, bool isInternalCall)
        {
            try
            {
                return session?.TelemetryClient == null ? null : new TelemetryObserver(session, statementType, operationType, isInternalCall);
            }
            catch
            {
                return null;
            }
        }

        public void OnStatementSubmitted(string statementId)
        {
            lock (_sync)
            {
                if (_finalized)
                {
                    return;
                }
                _submitCount++;
                _context.StatementId = statementId;
            }
        }

        public void OnPollCompleted(long elapsedMs)
        {
            lock (_sync)
            {
                if (_finalized)
                {
                    return;
                }
                _context.PollCount++;
                _context.PollLatencyMs += elapsedMs;
            }
        }

        public void OnResultMetadata(ExecutionResultFormat format, bool isCompressed, Func<ChunkMetrics?>? chunkMetrics)
        {
            lock (_sync)
            {
                if (_finalized)
                {
                    return;
                }
                _hasResultMetadata = true;
                _context.ResultFormat = format;
                _context.IsCompressed = isCompressed;
                _chunkMetrics = chunkMetrics;
            }
        }

        public void OnFirstBatchReady()
        {
            lock (_sync)
            {
                if (_finalized)
                {
                    return;
                }
                _context.RecordFirstBatchReady();
            }
        }

        public void OnConsumed()
        {
            lock (_sync)
            {
                if (_finalized)
                {
                    return;
                }
                _context.RecordFirstBatchReady();
                _context.RecordResultsConsumed();
                _consumed = true;
            }
        }

        public void OnError(Exception error)
        {
            lock (_sync)
            {
                if (_finalized)
                {
                    return;
                }
                _context.HasError = true;
                _context.ErrorName = error.GetType().Name;
            }
        }

        public void OnFinalized()
        {
            try
            {
                TelemetryFrontendLog frontendLog;
                lock (_sync)
                {
                    if (_finalized)
                    {
                        return;
                    }
                    _finalized = true;
                    try
                    {
                        ChunkMetrics? metrics = _chunkMetrics?.Invoke();
                        if (metrics?.TotalChunksIterated > 0)
                        {
                            _context.SetChunkDetails(metrics.TotalChunksPresent, metrics.TotalChunksIterated,
                                metrics.InitialChunkLatencyMs, metrics.SlowestChunkLatencyMs, metrics.SumChunksDownloadTimeMs);
                        }
                        if (!_context.HasError && metrics?.RowCountShortfall > 0)
                        {
                            _context.ErrorName = "CloudFetchRowCountShortfall";
                        }
                    }
                    catch
                    {
                    }
                    OssSqlDriverTelemetryLog log = _context.BuildTelemetryLog();
                    if (_submitCount != 1)
                    {
                        log.ClearSqlStatementId();
                    }
                    if (!_hasResultMetadata)
                    {
                        log.SqlOperation.ClearExecutionResult();
                        log.SqlOperation.ClearIsCompressed();
                    }
                    if (!_consumed)
                    {
                        log.SqlOperation.ResultLatency?.ClearResultSetConsumptionLatencyMillis();
                    }
                    frontendLog = new TelemetryFrontendLog
                    {
                        WorkspaceId = _context.WorkspaceId,
                        FrontendLogEventId = Guid.NewGuid().ToString(),
                        Context = new FrontendLogContext { TimestampMillis = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() },
                        Entry = new FrontendLogEntry { SqlDriverLog = log }
                    };
                }
                _client.Enqueue(frontendLog);
            }
            catch
            {
            }
        }
    }
}
