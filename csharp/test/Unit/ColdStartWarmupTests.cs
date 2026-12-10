/*
* Copyright (c) 2026 ADBC Drivers Contributors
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
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;
using AdbcDrivers.Databricks.StatementExecution;
using Xunit;

namespace AdbcDrivers.Databricks.Tests.Unit
{
    public class ColdStartWarmupTests
    {
        [Fact]
        public void IsWarmupEnabled_DefaultsToTrue()
        {
            Dictionary<string, string> properties = new Dictionary<string, string>();
            Assert.True(ColdStartWarmup.IsWarmupEnabled(properties));
        }

        [Theory]
        [InlineData("true", true)]
        [InlineData("TRUE", true)]
        [InlineData("false", false)]
        [InlineData("False", false)]
        public void IsWarmupEnabled_ParsesValidBoolean(string value, bool expected)
        {
            Dictionary<string, string> properties = new Dictionary<string, string>
            {
                [DatabricksParameters.ColdStartWarmup] = value,
            };
            Assert.Equal(expected, ColdStartWarmup.IsWarmupEnabled(properties));
        }

        [Theory]
        [InlineData("yes")]
        [InlineData("1")]
        [InlineData("0")]
        [InlineData("")]
        public void IsWarmupEnabled_InvalidValue_ThrowsArgumentException(string invalidValue)
        {
            Dictionary<string, string> properties = new Dictionary<string, string>
            {
                [DatabricksParameters.ColdStartWarmup] = invalidValue,
            };
            Assert.Throws<ArgumentException>(() => ColdStartWarmup.IsWarmupEnabled(properties));
        }

        [Fact]
        public void DatabricksDatabaseConnect_InvalidColdStartWarmupValue_ThrowsArgumentException()
        {
            Dictionary<string, string> properties = new Dictionary<string, string>
            {
                [DatabricksParameters.ColdStartWarmup] = "not-a-bool",
                [DatabricksParameters.FeatureFlagCacheEnabled] = "false",
            };
            using DatabricksDatabase database = new DatabricksDatabase(properties);
            Assert.Throws<ArgumentException>(() => database.Connect(null));
        }

        [Fact]
        public void FeatureFlagValueValidator_RegistersColdStartWarmupAsBoolean()
        {
            Assert.True(FeatureFlagValueValidator.IsAcceptable(DatabricksParameters.ColdStartWarmup, "true"));
            Assert.True(FeatureFlagValueValidator.IsAcceptable(DatabricksParameters.ColdStartWarmup, "false"));
            Assert.False(FeatureFlagValueValidator.IsAcceptable(DatabricksParameters.ColdStartWarmup, "not-a-bool"));
        }

        [Fact]
        public void TriggerWhenDisabled_DoesNotRunAndDoesNotConsumeLatch()
        {
            int seaCalls = 0;
            int sharedCalls = 0;
            using ManualResetEventSlim done = new ManualResetEventSlim(false);

            ColdStartWarmup.WarmupCoordinator coordinator = new ColdStartWarmup.WarmupCoordinator(
                () =>
                {
                    Interlocked.Increment(ref seaCalls);
                    return null;
                },
                _ =>
                {
                    Interlocked.Increment(ref sharedCalls);
                    done.Set();
                });

            Dictionary<string, string> disabledProps = new Dictionary<string, string>
            {
                [DatabricksParameters.ColdStartWarmup] = "false",
            };

            Assert.False(coordinator.TriggerStatementExecutionWarmup(disabledProps));
            Assert.False(coordinator.TriggerSharedWarmup(disabledProps));
            Assert.Equal(0, Volatile.Read(ref seaCalls));
            Assert.Equal(0, Volatile.Read(ref sharedCalls));

            // Subsequent connection with warm-up enabled still warms up once.
            Dictionary<string, string> enabledProps = new Dictionary<string, string>
            {
                [DatabricksParameters.ColdStartWarmup] = "true",
            };
            Assert.True(coordinator.TriggerStatementExecutionWarmup(enabledProps));
            Assert.True(done.Wait(TimeSpan.FromSeconds(5)));
            Assert.Equal(1, Volatile.Read(ref seaCalls));
            Assert.Equal(1, Volatile.Read(ref sharedCalls));
        }

        [Fact]
        public async Task ConcurrentTriggers_ExecuteExactlyOnceAcrossFiftyCallers()
        {
            int seaCalls = 0;
            int sharedCalls = 0;
            using CountdownEvent bothDone = new CountdownEvent(2);
            using ManualResetEventSlim startGate = new ManualResetEventSlim(false);

            ColdStartWarmup.WarmupCoordinator coordinator = new ColdStartWarmup.WarmupCoordinator(
                () =>
                {
                    Interlocked.Increment(ref seaCalls);
                    bothDone.Signal();
                    return new byte[] { 1, 2, 3 };
                },
                _ =>
                {
                    Interlocked.Increment(ref sharedCalls);
                    bothDone.Signal();
                });

            Task<bool>[] tasks = new Task<bool>[50];
            for (int i = 0; i < tasks.Length; i++)
            {
                bool useSea = (i % 2) == 0;
                tasks[i] = Task.Run(() =>
                {
                    startGate.Wait();
                    return useSea
                        ? coordinator.TriggerStatementExecutionWarmup()
                        : coordinator.TriggerSharedWarmup();
                });
            }

            startGate.Set();
            bool[] scheduled = await Task.WhenAll(tasks);

            Assert.True(bothDone.Wait(TimeSpan.FromSeconds(5)));
            // Allow any lingering concurrent caller to settle before asserting exact counts.
            int scheduledCount = 0;
            foreach (bool s in scheduled)
            {
                if (s)
                {
                    scheduledCount++;
                }
            }

            // At most 2 items can be scheduled (one for shared if Thrift won first, one for SEA JSON).
            Assert.InRange(scheduledCount, 1, 2);
            Assert.Equal(1, Volatile.Read(ref seaCalls));
            Assert.Equal(1, Volatile.Read(ref sharedCalls));
        }

        [Fact]
        public void ThriftThenSea_RunsSharedOnceThenSeaJsonOnce()
        {
            int seaCalls = 0;
            int sharedCalls = 0;
            using ManualResetEventSlim sharedDone = new ManualResetEventSlim(false);
            using ManualResetEventSlim seaDone = new ManualResetEventSlim(false);

            ColdStartWarmup.WarmupCoordinator coordinator = new ColdStartWarmup.WarmupCoordinator(
                () =>
                {
                    Interlocked.Increment(ref seaCalls);
                    seaDone.Set();
                    return null;
                },
                _ =>
                {
                    Interlocked.Increment(ref sharedCalls);
                    sharedDone.Set();
                });

            Assert.True(coordinator.TriggerSharedWarmup());
            Assert.True(sharedDone.Wait(TimeSpan.FromSeconds(5)));
            Assert.Equal(1, Volatile.Read(ref sharedCalls));
            Assert.Equal(0, Volatile.Read(ref seaCalls));

            // Second Thrift trigger is a no-op.
            Assert.False(coordinator.TriggerSharedWarmup());

            // Subsequent SEA trigger runs only SEA JSON, without re-running shared.
            Assert.True(coordinator.TriggerStatementExecutionWarmup());
            Assert.True(seaDone.Wait(TimeSpan.FromSeconds(5)));
            Assert.Equal(1, Volatile.Read(ref seaCalls));
            Assert.Equal(1, Volatile.Read(ref sharedCalls));

            // Subsequent SEA trigger is a no-op.
            Assert.False(coordinator.TriggerStatementExecutionWarmup());
        }

        [Fact]
        public void SeaThenThrift_ThriftTriggerIsNoOp()
        {
            int seaCalls = 0;
            int sharedCalls = 0;
            using ManualResetEventSlim sharedDone = new ManualResetEventSlim(false);

            ColdStartWarmup.WarmupCoordinator coordinator = new ColdStartWarmup.WarmupCoordinator(
                () =>
                {
                    Interlocked.Increment(ref seaCalls);
                    return new byte[] { 42 };
                },
                payload =>
                {
                    Assert.Equal(new byte[] { 42 }, payload);
                    Interlocked.Increment(ref sharedCalls);
                    sharedDone.Set();
                });

            Assert.True(coordinator.TriggerStatementExecutionWarmup());
            Assert.True(sharedDone.Wait(TimeSpan.FromSeconds(5)));
            Assert.False(coordinator.TriggerSharedWarmup());
            Assert.False(coordinator.TriggerStatementExecutionWarmup());
            Assert.Equal(1, Volatile.Read(ref seaCalls));
            Assert.Equal(1, Volatile.Read(ref sharedCalls));
        }

        [Fact]
        public void Trigger_DoesNotBlockCallerWhileWarmupRuns()
        {
            using ManualResetEventSlim releaseWarmup = new ManualResetEventSlim(false);
            using ManualResetEventSlim warmupStarted = new ManualResetEventSlim(false);
            using ManualResetEventSlim warmupFinished = new ManualResetEventSlim(false);

            ColdStartWarmup.WarmupCoordinator coordinator = new ColdStartWarmup.WarmupCoordinator(
                () =>
                {
                    warmupStarted.Set();
                    releaseWarmup.Wait(TimeSpan.FromSeconds(5));
                    return null;
                },
                _ => warmupFinished.Set());

            // Must return immediately even though the warm-up delegate is blocked.
            bool queued = coordinator.TriggerStatementExecutionWarmup();
            Assert.True(queued);
            Assert.True(warmupStarted.Wait(TimeSpan.FromSeconds(5)));
            Assert.False(warmupFinished.IsSet);

            releaseWarmup.Set();
            Assert.True(warmupFinished.Wait(TimeSpan.FromSeconds(5)));
        }

        [Fact]
        public void Trigger_DoesNotFlowCallerExecutionContext()
        {
            AsyncLocal<string?> ambient = new AsyncLocal<string?>();
            ambient.Value = "caller-context";

            string? observedInWarmup = "unset";
            using ManualResetEventSlim done = new ManualResetEventSlim(false);

            ColdStartWarmup.WarmupCoordinator coordinator = new ColdStartWarmup.WarmupCoordinator(
                () => null,
                _ =>
                {
                    observedInWarmup = ambient.Value;
                    done.Set();
                });

            Assert.True(coordinator.TriggerSharedWarmup());
            Assert.True(done.Wait(TimeSpan.FromSeconds(5)));
            Assert.Null(observedInWarmup);
        }

        [Fact]
        public void Trigger_SwallowsExceptionsAndContinuesToSharedWarmup()
        {
            int sharedCalls = 0;
            using ManualResetEventSlim sharedDone = new ManualResetEventSlim(false);

            ColdStartWarmup.WarmupCoordinator coordinator = new ColdStartWarmup.WarmupCoordinator(
                () => throw new InvalidOperationException("simulated sea failure"),
                payload =>
                {
                    Assert.Null(payload);
                    Interlocked.Increment(ref sharedCalls);
                    sharedDone.Set();
                    throw new InvalidOperationException("simulated shared failure");
                });

            Assert.True(coordinator.TriggerStatementExecutionWarmup());
            Assert.True(sharedDone.Wait(TimeSpan.FromSeconds(5)));
            Assert.Equal(1, Volatile.Read(ref sharedCalls));
        }

        [Fact]
        public void RealInMemoryWarmupPayloads_DecodeExpectedSchemaAndRow()
        {
            byte[] expectedLz4 = Convert.FromBase64String(ColdStartWarmup.MinimalLz4ArrowIpcBase64);

            ExecuteStatementResponse? response =
                StatementExecutionClient.WarmUpJsonSerialization(ColdStartWarmup.s_minimalExecuteResponseJson);
            Assert.NotNull(response);
            Assert.Equal("w", response!.StatementId);
            Assert.Equal("CLOSED", response.Status?.State);
            Assert.Equal(1L, response.Status?.SessionVersion?.VersionId);
            Assert.Equal(4, response.Manifest?.Schema?.Columns?.Count);
            Assert.Equal(expectedLz4, response.Result?.Attachment);

            byte[]? attachment = ColdStartWarmup.RunSeaJsonWarmup();
            Assert.Equal(expectedLz4, attachment);

            Assert.Equal(1, ColdStartWarmup.RunSharedWarmup(attachment));
            Assert.Equal(1, ColdStartWarmup.RunSharedWarmup(null));
        }

        [Fact]
        public void SeaModels_AfterWarmup_SerializeAndDeserializeConsistently()
        {
            // Run warm-up first, then verify SEA model serialization/deserialization handles
            // null omission, unknown fields, status/error payloads, and attachments accurately.
            _ = ColdStartWarmup.RunSeaJsonWarmup();

            JsonSerializerOptions referenceOptions = new JsonSerializerOptions
            {
                DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
            };

            ExecuteStatementRequest req = new ExecuteStatementRequest
            {
                Statement = "SELECT 1",
                WarehouseId = "wh-1",
                SessionId = "sess-1",
                SessionVersion = new SessionVersion { VersionId = 7 },
                Catalog = null,
                Parameters = new List<StatementParameter>
                {
                    new StatementParameter { Name = "p1", Value = "42", Type = "INT" },
                },
                QueryTags = new List<QueryTag>
                {
                    new QueryTag { Key = "k1", Value = "v1" },
                },
            };
            string serialized = JsonSerializer.Serialize(req, referenceOptions);
            Assert.DoesNotContain("\"catalog\"", serialized);
            Assert.Contains("\"version_id\":7", serialized);

            string jsonWithUnknownAndError =
                "{\"statement_id\":\"s-err\",\"unknown_root_field\":123," +
                "\"status\":{\"state\":\"FAILED\",\"sql_state\":\"42601\",\"unknown_status\":\"x\"," +
                "\"error\":{\"error_code\":\"SYNTAX_ERROR\",\"message\":\"bad sql\",\"unknown_err\":true}}}";
            ExecuteStatementResponse? parsedError =
                JsonSerializer.Deserialize<ExecuteStatementResponse>(Encoding.UTF8.GetBytes(jsonWithUnknownAndError), referenceOptions);
            Assert.NotNull(parsedError);
            Assert.Equal("s-err", parsedError!.StatementId);
            Assert.Equal("FAILED", parsedError.Status?.State);
            Assert.Equal("42601", parsedError.Status?.SqlState);
            Assert.Equal("SYNTAX_ERROR", parsedError.Status?.Error?.ErrorCode);
            Assert.Equal("bad sql", parsedError.Status?.Error?.Message);
        }
    }
}
