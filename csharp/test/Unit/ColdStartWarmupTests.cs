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
using System.Threading;
using System.Threading.Tasks;
using AdbcDrivers.Databricks.StatementExecution;
using Xunit;

namespace AdbcDrivers.Databricks.Tests.Unit
{
    public class ColdStartWarmupTests
    {
        private static int HighCpuCount() => 8;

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

        [Theory]
        [InlineData("rest")]
        [InlineData("thrift")]
        public void ConnectCore_WhenWarmupDisabled_DoesNotTriggerAndDoesNotConsumeLatch(string protocol)
        {
            int thriftCalls = 0;
            int seaJsonCalls = 0;
            int seaPipelineCalls = 0;
            using ManualResetEventSlim done = new ManualResetEventSlim(false);

            ColdStartWarmup.WarmupCoordinator coordinator = new ColdStartWarmup.WarmupCoordinator(
                HighCpuCount,
                () =>
                {
                    Interlocked.Increment(ref thriftCalls);
                    done.Set();
                },
                () =>
                {
                    Interlocked.Increment(ref seaJsonCalls);
                    return null;
                },
                (_, _) =>
                {
                    Interlocked.Increment(ref seaPipelineCalls);
                    done.Set();
                });

            Dictionary<string, string> disabledProps = new Dictionary<string, string>
            {
                [DatabricksParameters.Protocol] = protocol,
                [DatabricksParameters.ColdStartWarmup] = "false",
                [DatabricksParameters.FeatureFlagCacheEnabled] = "false",
            };

            using DatabricksDatabase disabledDb = new DatabricksDatabase(disabledProps);
            string result = disabledDb.ConnectCore(
                options: null,
                (_, beforeOpen) => { beforeOpen(); return "thrift"; },
                (_, beforeOpen) => { beforeOpen(); return "rest"; },
                coordinator);

            Assert.Equal(protocol, result);
            Assert.False(done.Wait(TimeSpan.FromMilliseconds(50)));
            Assert.Equal(0, Volatile.Read(ref thriftCalls));
            Assert.Equal(0, Volatile.Read(ref seaJsonCalls));
            Assert.Equal(0, Volatile.Read(ref seaPipelineCalls));

            // Subsequent connect with warm-up enabled still warms up because the disabled connect
            // did not consume the once-per-process latch.
            Dictionary<string, string> enabledProps = new Dictionary<string, string>
            {
                [DatabricksParameters.Protocol] = protocol,
                [DatabricksParameters.ColdStartWarmup] = "true",
                [DatabricksParameters.FeatureFlagCacheEnabled] = "false",
            };
            using DatabricksDatabase enabledDb = new DatabricksDatabase(enabledProps);
            _ = enabledDb.ConnectCore(
                options: null,
                (_, beforeOpen) => { beforeOpen(); return "thrift"; },
                (_, beforeOpen) => { beforeOpen(); return "rest"; },
                coordinator);

            Assert.True(done.Wait(TimeSpan.FromSeconds(5)));
            if (protocol == "thrift")
            {
                Assert.Equal(1, Volatile.Read(ref thriftCalls));
                Assert.Equal(0, Volatile.Read(ref seaJsonCalls));
                Assert.Equal(0, Volatile.Read(ref seaPipelineCalls));
            }
            else
            {
                Assert.Equal(0, Volatile.Read(ref thriftCalls));
                Assert.Equal(1, Volatile.Read(ref seaJsonCalls));
                Assert.Equal(1, Volatile.Read(ref seaPipelineCalls));
            }
        }

        [Fact]
        public void ConnectCore_DisabledViaConnectOptions_SuppressesDatabaseDefault()
        {
            int seaJsonCalls = 0;
            int seaPipelineCalls = 0;
            ColdStartWarmup.WarmupCoordinator coordinator = new ColdStartWarmup.WarmupCoordinator(
                HighCpuCount,
                () => { },
                () => { Interlocked.Increment(ref seaJsonCalls); return null; },
                (_, _) => Interlocked.Increment(ref seaPipelineCalls));

            Dictionary<string, string> dbProps = new Dictionary<string, string>
            {
                [DatabricksParameters.Protocol] = "rest",
                [DatabricksParameters.FeatureFlagCacheEnabled] = "false",
            };
            Dictionary<string, string> connectOptions = new Dictionary<string, string>
            {
                [DatabricksParameters.ColdStartWarmup] = "false",
            };

            using DatabricksDatabase db = new DatabricksDatabase(dbProps);
            _ = db.ConnectCore(
                connectOptions,
                (_, beforeOpen) => { beforeOpen(); return "thrift"; },
                (_, beforeOpen) => { beforeOpen(); return "rest"; },
                coordinator);

            Assert.Equal(0, Volatile.Read(ref seaJsonCalls));
            Assert.Equal(0, Volatile.Read(ref seaPipelineCalls));
        }

        [Theory]
        [InlineData(1)]
        [InlineData(2)]
        public void Trigger_SkipsWarmupOnSmallHosts(int processorCount)
        {
            int thriftCalls = 0;
            int seaJsonCalls = 0;
            int seaPipelineCalls = 0;

            ColdStartWarmup.WarmupCoordinator coordinator = new ColdStartWarmup.WarmupCoordinator(
                () => processorCount,
                () => Interlocked.Increment(ref thriftCalls),
                () => { Interlocked.Increment(ref seaJsonCalls); return null; },
                (_, _) => Interlocked.Increment(ref seaPipelineCalls));

            Assert.False(coordinator.TriggerThriftWarmup());
            Assert.False(coordinator.TriggerStatementExecutionWarmup());
            Assert.Equal(0, Volatile.Read(ref thriftCalls));
            Assert.Equal(0, Volatile.Read(ref seaJsonCalls));
            Assert.Equal(0, Volatile.Read(ref seaPipelineCalls));
        }

        [Theory]
        [InlineData(3)]
        [InlineData(8)]
        public void Trigger_RunsWarmupWhenProcessorCountExceedsThreshold(int processorCount)
        {
            int thriftCalls = 0;
            using ManualResetEventSlim done = new ManualResetEventSlim(false);

            ColdStartWarmup.WarmupCoordinator coordinator = new ColdStartWarmup.WarmupCoordinator(
                () => processorCount,
                () =>
                {
                    Interlocked.Increment(ref thriftCalls);
                    done.Set();
                },
                () => null,
                (_, _) => { });

            Assert.True(coordinator.TriggerThriftWarmup());
            Assert.True(done.Wait(TimeSpan.FromSeconds(5)));
            Assert.Equal(1, Volatile.Read(ref thriftCalls));
        }

        [Fact]
        public async Task ConcurrentTriggers_ExecuteExactlyOnceAcrossFiftyCallers()
        {
            int thriftCalls = 0;
            int seaJsonCalls = 0;
            int seaPipelineCalls = 0;
            using ManualResetEventSlim seaDone = new ManualResetEventSlim(false);
            using ManualResetEventSlim thriftDone = new ManualResetEventSlim(false);
            using ManualResetEventSlim startGate = new ManualResetEventSlim(false);

            ColdStartWarmup.WarmupCoordinator coordinator = new ColdStartWarmup.WarmupCoordinator(
                HighCpuCount,
                () =>
                {
                    Interlocked.Increment(ref thriftCalls);
                    thriftDone.Set();
                },
                () =>
                {
                    Interlocked.Increment(ref seaJsonCalls);
                    return new byte[] { 1, 2, 3 };
                },
                (_, _) =>
                {
                    Interlocked.Increment(ref seaPipelineCalls);
                    seaDone.Set();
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
                        : coordinator.TriggerThriftWarmup();
                });
            }

            startGate.Set();
            bool[] scheduled = await Task.WhenAll(tasks);

            Assert.True(seaDone.Wait(TimeSpan.FromSeconds(5)));
            int scheduledCount = 0;
            foreach (bool s in scheduled)
            {
                if (s)
                {
                    scheduledCount++;
                }
            }

            // At most 2 items can be scheduled (Thrift core if Thrift won first, plus SEA).
            Assert.InRange(scheduledCount, 1, 2);
            if (scheduledCount == 2)
            {
                Assert.True(thriftDone.Wait(TimeSpan.FromSeconds(5)));
            }
            Assert.InRange(Volatile.Read(ref thriftCalls), 0, 1);
            Assert.Equal(1, Volatile.Read(ref seaJsonCalls));
            Assert.Equal(1, Volatile.Read(ref seaPipelineCalls));
        }

        [Fact]
        public void ThriftThenSea_RunsThriftOnlyFirstThenSeaWithoutRedoingThriftCore()
        {
            int thriftCalls = 0;
            int seaJsonCalls = 0;
            int seaPipelineCalls = 0;
            bool? observedIncludeThriftCore = null;
            using ManualResetEventSlim thriftDone = new ManualResetEventSlim(false);
            using ManualResetEventSlim seaDone = new ManualResetEventSlim(false);

            ColdStartWarmup.WarmupCoordinator coordinator = new ColdStartWarmup.WarmupCoordinator(
                HighCpuCount,
                () =>
                {
                    Interlocked.Increment(ref thriftCalls);
                    thriftDone.Set();
                },
                () =>
                {
                    Interlocked.Increment(ref seaJsonCalls);
                    return null;
                },
                (_, includeThriftCore) =>
                {
                    observedIncludeThriftCore = includeThriftCore;
                    Interlocked.Increment(ref seaPipelineCalls);
                    seaDone.Set();
                });

            Assert.True(coordinator.TriggerThriftWarmup());
            Assert.True(thriftDone.Wait(TimeSpan.FromSeconds(5)));
            Assert.Equal(1, Volatile.Read(ref thriftCalls));
            Assert.Equal(0, Volatile.Read(ref seaJsonCalls));
            Assert.Equal(0, Volatile.Read(ref seaPipelineCalls));

            // Second Thrift trigger is a no-op.
            Assert.False(coordinator.TriggerThriftWarmup());

            // Subsequent SEA trigger runs SEA JSON + SEA pipeline with includeThriftCore=false.
            Assert.True(coordinator.TriggerStatementExecutionWarmup());
            Assert.True(seaDone.Wait(TimeSpan.FromSeconds(5)));
            Assert.Equal(1, Volatile.Read(ref thriftCalls));
            Assert.Equal(1, Volatile.Read(ref seaJsonCalls));
            Assert.Equal(1, Volatile.Read(ref seaPipelineCalls));
            Assert.Equal(false, observedIncludeThriftCore);

            // Subsequent SEA trigger is a no-op.
            Assert.False(coordinator.TriggerStatementExecutionWarmup());
        }

        [Fact]
        public void SeaThenThrift_ThriftTriggerIsNoOp()
        {
            int thriftCalls = 0;
            int seaJsonCalls = 0;
            int seaPipelineCalls = 0;
            bool? observedIncludeThriftCore = null;
            using ManualResetEventSlim seaDone = new ManualResetEventSlim(false);

            ColdStartWarmup.WarmupCoordinator coordinator = new ColdStartWarmup.WarmupCoordinator(
                HighCpuCount,
                () => Interlocked.Increment(ref thriftCalls),
                () =>
                {
                    Interlocked.Increment(ref seaJsonCalls);
                    return new byte[] { 42 };
                },
                (payload, includeThriftCore) =>
                {
                    Assert.Equal(new byte[] { 42 }, payload);
                    observedIncludeThriftCore = includeThriftCore;
                    Interlocked.Increment(ref seaPipelineCalls);
                    seaDone.Set();
                });

            Assert.True(coordinator.TriggerStatementExecutionWarmup());
            Assert.True(seaDone.Wait(TimeSpan.FromSeconds(5)));
            Assert.False(coordinator.TriggerThriftWarmup());
            Assert.False(coordinator.TriggerStatementExecutionWarmup());
            Assert.Equal(0, Volatile.Read(ref thriftCalls));
            Assert.Equal(1, Volatile.Read(ref seaJsonCalls));
            Assert.Equal(1, Volatile.Read(ref seaPipelineCalls));
            Assert.Equal(true, observedIncludeThriftCore);
        }

        [Fact]
        public void Trigger_DoesNotBlockCallerWhileWarmupRuns()
        {
            using ManualResetEventSlim releaseWarmup = new ManualResetEventSlim(false);
            using ManualResetEventSlim warmupStarted = new ManualResetEventSlim(false);
            using ManualResetEventSlim warmupFinished = new ManualResetEventSlim(false);

            ColdStartWarmup.WarmupCoordinator coordinator = new ColdStartWarmup.WarmupCoordinator(
                HighCpuCount,
                () => { },
                () =>
                {
                    warmupStarted.Set();
                    releaseWarmup.Wait(TimeSpan.FromSeconds(5));
                    return null;
                },
                (_, _) => warmupFinished.Set());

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
                HighCpuCount,
                () =>
                {
                    observedInWarmup = ambient.Value;
                    done.Set();
                },
                () => null,
                (_, _) => { });

            Assert.True(coordinator.TriggerThriftWarmup());
            Assert.True(done.Wait(TimeSpan.FromSeconds(5)));
            Assert.Null(observedInWarmup);
        }

        [Fact]
        public void Trigger_SwallowsExceptionsAndContinuesToPipelineWarmup()
        {
            int seaPipelineCalls = 0;
            using ManualResetEventSlim pipelineDone = new ManualResetEventSlim(false);

            ColdStartWarmup.WarmupCoordinator coordinator = new ColdStartWarmup.WarmupCoordinator(
                HighCpuCount,
                () => throw new InvalidOperationException("simulated thrift failure"),
                () => throw new InvalidOperationException("simulated sea json failure"),
                (payload, _) =>
                {
                    Assert.Null(payload);
                    Interlocked.Increment(ref seaPipelineCalls);
                    pipelineDone.Set();
                    throw new InvalidOperationException("simulated sea pipeline failure");
                });

            Assert.True(coordinator.TriggerStatementExecutionWarmup());
            Assert.True(pipelineDone.Wait(TimeSpan.FromSeconds(5)));
            Assert.Equal(1, Volatile.Read(ref seaPipelineCalls));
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

            Assert.Equal(1, ColdStartWarmup.RunThriftCoreWarmup(null));
            Assert.Equal(1, ColdStartWarmup.RunThriftCoreWarmup(attachment));
            Assert.Equal(1, ColdStartWarmup.RunSeaPipelineWarmup(attachment, includeThriftCore: true));
            Assert.Equal(1, ColdStartWarmup.RunSeaPipelineWarmup(null, includeThriftCore: false));
        }

        [Fact]
        public void StatementExecutionClientSerializer_ProducesIdenticalOutputBeforeAndAfterWarmup()
        {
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

            string beforeWarmup = StatementExecutionClient.SerializeExecuteStatementRequest(req);
            _ = ColdStartWarmup.RunSeaJsonWarmup();
            string afterWarmup = StatementExecutionClient.SerializeExecuteStatementRequest(req);

            Assert.Equal(beforeWarmup, afterWarmup);
            Assert.DoesNotContain("\"catalog\"", afterWarmup);
            Assert.Contains("\"version_id\":7", afterWarmup);

            byte[] errorPayload = Encoding.UTF8.GetBytes(
                "{\"statement_id\":\"s-err\",\"unknown_root_field\":123," +
                "\"status\":{\"state\":\"FAILED\",\"sql_state\":\"42601\",\"unknown_status\":\"x\"," +
                "\"error\":{\"error_code\":\"SYNTAX_ERROR\",\"message\":\"bad sql\",\"unknown_err\":true}}}");
            ExecuteStatementResponse? parsedError =
                StatementExecutionClient.DeserializeExecuteStatementResponse(errorPayload);
            Assert.NotNull(parsedError);
            Assert.Equal("s-err", parsedError!.StatementId);
            Assert.Equal("FAILED", parsedError.Status?.State);
            Assert.Equal("42601", parsedError.Status?.SqlState);
            Assert.Equal("SYNTAX_ERROR", parsedError.Status?.Error?.ErrorCode);
            Assert.Equal("bad sql", parsedError.Status?.Error?.Message);
        }
    }
}
