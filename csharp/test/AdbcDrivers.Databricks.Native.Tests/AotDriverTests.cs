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
using System.IO;
using System.Net.Http;
using Apache.Arrow.Adbc;
using Apache.Arrow.Adbc.C;
using Xunit;

namespace AdbcDrivers.Databricks.Native.Tests
{
    /// <summary>
    /// Loads the NativeAOT-published <c>AdbcDrivers.Databricks.Native</c> shared library through
    /// <see cref="CAdbcDriverImporter"/> and checks it over the C ABI. These checks replace the
    /// NativeAOT compatibility app that was removed in 43e23ff4:
    /// <list type="bullet">
    /// <item>Thrift sends OpenSession to a loopback stub and fails cleanly on its 400 reply.</item>
    /// <item>SEA gets as far as sending CreateSession. Exception types don't cross the C ABI, so
    /// the SEA check asserts on the error text: a network or HTTP failure, not a JSON or
    /// reflection failure.</item>
    /// </list>
    /// The telemetry enum-name check (protobuf JsonFormatter under trimming) is not in this
    /// project; see the report on the native test gap.
    ///
    /// <para>The library path comes from <c>ADBC_TEST_AOT_FIXTURE_PATH</c>. The tests skip when it
    /// isn't set or the file is missing.</para>
    /// </summary>
    public class AotDriverTests
    {
        private const string FixturePathEnvVar = "ADBC_TEST_AOT_FIXTURE_PATH";
        private const string WarehouseId = "aot-check";
        private const string DatabricksEntryPoint = "AdbcDriverDatabricksInit";
        private const string GenericEntryPoint = "AdbcDriverInit";

        /// <summary>Returns the path to the published native library, or skips the test.</summary>
        private static string RequireFixture()
        {
            string? path = Environment.GetEnvironmentVariable(FixturePathEnvVar);
            bool available = !string.IsNullOrEmpty(path) && File.Exists(path);
            Skip.IfNot(
                available,
                $"Set {FixturePathEnvVar} to the NativeAOT-published AdbcDrivers.Databricks.Native shared library to run this test.");
            return path!;
        }

        private static Dictionary<string, string> Parameters(string hostAndPort, string protocol) => new Dictionary<string, string>
        {
            [AdbcOptions.Uri] = $"http://{hostAndPort}/sql/1.0/warehouses/{WarehouseId}",
            [DatabricksParameters.Protocol] = protocol,
            [DatabricksParameters.Token] = "placeholder-token-for-aot-check",
            [DatabricksParameters.TransportErrorRetry] = "false",
        };

        /// <summary>
        /// Opens and connects through the native driver. Returns the exception that connect threw,
        /// or null when it connected.
        /// </summary>
        private static Exception? Connect(string libraryPath, string entryPoint, string hostAndPort, string protocol)
        {
            using AdbcDriver driver = CAdbcDriverImporter.Load(libraryPath, entryPoint);
            using AdbcDatabase database = driver.Open(Parameters(hostAndPort, protocol));
            try
            {
                using AdbcConnection connection = database.Connect(null);
                return null;
            }
            catch (Exception ex)
            {
                return ex;
            }
        }

        [SkippableTheory]
        [InlineData(DatabricksEntryPoint)]
        [InlineData(GenericEntryPoint)]
        public void EntryPointLoadsAndSendsOpenSession(string entryPoint)
        {
            string libraryPath = RequireFixture();
            using StubServer server = new StubServer();

            Exception? error = Connect(libraryPath, entryPoint, $"127.0.0.1:{server.Port}", "thrift");

            Assert.IsAssignableFrom<AdbcException>(error);
            Assert.True(
                server.HasRequest("POST", $"/sql/1.0/warehouses/{WarehouseId}"),
                $"No OpenSession request reached the stub server via {entryPoint}. Requests: {server.Describe()}");
        }

        [SkippableFact]
        public void ThriftSendsOpenSessionAndFailsCleanly()
        {
            string libraryPath = RequireFixture();
            using StubServer server = new StubServer();

            Exception? error = Connect(libraryPath, DatabricksEntryPoint, $"127.0.0.1:{server.Port}", "thrift");

            Assert.IsAssignableFrom<AdbcException>(error);
            Assert.True(
                server.HasRequest("POST", $"/sql/1.0/warehouses/{WarehouseId}"),
                $"No OpenSession request reached the stub server. Requests: {server.Describe()}");
        }

        [SkippableFact]
        public void RestSendsCreateSessionAndFailsOnTheNetwork()
        {
            string libraryPath = RequireFixture();

            // SEA always connects to https://<host> on port 443 and can't use the plain-HTTP stub.
            // Nothing listens on 127.0.0.1:443 in CI, so the failure must come from sending
            // CreateSession, after the request was built and serialized.
            Exception? error = Connect(libraryPath, DatabricksEntryPoint, "127.0.0.1", "rest");

            Assert.IsAssignableFrom<AdbcException>(error);
            string message = error!.Message;
            Assert.True(
                ContainsAny(message, "HttpRequestException", "Connection refused", "actively refused",
                    "No connection could be made", "Connection reset", "HttpClient"),
                $"SEA error text does not show a network or HTTP failure: {message}");
            Assert.False(
                ContainsAny(message, "JsonException", "Reflection", "JsonSerializer", "NotSupportedException",
                    "JsonTypeInfo", "Serialization"),
                $"SEA error text shows a JSON or reflection failure: {message}");
        }

        private static bool ContainsAny(string text, params string[] needles)
        {
            foreach (string needle in needles)
            {
                if (text.Contains(needle, StringComparison.OrdinalIgnoreCase))
                {
                    return true;
                }
            }
            return false;
        }
    }
}
