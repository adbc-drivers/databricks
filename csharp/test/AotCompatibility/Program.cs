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
using AdbcDrivers.Databricks.Telemetry.Proto;
using Apache.Arrow.Adbc;
using Google.Protobuf;

namespace AdbcDrivers.Databricks.AotCompatibility
{
    /// <summary>
    /// Runs the NativeAOT-published driver without a warehouse. It checks that telemetry keeps
    /// its proto enum names after trimming, and that connecting over both protocols reaches the
    /// network and fails with the expected <see cref="AdbcException"/> rather than a
    /// reflection or AOT error.
    /// </summary>
    internal static class Program
    {
        private const string UnreachableUri = "http://127.0.0.1:1/sql/1.0/warehouses/aot-check";

        private static int Main()
        {
            int failures = CheckTelemetryEnumNames();
            failures += CheckConnectionFails("thrift");
            failures += CheckConnectionFails("rest");
            Console.WriteLine(failures == 0 ? "NativeAOT check passed." : $"NativeAOT check failed: {failures} problem(s).");
            return failures == 0 ? 0 : 1;
        }

        private static int CheckTelemetryEnumNames()
        {
            OssSqlDriverTelemetryLog telemetryLog = new OssSqlDriverTelemetryLog
            {
                DriverConnectionParams = new DriverConnectionParameters
                {
                    Mode = DriverMode.Types.Type.Thrift,
                    AuthMech = DriverAuthMech.Types.Type.Pat,
                },
                SqlOperation = new SqlExecutionEvent
                {
                    StatementType = Statement.Types.Type.Query,
                },
            };
            string json = new JsonFormatter(JsonFormatter.Settings.Default
                .WithPreserveProtoFieldNames(true)).Format(telemetryLog);
            Console.WriteLine($"Telemetry JSON: {json}");

            int failures = 0;
            foreach (string expected in new[] { "\"THRIFT\"", "\"PAT\"", "\"QUERY\"" })
            {
                if (!json.Contains(expected))
                {
                    Console.Error.WriteLine($"Telemetry JSON is missing the enum name {expected}.");
                    failures++;
                }
            }
            return failures;
        }

        private static int CheckConnectionFails(string protocol)
        {
            DatabricksDriver driver = new DatabricksDriver();
            using AdbcDatabase database = driver.Open(new Dictionary<string, string>
            {
                [AdbcOptions.Uri] = UnreachableUri,
                [DatabricksParameters.Protocol] = protocol,
                [DatabricksParameters.Token] = "placeholder-token-for-aot-check",
                [DatabricksParameters.TransportErrorRetry] = "false",
            });

            try
            {
                using AdbcConnection connection = database.Connect(null);
                Console.Error.WriteLine($"{protocol}: unexpectedly connected to {UnreachableUri}.");
                return 1;
            }
            catch (AdbcException ex)
            {
                string firstLine = ex.Message.Split('\n')[0].TrimEnd();
                Console.WriteLine($"{protocol}: expected connection failure: {ex.GetType().FullName}: {firstLine}");
                return 0;
            }
            catch (Exception ex)
            {
                Console.Error.WriteLine($"{protocol}: unexpected exception: {ex}");
                return 1;
            }
        }
    }
}
