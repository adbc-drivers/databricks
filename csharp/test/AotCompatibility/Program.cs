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
using System.Net.Http;
using AdbcDrivers.Databricks.Telemetry.Proto;
using Apache.Arrow.Adbc;
using Google.Protobuf;

namespace AdbcDrivers.Databricks.AotCompatibility
{
    /// <summary>
    /// Runs the NativeAOT-published driver without a warehouse. It checks that telemetry keeps
    /// its proto enum names after trimming, that Thrift sends OpenSession to a local stub server
    /// and handles its error response, and that SEA gets as far as sending CreateSession. A
    /// reflection or AOT failure stops the driver before it sends the request, so it fails
    /// these checks.
    /// </summary>
    internal static class Program
    {
        private const string WarehouseId = "aot-check";

        private static int Main()
        {
            int failures = CheckTelemetryEnumNames();
            failures += CheckThriftSendsOpenSession();
            failures += CheckRestSendsCreateSession();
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

        private static int CheckThriftSendsOpenSession()
        {
            using StubServer server = new StubServer();
            Exception? error = Connect($"127.0.0.1:{server.Port}", "thrift");
            int failures = ExpectAdbcException("thrift", error);
            if (!server.HasRequest("POST", $"/sql/1.0/warehouses/{WarehouseId}"))
            {
                Console.Error.WriteLine($"thrift: no OpenSession request reached the stub server. Requests: {server.Describe()}");
                failures++;
            }
            return failures;
        }

        private static int CheckRestSendsCreateSession()
        {
            // SEA always connects to https://<host> on port 443, so it can't use the plain-HTTP
            // stub server. Nothing listens on 127.0.0.1:443 in CI, so sending CreateSession fails
            // with an HttpRequestException, which the driver reaches only after it has built and
            // serialized the request.
            Exception? error = Connect("127.0.0.1", "rest");
            int failures = ExpectAdbcException("rest", error);
            if (error != null && !HasCause<HttpRequestException>(error))
            {
                Console.Error.WriteLine($"rest: the failure did not come from sending CreateSession: {error}");
                failures++;
            }
            return failures;
        }

        private static Exception? Connect(string hostAndPort, string protocol)
        {
            DatabricksDriver driver = new DatabricksDriver();
            using AdbcDatabase database = driver.Open(new Dictionary<string, string>
            {
                [AdbcOptions.Uri] = $"http://{hostAndPort}/sql/1.0/warehouses/{WarehouseId}",
                [DatabricksParameters.Protocol] = protocol,
                [DatabricksParameters.Token] = "placeholder-token-for-aot-check",
                [DatabricksParameters.TransportErrorRetry] = "false",
            });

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

        private static int ExpectAdbcException(string protocol, Exception? error)
        {
            if (error is AdbcException)
            {
                string firstLine = error.Message.Split('\n')[0].TrimEnd();
                Console.WriteLine($"{protocol}: connection failed with {error.GetType().FullName}: {firstLine}");
                return 0;
            }

            Console.Error.WriteLine(error == null
                ? $"{protocol}: unexpectedly connected."
                : $"{protocol}: unexpected exception: {error}");
            return 1;
        }

        private static bool HasCause<T>(Exception error) where T : Exception
        {
            for (Exception? current = error; current != null; current = current.InnerException)
            {
                if (current is T)
                {
                    return true;
                }
            }
            return false;
        }
    }
}
