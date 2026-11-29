/*
* Copyright (c) 2025 ADBC Drivers Contributors
*
* This file has been modified from its original version, which is
* under the Apache License:
*
* Licensed to the Apache Software Foundation (ASF) under one
* or more contributor license agreements.  See the NOTICE file
* distributed with this work for additional information
* regarding copyright ownership.  The ASF licenses this file
* to you under the Apache License, Version 2.0 (the
* "License"); you may not use this file except in compliance
* with the License.  You may obtain a copy of the License at
*
*    http://www.apache.org/licenses/LICENSE-2.0
*
* Unless required by applicable law or agreed to in writing, software
* distributed under the License is distributed on an "AS IS" BASIS,
* WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
* See the License for the specific language governing permissions and
* limitations under the License.
*/

using System;
using System.Collections.Generic;
using System.Data.SqlTypes;
using System.Linq;
using System.Text;
using System.Text.Json;
using Apache.Arrow.Adbc;
using AdbcDrivers.Databricks.Telemetry;
using AdbcDrivers.HiveServer2;
using AdbcDrivers.HiveServer2.Hive2;
using AdbcDrivers.HiveServer2.Spark;
using Apache.Arrow.Adbc.Tests;
using AdbcDrivers.Tests.HiveServer2;
using AdbcDrivers.Tests.HiveServer2.Common;
using Apache.Arrow.Types;

namespace AdbcDrivers.Databricks.Tests
{
    public class DatabricksTestEnvironment : CommonTestEnvironment<DatabricksTestConfiguration>
    {
        /// <summary>
        /// Schema in the test workspace holding stable, hand-managed fixture
        /// tables (<c>all_column_types</c>, <c>cross_ref_customers</c>, …).
        /// Tests must treat this schema as read-only — never CREATE/DROP/INSERT
        /// here. Per-run mutable state lives in
        /// <c>TestConfiguration.Metadata.Schema</c>, which CI sets to a
        /// per-run-unique schema. See docs/e2e-test-isolation-guidance.md.
        /// </summary>
        public const string FixtureSchema = "adbc_testing";

        /// <summary>
        /// Normalizes a serialized MAP for order-insensitive comparison by sorting the
        /// top-level object's keys. Databricks <c>MAP</c> key order is unspecified — the
        /// server may return keys in any order — and JDBC preserves that server order
        /// without sorting, so a MAP must be compared by its content, not by key order.
        /// Only the map's own keys are reordered; each value's raw JSON is preserved
        /// verbatim, so nested STRUCT field order (which IS significant) is untouched.
        /// Non-object JSON (e.g. a top-level array) is returned unchanged.
        ///
        /// Normalization is intentionally shallow: a MAP nested inside a value keeps the
        /// server's key order in its raw JSON and is NOT reordered. Current MAP test data
        /// only has scalar values, so this is safe today; if a future case nests a MAP
        /// inside a value, this method must be made recursive to avoid reintroducing the
        /// key-order flake for that case.
        /// </summary>
        internal static string? NormalizeMapJson(string? json)
        {
            if (string.IsNullOrEmpty(json))
            {
                return json;
            }

            using JsonDocument doc = JsonDocument.Parse(json);
            if (doc.RootElement.ValueKind != JsonValueKind.Object)
            {
                return json;
            }

            IEnumerable<string> entries = doc.RootElement.EnumerateObject()
                .OrderBy(p => p.Name, StringComparer.Ordinal)
                .Select(p => JsonSerializer.Serialize(p.Name) + ":" + p.Value.GetRawText());
            return "{" + string.Join(",", entries) + "}";
        }

        public class Factory : Factory<DatabricksTestEnvironment>
        {
            public override DatabricksTestEnvironment Create(Func<AdbcConnection> getConnection) => new(getConnection);
        }

        private DatabricksTestEnvironment(Func<AdbcConnection> getConnection) : base(getConnection) { }

        public override string TestConfigVariable => "DATABRICKS_TEST_CONFIG_FILE";

        public override string SqlDataResourceLocation => "Resources/Databricks.sql";

        public override int ExpectedColumnCount => 19;

        public override AdbcDriver CreateNewDriver() => new DatabricksDriver();

        public override string GetCreateTemporaryTableStatement(string tableName, string columns)
        {
            return string.Format("CREATE TABLE {0} ({1})", tableName, columns);
        }

        public override string Delimiter => "`";

        public override Dictionary<string, string> GetDriverParameters(DatabricksTestConfiguration testConfiguration)
        {
            Dictionary<string, string> parameters = new(StringComparer.OrdinalIgnoreCase);

            if (!string.IsNullOrEmpty(testConfiguration.HostName))
            {
                parameters.Add(SparkParameters.HostName, testConfiguration.HostName!);
            }
            if (!string.IsNullOrEmpty(testConfiguration.Uri))
            {
                parameters.Add(AdbcOptions.Uri, testConfiguration.Uri!);
            }
            if (!string.IsNullOrEmpty(testConfiguration.Port))
            {
                parameters.Add(SparkParameters.Port, testConfiguration.Port!);
            }
            if (!string.IsNullOrEmpty(testConfiguration.Path))
            {
                parameters.Add(SparkParameters.Path, testConfiguration.Path!);
            }
            if (!string.IsNullOrEmpty(testConfiguration.Token))
            {
                parameters.Add(SparkParameters.Token, testConfiguration.Token!);
            }
            if (!string.IsNullOrEmpty(testConfiguration.AccessToken))
            {
                parameters.Add(SparkParameters.AccessToken, testConfiguration.AccessToken);
            }
            if (!string.IsNullOrEmpty(testConfiguration.Username))
            {
                parameters.Add(AdbcOptions.Username, testConfiguration.Username!);
            }
            if (!string.IsNullOrEmpty(testConfiguration.Password))
            {
                parameters.Add(AdbcOptions.Password, testConfiguration.Password!);
            }
            if (!string.IsNullOrEmpty(testConfiguration.AuthType))
            {
                parameters.Add(SparkParameters.AuthType, testConfiguration.AuthType!);
            }
            if (!string.IsNullOrEmpty(testConfiguration.OAuthGrantType))
            {
                parameters.Add(DatabricksParameters.OAuthGrantType, testConfiguration.OAuthGrantType!);
            }
            if (!string.IsNullOrEmpty(testConfiguration.OAuthClientId))
            {
                parameters.Add(DatabricksParameters.OAuthClientId, testConfiguration.OAuthClientId!);
            }
            if (!string.IsNullOrEmpty(testConfiguration.OAuthClientSecret))
            {
                parameters.Add(DatabricksParameters.OAuthClientSecret, testConfiguration.OAuthClientSecret!);
            }
            if (!string.IsNullOrEmpty(testConfiguration.OAuthScope))
            {
                parameters.Add(DatabricksParameters.OAuthScope, testConfiguration.OAuthScope!);
            }
            if (!string.IsNullOrEmpty(testConfiguration.Catalog))
            {
                parameters.Add(AdbcOptions.Connection.CurrentCatalog, testConfiguration.Catalog!);
            }
            if (!string.IsNullOrEmpty(testConfiguration.DbSchema))
            {
                parameters.Add(AdbcOptions.Connection.CurrentDbSchema, testConfiguration.DbSchema!);
            }
            if (!string.IsNullOrEmpty(testConfiguration.Type))
            {
                parameters.Add(SparkParameters.Type, testConfiguration.Type!);
            }
            if (!string.IsNullOrEmpty(testConfiguration.DataTypeConversion))
            {
                parameters.Add(SparkParameters.DataTypeConv, testConfiguration.DataTypeConversion!);
            }
            if (!string.IsNullOrEmpty(testConfiguration.BatchSize))
            {
                parameters.Add(ApacheParameters.BatchSize, testConfiguration.BatchSize!);
            }
            if (!string.IsNullOrEmpty(testConfiguration.PollTimeMilliseconds))
            {
                parameters.Add(ApacheParameters.PollTimeMilliseconds, testConfiguration.PollTimeMilliseconds!);
            }
            if (!string.IsNullOrEmpty(testConfiguration.ConnectTimeoutMilliseconds))
            {
                parameters.Add(SparkParameters.ConnectTimeoutMilliseconds, testConfiguration.ConnectTimeoutMilliseconds!);
            }
            if (!string.IsNullOrEmpty(testConfiguration.QueryTimeoutSeconds))
            {
                parameters.Add(ApacheParameters.QueryTimeoutSeconds, testConfiguration.QueryTimeoutSeconds!);
            }
            if (!string.IsNullOrEmpty(testConfiguration.FetchHeartbeatInterval))
            {
                parameters.Add(DatabricksParameters.FetchHeartbeatInterval, testConfiguration.FetchHeartbeatInterval!);
            }
            if (!string.IsNullOrEmpty(testConfiguration.OperationStatusRequestTimeout))
            {
                parameters.Add(DatabricksParameters.OperationStatusRequestTimeout, testConfiguration.OperationStatusRequestTimeout!);
            }
            if (!string.IsNullOrEmpty(testConfiguration.EnableMultipleCatalogSupport))
            {
                parameters.Add(DatabricksParameters.EnableMultipleCatalogSupport, testConfiguration.EnableMultipleCatalogSupport!);
            }
            if (!string.IsNullOrEmpty(testConfiguration.ScopeCurrentCatalog))
            {
                parameters.Add(DatabricksParameters.ScopeCurrentCatalog, testConfiguration.ScopeCurrentCatalog!);
            }
            if (!string.IsNullOrEmpty(testConfiguration.TracePropagationEnabled))
            {
                parameters.Add(DatabricksParameters.TracePropagationEnabled, testConfiguration.TracePropagationEnabled!);
            }
            if (!string.IsNullOrEmpty(testConfiguration.TraceParentHeaderName))
            {
                parameters.Add(DatabricksParameters.TraceParentHeaderName, testConfiguration.TraceParentHeaderName!);
            }
            if (!string.IsNullOrEmpty(testConfiguration.TraceStateEnabled))
            {
                parameters.Add(DatabricksParameters.TraceStateEnabled, testConfiguration.TraceStateEnabled!);
            }
            if (!string.IsNullOrEmpty(testConfiguration.EnableRunAsyncInThriftOp))
            {
                parameters.Add(DatabricksParameters.EnableRunAsyncInThriftOp, testConfiguration.EnableRunAsyncInThriftOp!);
            }
            if (!string.IsNullOrEmpty(testConfiguration.EnableDirectResults))
            {
                parameters.Add(DatabricksParameters.EnableDirectResults, testConfiguration.EnableDirectResults!);
            }
            if (!string.IsNullOrEmpty(testConfiguration.MaxBytesPerFetchRequest))
            {
                parameters.Add(DatabricksParameters.MaxBytesPerFetchRequest, testConfiguration.MaxBytesPerFetchRequest!);
            }
            if (!string.IsNullOrEmpty(testConfiguration.Protocol))
            {
                parameters.Add(DatabricksParameters.Protocol, testConfiguration.Protocol!);
            }
            if (testConfiguration.HttpOptions != null)
            {
                if (testConfiguration.HttpOptions.Tls != null)
                {
                    TlsTestConfiguration tlsOptions = testConfiguration.HttpOptions.Tls;
                    if (tlsOptions.Enabled.HasValue)
                    {
                        parameters.Add(HttpTlsOptions.IsTlsEnabled, tlsOptions.Enabled.Value.ToString());
                    }
                    if (tlsOptions.AllowSelfSigned.HasValue)
                    {
                        parameters.Add(HttpTlsOptions.AllowSelfSigned, tlsOptions.AllowSelfSigned.Value.ToString());
                    }
                    if (tlsOptions.AllowHostnameMismatch.HasValue)
                    {
                        parameters.Add(HttpTlsOptions.AllowHostnameMismatch, tlsOptions.AllowHostnameMismatch.Value.ToString());
                    }
                    if (tlsOptions.DisableServerCertificateValidation.HasValue)
                    {
                        parameters.Add(HttpTlsOptions.DisableServerCertificateValidation, tlsOptions.DisableServerCertificateValidation.Value.ToString());
                    }
                    if (!string.IsNullOrEmpty(tlsOptions.TrustedCertificatePath))
                    {
                        parameters.Add(HttpTlsOptions.TrustedCertificatePath, tlsOptions.TrustedCertificatePath!);
                    }
                }

                // Add proxy configuration if provided
                if (testConfiguration.HttpOptions.Proxy != null)
                {
                    ProxyTestConfiguration proxyOptions = testConfiguration.HttpOptions.Proxy;
                    if (!string.IsNullOrEmpty(proxyOptions.UseProxy))
                    {
                        parameters.Add(HttpProxyOptions.UseProxy, proxyOptions.UseProxy!);
                    }
                    if (!string.IsNullOrEmpty(proxyOptions.ProxyHost))
                    {
                        parameters.Add(HttpProxyOptions.ProxyHost, proxyOptions.ProxyHost!);
                    }
                    if (proxyOptions.ProxyPort.HasValue)
                    {
                        parameters.Add(HttpProxyOptions.ProxyPort, proxyOptions.ProxyPort.Value.ToString());
                    }
                    if (!string.IsNullOrEmpty(proxyOptions.ProxyAuth))
                    {
                        parameters.Add(HttpProxyOptions.ProxyAuth, proxyOptions.ProxyAuth!);
                    }
                    if (!string.IsNullOrEmpty(proxyOptions.ProxyUid))
                    {
                        parameters.Add(HttpProxyOptions.ProxyUID, proxyOptions.ProxyUid!);
                    }
                    if (!string.IsNullOrEmpty(proxyOptions.ProxyPwd))
                    {
                        parameters.Add(HttpProxyOptions.ProxyPWD, proxyOptions.ProxyPwd!);
                    }
                    if (!string.IsNullOrEmpty(proxyOptions.ProxyIgnoreList))
                    {
                        parameters.Add(HttpProxyOptions.ProxyIgnoreList, proxyOptions.ProxyIgnoreList!);
                    }
                }
            }

            // Force client telemetry on for all e2e runs so the suite emits real events
            // to {host}/telemetry-ext under the current driver version. Telemetry is off by
            // default (TelemetryConfiguration.Enabled = false); the driver reads this key via
            // TelemetryConfiguration.FromProperties. Indexer assignment keeps this idempotent
            // if a future config field also sets the key.
            parameters[TelemetryConfiguration.PropertyKeyEnabled] = "true";

            return parameters;
        }

        /// <summary>
        /// Opens a connection to the <c>ddl_uri</c> warehouse for test setup/teardown DDL, or
        /// returns null when it isn't configured and the test connection should run the DDL.
        /// </summary>
        public AdbcConnection? OpenDdlConnection(DatabricksTestConfiguration testConfiguration)
        {
            if (string.IsNullOrEmpty(testConfiguration.DdlUri))
            {
                return null;
            }

            // ddl_uri is the only endpoint, handled like the test connection's uri. The other
            // endpoint keys are blanked rather than removed so they still win over a
            // DATABRICKS_CONFIG_FILE endpoint (passed-in precedence is pinned); the driver
            // treats blank as unset.
            Dictionary<string, string> parameters = GetDriverParameters(testConfiguration);
            parameters[DatabricksParameters.DriverConfigTakePrecedence] = "false";
            parameters[AdbcOptions.Uri] = testConfiguration.DdlUri;
            parameters[SparkParameters.HostName] = string.Empty;
            parameters[SparkParameters.Port] = string.Empty;
            parameters[SparkParameters.Path] = string.Empty;
            parameters[DatabricksParameters.WarehouseId] = string.Empty;
            return CreateNewDriver().Open(parameters).Connect(new Dictionary<string, string>());
        }

        public override string VendorVersion => ((DatabricksConnection)Connection).VendorVersion;

        public override bool SupportsDelete => true;

        public override bool SupportsUpdate => true;

        public override bool SupportCatalogName => true;

        public override bool ValidateAffectedRows => true;

        public override string GetInsertStatement(string tableName, string columnName, string? value) =>
            string.Format("INSERT INTO {0} ({1}) SELECT {2};", tableName, columnName, value ?? "NULL");

        public override string? GetValueForProtocolVersion(string? unconvertedValue, string? convertedValue) =>
            Connection is AdbcDrivers.Databricks.StatementExecution.StatementExecutionConnection
                ? unconvertedValue
                : base.GetValueForProtocolVersion(unconvertedValue, convertedValue);

        public override object? GetValueForProtocolVersion(object? unconvertedValue, object? convertedValue) =>
            Connection is AdbcDrivers.Databricks.StatementExecution.StatementExecutionConnection
                ? convertedValue
                : base.GetValueForProtocolVersion(unconvertedValue, convertedValue);

        public override SampleDataBuilder GetSampleDataBuilder()
        {
            SampleDataBuilder sampleDataBuilder = new();
            bool dataTypeIsFloat = true; // ServerType == SparkServerType.Databricks || DataTypeConversion.HasFlag(DataTypeConversion.Scalar);
            Type floatNetType = dataTypeIsFloat ? typeof(float) : typeof(double);
            Type floatArrowType = dataTypeIsFloat ? typeof(FloatType) : typeof(DoubleType);
            object floatValue;
            if (dataTypeIsFloat)
                floatValue = 1f;
            else
                floatValue = 1d;

            bool isSeaConnection = Connection is AdbcDrivers.Databricks.StatementExecution.StatementExecutionConnection;

            // standard values
            var standardExpectedValues = new System.Collections.Generic.List<ColumnNetTypeArrowTypeValue>
            {
                new("id", typeof(long), typeof(Int64Type), 1L),
                new("int", typeof(int), typeof(Int32Type), 2),
                new("number_float", floatNetType, floatArrowType, floatValue),
                new("number_double", typeof(double), typeof(DoubleType), 4.56d),
                new("decimal", typeof(SqlDecimal), typeof(Decimal128Type), SqlDecimal.Parse("4.56")),
                new("big_decimal", typeof(SqlDecimal), typeof(Decimal128Type), SqlDecimal.Parse("9.9999999999999999999999999999999999999")),
                new("is_active", typeof(bool), typeof(BooleanType), true),
                new("name", typeof(string), typeof(StringType), "John Doe"),
                new("data", typeof(byte[]), typeof(BinaryType), UTF8Encoding.UTF8.GetBytes("abc123")),
                new("date", typeof(DateTime), typeof(Date32Type), new DateTime(2023, 9, 8)),
                new("timestamp", typeof(DateTimeOffset), typeof(TimestampType), new DateTimeOffset(new DateTime(2023, 9, 8, 12, 34, 56), TimeSpan.Zero)),
            };
            // TODO: PECO-3014 - SEA returns INTERVAL in a different string format than Thrift
            if (!isSeaConnection)
                standardExpectedValues.Add(new("interval", typeof(string), typeof(StringType), "178956969-11"));
            standardExpectedValues.AddRange(new[]
            {
                new ColumnNetTypeArrowTypeValue("numbers", typeof(string), typeof(StringType), "[1,2,3]"),
                new ColumnNetTypeArrowTypeValue("person", typeof(string), typeof(StringType), """{"name":"John Doe","age":30}"""),
                // MAP key order is unspecified server-side (and JDBC preserves server order
                // without sorting), so validate the map's content order-insensitively rather
                // than by exact key order. (The "29" being a quoted string rather than numeric
                // is a separate, pre-existing quirk of the serialized output.)
                new ColumnNetTypeArrowTypeValue("map", typeof(string), typeof(StringType), true,
                    actual => NormalizeMapJson("""{"age":"29","name":"Jane Doe"}""") == NormalizeMapJson(actual as string)),
            });

            sampleDataBuilder.Samples.Add(
                new SampleData()
                {
                    Query = "SELECT " +
                            "CAST(1 as BIGINT) as id, " +
                            "CAST(2 as INTEGER) as int, " +
                            "CAST(1 as FLOAT) as number_float, " +
                            "CAST(4.56 as DOUBLE) as number_double, " +
                            "4.56BD as decimal, " +
                            "9.9999999999999999999999999999999999999BD as big_decimal, " +
                            "CAST(True as BOOLEAN) as is_active, " +
                            "'John Doe' as name, " +
                            "X'616263313233' as data, " +
                            "DATE '2023-09-08' as date, " +
                            "TIMESTAMP '2023-09-08 12:34:56+00:00' as timestamp, " +
                            (isSeaConnection ? "" : "INTERVAL 178956969 YEAR 11 MONTH as interval, ") + // TODO: PECO-3014 - SEA returns INTERVAL in a different string format than Thrift
                            "ARRAY(1, 2, 3) as numbers, " +
                            "STRUCT('John Doe' as name, 30 as age) as person," +
                            "MAP('name', CAST('Jane Doe' AS STRING), 'age', CAST(29 AS INT)) as map",
                    ExpectedValues = standardExpectedValues
                });

            sampleDataBuilder.Samples.Add(
                new SampleData()
                {
                    Query = "SELECT  " +
                            "CAST(NULL as BIGINT) as id, " +
                            "CAST(NULL as INTEGER) as int, " +
                            "CAST(NULL as FLOAT) as number_float, " +
                            "CAST(NULL as DOUBLE) as number_double, " +
                            "CAST(NULL as DECIMAL(38,2)) as decimal,  " +
                            "CAST(NULL as BOOLEAN) as is_active, " +
                            "CAST(NULL as STRING)  as name, " +
                            "CAST(NULL as BINARY) as data, " +
                            "CAST(NULL as DATE) as date, " +
                            "CAST(NULL as TIMESTAMP) as timestamp," +
                            "CAST(NULL as MAP<STRING, INTEGER>) as map, " +
                            "CAST(NULL as ARRAY<INTEGER>) as numbers, " +
                            "CAST(NULL as STRUCT<field: STRING>) as person, " +
                            "MAP(CAST('EMPTY' as STRING), CAST(NULL as INTEGER)) as map_null, " +
                            "ARRAY(NULL,NULL,NULL) as numbers_null, " +
                            "STRUCT(CAST(NULL as STRING), CAST(NULL as INTEGER)) as person_null",
                    ExpectedValues =
                    [
                        new("id", typeof(long), typeof(Int64Type), null),
                        new("int", typeof(int), typeof(Int32Type), null),
                        new("number_float", floatNetType, floatArrowType, null),
                        new("number_double", typeof(double), typeof(DoubleType), null),
                        new("decimal", typeof(SqlDecimal), typeof(Decimal128Type), null),
                        new("is_active", typeof(bool), typeof(BooleanType), null),
                        new("name", typeof(string), typeof(StringType), null),
                        new("data", typeof(byte[]), typeof(BinaryType), null),
                        new("date", typeof(DateTime), typeof(Date32Type), null),
                        new("timestamp", typeof(DateTimeOffset), typeof(TimestampType), null),
                        new("map", typeof(string), typeof(StringType), null),
                        new("numbers", typeof(string), typeof(StringType), null),
                        new("person", typeof(string), typeof(StringType), null),
                        new("map_null", typeof(string), typeof(StringType), """{"EMPTY":null}"""),
                        new("numbers_null", typeof(string), typeof(StringType), """[null,null,null]"""),
                        new("person_null", typeof(string), typeof(StringType), """{"col1":null,"col2":null}"""),
                    ]
                });

            // complex struct
            sampleDataBuilder.Samples.Add(
            new SampleData()
            {
                Query = "SELECT " +
                         "STRUCT(" +
                         "\"Iron Man\" as name," +
                         "\"Avengers\" as team," +
                         "ARRAY(\"Genius\", \"Billionaire\", \"Playboy\", \"Philanthropist\") as powers," +
                         "ARRAY(" +
                         "  STRUCT(" +
                         "    \"Captain America\" as name, " +
                         "    \"Avengers\" as team, " +
                         "    ARRAY(\"Super Soldier Serum\", \"Vibranium Shield\") as powers, " +
                         "    ARRAY(" +
                         "     STRUCT(" +
                         "       \"Thanos\" as name, " +
                         "       \"Black Order\" as team, " +
                         "       ARRAY(\"Infinity Gauntlet\", \"Super Strength\", \"Teleportation\") as powers, " +
                         "       ARRAY(" +
                         "         STRUCT(" +
                         "           \"Loki\" as name, " +
                         "           \"Asgard\" as team, " +
                         "           ARRAY(\"Magic\", \"Shapeshifting\", \"Trickery\") as powers " +
                         "          )" +
                         "        ) as allies" +
                         "      )" +
                         "    ) as enemies" +
                         " )," +
                         " STRUCT(" +
                         "    \"Spider-Man\" as name, " +
                         "    \"Avengers\" as team, " +
                         "    ARRAY(\"Spider-Sense\", \"Web-Shooting\", \"Wall-Crawling\") as powers, " +
                         "    ARRAY(" +
                         "      STRUCT(" +
                         "        \"Green Goblin\" as name, " +
                         "        \"Sinister Six\" as team, " +
                         "        ARRAY(\"Glider\", \"Pumpkin Bombs\", \"Super Strength\") as powers, " +
                         "         ARRAY(" +
                         "          STRUCT(" +
                         "            \"Doctor Octopus\" as name, " +
                         "            \"Sinister Six\" as team, " +
                         "            ARRAY(\"Mechanical Arms\", \"Genius\", \"Madness\") as powers " +
                         "          )" +
                         "        ) as allies" +
                         "      )" +
                         "    ) as enemies" +
                         "  )" +
                         " ) as friends" +
                         ") as iron_man",
                ExpectedValues =
                   [
                        new("iron_man", typeof(string), typeof(StringType), "{\"name\":\"Iron Man\",\"team\":\"Avengers\",\"powers\":[\"Genius\",\"Billionaire\",\"Playboy\",\"Philanthropist\"],\"friends\":[{\"name\":\"Captain America\",\"team\":\"Avengers\",\"powers\":[\"Super Soldier Serum\",\"Vibranium Shield\"],\"enemies\":[{\"name\":\"Thanos\",\"team\":\"Black Order\",\"powers\":[\"Infinity Gauntlet\",\"Super Strength\",\"Teleportation\"],\"allies\":[{\"name\":\"Loki\",\"team\":\"Asgard\",\"powers\":[\"Magic\",\"Shapeshifting\",\"Trickery\"]}]}]},{\"name\":\"Spider-Man\",\"team\":\"Avengers\",\"powers\":[\"Spider-Sense\",\"Web-Shooting\",\"Wall-Crawling\"],\"enemies\":[{\"name\":\"Green Goblin\",\"team\":\"Sinister Six\",\"powers\":[\"Glider\",\"Pumpkin Bombs\",\"Super Strength\"],\"allies\":[{\"name\":\"Doctor Octopus\",\"team\":\"Sinister Six\",\"powers\":[\"Mechanical Arms\",\"Genius\",\"Madness\"]}]}]}]}")
                   ]
            });

            return sampleDataBuilder;
        }
    }
}
