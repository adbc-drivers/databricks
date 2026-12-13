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
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using AdbcDrivers.Databricks.StatementExecution;
using AdbcDrivers.HiveServer2;
using AdbcDrivers.HiveServer2.Hive2;
using AdbcDrivers.HiveServer2.Spark;
using Apache.Arrow;
using Apache.Arrow.Adbc;
using Apache.Arrow.Adbc.Tests.Metadata;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Moq;
using Moq.Protected;
using Xunit;

namespace AdbcDrivers.Databricks.Tests.Unit.StatementExecution
{
    public class StatementExecutionMetadataResponseTests
    {
        private static readonly string[] s_catalogs = { "main", "marketing", "other", "foo_bar", "fooxbar" };

        public static IEnumerable<object?[]> CatalogPatterns()
        {
            (string? Pattern, string[] Matches)[] patterns =
            {
                ("main", new[] { "main" }),
                ("ma%", new[] { "main", "marketing" }),
                ("ma_n", new[] { "main" }),
                (null, s_catalogs),
                ("%", s_catalogs),
                ("%%", s_catalogs),
                ("", System.Array.Empty<string>()),
                ("missing%", System.Array.Empty<string>()),
                ("MA%", new[] { "main", "marketing" }),
                (@"foo\_bar", new[] { "foo_bar" }),
                ("foo_bar", new[] { "foo_bar", "fooxbar" }),
            };
            foreach (int mode in new[] { 0, 1 })
            {
                foreach (var depth in new[] { AdbcConnection.GetObjectsDepth.All, AdbcConnection.GetObjectsDepth.Tables })
                    foreach (var (pattern, matches) in patterns)
                        yield return new object?[] { mode, depth, pattern, matches };
            }
            foreach (int mode in new[] { 2, 3 })
                yield return new object?[] { mode, AdbcConnection.GetObjectsDepth.All, null, s_catalogs };
        }

        [Theory]
        [MemberData(nameof(CatalogPatterns))]
        public async Task GetObjects_NativeCatalogPatternsPreserveChildrenAndShowScopes(
            int mode, AdbcConnection.GetObjectsDepth depth, string? pattern, string[] expectedCatalogs)
        {
            List<string> statements = new List<string>();
            using HttpClient http = CreateHttpClient(mode, statements, expectedCatalogs);
            using StatementExecutionConnection connection = CreateConnection(http);
            using IArrowArrayStream stream = connection.GetObjects(depth, pattern, "default", "t1", null, null);
            using RecordBatch? batch = await stream.ReadNextRecordBatchAsync();

            Assert.NotNull(batch);
            List<AdbcCatalog> catalogs = GetObjectsParser.ParseCatalog(batch, null);
            Assert.Equal<string?>(expectedCatalogs.OrderBy(name => name),
                catalogs.Select(catalog => catalog.Name).OrderBy(name => name));
            foreach (AdbcCatalog catalog in catalogs)
            {
                if (mode == 0 && pattern != null &&
                    !string.Equals(pattern, catalog.Name, StringComparison.OrdinalIgnoreCase))
                {
                    Assert.Empty(catalog.DbSchemas!);
                    continue;
                }

                AdbcDbSchema schema = Assert.Single(catalog.DbSchemas!);
                Assert.Equal("default", schema.Name);
                AdbcTable table = Assert.Single(schema.Tables!);
                Assert.Equal("t1", table.Name);
                if (depth == AdbcConnection.GetObjectsDepth.All)
                {
                    AdbcColumn column = Assert.Single(table.Columns!);
                    Assert.Equal("a", column.Name);
                    Assert.Equal(1, column.OrdinalPosition);
                }
            }

            int catalogQueries = pattern == null && depth == AdbcConnection.GetObjectsDepth.All ? 2 : 1;
            Assert.Equal(catalogQueries,
                statements.Count(sql => sql.StartsWith("SHOW CATALOGS", StringComparison.Ordinal)));
            Assert.Single(statements, sql => sql.StartsWith("SHOW SCHEMAS", StringComparison.Ordinal));
            Assert.Single(statements, sql => sql.StartsWith("SHOW TABLES", StringComparison.Ordinal));
            int columnQueries = depth != AdbcConnection.GetObjectsDepth.All ? 0
                : pattern == null ? s_catalogs.Length : 1;
            Assert.Equal(columnQueries,
                statements.Count(sql => sql.StartsWith("SHOW COLUMNS", StringComparison.Ordinal)));
            if (pattern != null)
            {
                string scope = $"`{pattern.ToLowerInvariant()}`";
                Assert.Contains(statements, sql => sql.StartsWith("SHOW SCHEMAS", StringComparison.Ordinal)
                    && sql.Contains(scope));
                Assert.Contains(statements, sql => sql.StartsWith("SHOW TABLES", StringComparison.Ordinal)
                    && sql.Contains(scope));
                if (depth == AdbcConnection.GetObjectsDepth.All)
                    Assert.Contains(statements, sql => sql.StartsWith("SHOW COLUMNS", StringComparison.Ordinal)
                        && sql.Contains(scope));
            }
        }

        [Theory]
        [InlineData("GetCatalogs", false)]
        [InlineData("GetCatalogs", true)]
        [InlineData("GetSchemas", false)]
        [InlineData("GetSchemas", true)]
        [InlineData("GetTables", false)]
        [InlineData("GetTables", true)]
        [InlineData("GetColumns", false)]
        [InlineData("GetColumns", true)]
        public void MetadataCommand_RecordsResponseFormat(string command, bool native)
        {
            using HttpClient http = CreateHttpClient(native ? 1 : 0, new List<string>());
            using StatementExecutionConnection connection = CreateConnection(http);
            using StatementExecutionStatement statement = (StatementExecutionStatement)connection.CreateStatement();
            statement.SetOption(ApacheParameters.IsMetadataCommand, "true");
            statement.SetOption(ApacheParameters.CatalogName, "main");
            statement.SetOption(ApacheParameters.SchemaName, "default");
            statement.SetOption(ApacheParameters.TableName, "t1");
            statement.SqlQuery = command;
            QueryResult result = statement.ExecuteQuery();
            using IArrowArrayStream? stream = result.Stream;

            Assert.Equal(native, statement.IsNativeMetadataResult);
        }

        [Fact]
        public void MetadataCommand_ResetsNativeFlagForSyntheticResults()
        {
            using HttpClient http = CreateHttpClient(1, new List<string>());
            using StatementExecutionConnection connection = CreateConnection(http);
            using StatementExecutionStatement statement = (StatementExecutionStatement)connection.CreateStatement();
            statement.SetOption(ApacheParameters.IsMetadataCommand, "true");
            statement.SetOption(ApacheParameters.CatalogName, "main");
            statement.SqlQuery = "GetTables";
            using IArrowArrayStream? native = statement.ExecuteQuery().Stream;
            Assert.True(statement.IsNativeMetadataResult);

            statement.SetOption(ApacheParameters.TableTypes, "");
            using IArrowArrayStream? empty = statement.ExecuteQuery().Stream;
            Assert.False(statement.IsNativeMetadataResult);
        }

        [Theory]
        [InlineData("main", false, "main")]
        [InlineData("ma%", false, "main,marketing")]
        [InlineData("MA%", false, "main,marketing")]
        [InlineData("ma_n", false, "main")]
        [InlineData("foo_bar", false, "foo_bar,fooxbar")]
        [InlineData(@"foo\_bar", false, "foo_bar")]
        [InlineData("ma%", true, "")]
        [InlineData("foo_bar", true, "foo_bar")]
        [InlineData("%", true, "")]
        public async Task GetTables_NativeCatalogPatternsRespectLiteralMode(
            string catalog, bool literal, string expectedCatalogs)
        {
            var statements = new List<string>();
            using HttpClient http = CreateHttpClient(1, statements);
            using StatementExecutionConnection connection = CreateConnection(http);
            using var statement = (StatementExecutionStatement)connection.CreateStatement();
            statement.SetOption(ApacheParameters.IsMetadataCommand, "true");
            statement.SetOption(ApacheParameters.CatalogName, catalog);
            statement.SetOption(ApacheParameters.EscapePatternWildcards, literal.ToString());
            statement.SqlQuery = "GetTables";
            using var stream = statement.ExecuteQuery().Stream!;
            using var batch = (await stream.ReadNextRecordBatchAsync())!;

            Assert.True(statement.IsNativeMetadataResult);
            Assert.Equal(expectedCatalogs.Length == 0 ? System.Array.Empty<string>() : expectedCatalogs.Split(','),
                Enumerable.Range(0, batch.Length).Select(row => ((StringArray)batch.Column("TABLE_CAT")).GetString(row)));
            Assert.Contains($"IN CATALOG `{catalog}`", Assert.Single(statements));
        }

        [Theory]
        [InlineData("main")]
        [InlineData("marketing")]
        public async Task GetColumns_MixedResponses_PreserveNativeAttributesAndFlatOrdinals(string nativeCatalog)
        {
            using HttpClient http = CreateHttpClient(3, new List<string>(),
                nativeColumnsCatalog: nativeCatalog, columnType: "STRUCT<a:INT>");
            using StatementExecutionConnection connection = CreateConnection(http);
            using StatementExecutionStatement statement = (StatementExecutionStatement)connection.CreateStatement();
            statement.SetOption(ApacheParameters.IsMetadataCommand, "true");
            statement.SqlQuery = "GetColumns";
            using IArrowArrayStream stream = statement.ExecuteQuery().Stream!;
            using RecordBatch batch = (await stream.ReadNextRecordBatchAsync())!;

            Assert.False(statement.IsNativeMetadataResult);
            Assert.Equal(s_catalogs.Length, batch.Length);
            var catalogs = (StringArray)batch.Column("TABLE_CAT");
            var ordinals = (Int32Array)batch.Column("ORDINAL_POSITION");
            var defaults = (StringArray)batch.Column("COLUMN_DEF");
            var autoIncrement = (StringArray)batch.Column("IS_AUTO_INCREMENT");
            Assert.Equal(s_catalogs, Enumerable.Range(0, batch.Length).Select(row => catalogs.GetString(row)));

            using HttpClient nativeHttp = CreateHttpClient(1, new List<string>(), columnType: "STRUCT<a:INT>");
            using var nativeConnection = CreateConnection(nativeHttp);
            using var nativeStatement = nativeConnection.CreateStatement();
            nativeStatement.SetOption(ApacheParameters.IsMetadataCommand, "true");
            nativeStatement.SetOption(ApacheParameters.CatalogName, nativeCatalog);
            nativeStatement.SetOption(ApacheParameters.EscapePatternWildcards, "true");
            nativeStatement.SqlQuery = "GetColumns";
            using var nativeStream = nativeStatement.ExecuteQuery().Stream!;
            using var nativeBatch = (await nativeStream.ReadNextRecordBatchAsync())!;
            Assert.Equal(1, nativeBatch.Length);

            for (int row = 0; row < batch.Length; row++)
            {
                Assert.Equal(0, ordinals.GetValue(row));
                bool native = catalogs.GetString(row) == nativeCatalog;
                Assert.Equal(native ? "7" : null, defaults.GetString(row));
                Assert.Equal(native ? "YES" : "NO", autoIncrement.GetString(row));
                Assert.Equal(native ? 4 : 0, ((Int32Array)batch.Column("COLUMN_SIZE")).GetValue(row));
                Assert.Equal(native ? "server comment" : "", ((StringArray)batch.Column("REMARKS")).GetString(row));
                if (!native) continue;
                for (int column = 0; column < batch.ColumnCount; column++)
                {
                    switch (batch.Column(column))
                    {
                        case StringArray strings:
                            Assert.Equal(((StringArray)nativeBatch.Column(column)).GetString(0), strings.GetString(row));
                            break;
                        case Int16Array numbers:
                            Assert.Equal(((Int16Array)nativeBatch.Column(column)).GetValue(0), numbers.GetValue(row));
                            break;
                        case Int32Array numbers:
                            Assert.Equal(((Int32Array)nativeBatch.Column(column)).GetValue(0), numbers.GetValue(row));
                            break;
                        default:
                            throw new InvalidOperationException($"Unexpected metadata type: {batch.Column(column).Data.DataType}");
                    }
                }
            }
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task GetObjects_SkippedShowColumnsDoNotChangeOrdinals(bool native)
        {
            using HttpClient http = CreateHttpClient(
                native ? 1 : 0, new List<string>(), new[] { "main" }, prependEmptyShowColumn: true);
            using StatementExecutionConnection connection = CreateConnection(http);
            using IArrowArrayStream stream = connection.GetObjects(
                AdbcConnection.GetObjectsDepth.All, "main", "default", "t1", null, null);
            using RecordBatch batch = (await stream.ReadNextRecordBatchAsync())!;
            var catalog = Assert.Single(GetObjectsParser.ParseCatalog(batch, null));
            var schema = Assert.Single(catalog.DbSchemas!);
            var table = Assert.Single(schema.Tables!);
            var column = Assert.Single(table.Columns!);
            Assert.Equal("a", column.Name);
            Assert.Equal(1, column.OrdinalPosition);

            using var statement = connection.CreateStatement();
            statement.SetOption(ApacheParameters.IsMetadataCommand, "true");
            statement.SetOption(ApacheParameters.EscapePatternWildcards, "true");
            statement.SetOption(ApacheParameters.CatalogName, "main");
            statement.SetOption(ApacheParameters.SchemaName, "default");
            statement.SetOption(ApacheParameters.TableName, "t1");
            statement.SqlQuery = "GetColumns";
            using var flatStream = statement.ExecuteQuery().Stream!;
            using var flatBatch = (await flatStream.ReadNextRecordBatchAsync())!;
            Assert.Equal(native ? 1 : 2, flatBatch.Length);
            Assert.Equal(native ? "a" : "", ((StringArray)flatBatch.Column("COLUMN_NAME")).GetString(0));
            Assert.Equal(0, ((Int32Array)flatBatch.Column("ORDINAL_POSITION")).GetValue(0));
            if (!native)
                Assert.Equal(1, ((Int32Array)flatBatch.Column("ORDINAL_POSITION")).GetValue(1));
        }

        [Theory]
        [InlineData(0, false, false)]
        [InlineData(1, false, true)]
        [InlineData(0, true, false)]
        [InlineData(1, true, true)]
        [InlineData(2, true, false)]
        [InlineData(3, true, false)]
        public void NativeResponseAssertions_CheckInternalMetadataStatements(
            int mode, bool getObjects, bool expectedNative)
        {
            using HttpClient http = CreateHttpClient(mode, new List<string>());
            using var connection = (MetadataRecordingConnection)CreateConnection(http, recordMetadata: true);
            string[] commands;
            if (getObjects)
            {
                using var stream = connection.GetObjects(
                    AdbcConnection.GetObjectsDepth.All, null, "default", "t1", null, null);
                commands = new[] { "SHOW CATALOGS", "SHOW SCHEMAS", "SHOW TABLES", "SHOW COLUMNS" };
            }
            else
            {
                Assert.NotEmpty(connection.GetTableSchema("main", "default", "t1").FieldsList);
                commands = new[] { "SHOW COLUMNS" };
            }

            if (expectedNative)
            {
                connection.AssertNativeResponses(commands);
            }
            else
            {
                var exception = Assert.ThrowsAny<Xunit.Sdk.XunitException>(
                    () => connection.AssertNativeResponses(commands));
                Assert.Contains("fell back to SHOW", exception.Message);
            }
        }

        private static StatementExecutionConnection CreateConnection(HttpClient http, bool recordMetadata = false)
        {
            Dictionary<string, string> properties = new Dictionary<string, string>
            {
                [SparkParameters.HostName] = "test.databricks.com",
                [DatabricksParameters.WarehouseId] = "wh-1",
                [SparkParameters.AccessToken] = "token",
            };
            return recordMetadata
                ? new MetadataRecordingConnection(properties, http)
                : new StatementExecutionConnection(properties, http);
        }

        private static HttpClient CreateHttpClient(
            int mode, List<string> statements, string[]? matchingCatalogs = null, bool prependEmptyShowColumn = false,
            string nativeColumnsCatalog = "main", string columnType = "INT")
        {
            Mock<HttpMessageHandler> handler = new Mock<HttpMessageHandler>();
            handler.Protected()
                .Setup<Task<HttpResponseMessage>>("SendAsync",
                    ItExpr.IsAny<HttpRequestMessage>(), ItExpr.IsAny<CancellationToken>())
                .ReturnsAsync((HttpRequestMessage request, CancellationToken _) =>
                {
                    if (request.RequestUri?.AbsolutePath.EndsWith("/sessions") == true)
                        return Response("{\"session_id\":\"s1\"}");
                    if (request.Method != HttpMethod.Post)
                        return new HttpResponseMessage(HttpStatusCode.OK);

                    Assert.Equal("true", Assert.Single(request.Headers.GetValues("x-databricks-sea-can-run-fully-sync")));
                    Assert.Equal("true", Assert.Single(request.Headers.GetValues("x-databricks-require-thrift-native-metadata")));
                    using JsonDocument json = JsonDocument.Parse(
                        request.Content!.ReadAsStringAsync().GetAwaiter().GetResult());
                    string sql = json.RootElement.GetProperty("statement").GetString()!;
                    statements.Add(sql);
                    string operation = request.Headers.GetValues("x-databricks-metadata-operation-type").Single();
                    bool allCatalogs = sql.Contains("IN ALL CATALOGS") || operation == "GetCatalogs";
                    string? requestedCatalog = allCatalogs
                        ? null : Regex.Match(sql, @" IN (?:CATALOG )?`((?:``|[^`])*)`").Groups[1].Value.Replace("``", "`");
                    bool native = mode == 1 || (mode == 2 && operation is "GetCatalogs" or "GetTables") ||
                        (mode == 3 && (operation != "GetColumns" || requestedCatalog == nativeColumnsCatalog));
                    if (!native && !allCatalogs && !s_catalogs.Contains(requestedCatalog))
                    {
                        return Response(JsonSerializer.Serialize(new
                        {
                            statement_id = "stmt-1",
                            status = new
                            {
                                state = "FAILED",
                                sql_state = "42704",
                                error = new { error_code = "CATALOG_NOT_FOUND", message = "Catalog not found" },
                            },
                        }));
                    }
                    string[] catalogs = native || requestedCatalog == null ? s_catalogs : new[] { requestedCatalog };
                    if (!native && operation == "GetCatalogs")
                        catalogs = matchingCatalogs ?? s_catalogs;

                    using RecordBatch batch = CreateBatch(operation, native, catalogs, requestedCatalog, columnType: columnType);
                    int totalRowCount = batch.Length;
                    using MemoryStream raw = new MemoryStream();
                    using (ArrowStreamWriter writer = new ArrowStreamWriter(raw, batch.Schema))
                    {
                        if (!native && operation == "GetColumns" && prependEmptyShowColumn)
                        {
                            using var empty = CreateBatch(operation, false, catalogs, requestedCatalog,
                                columnName: "", columnType: columnType);
                            totalRowCount += empty.Length;
                            writer.WriteRecordBatch(empty);
                        }
                        writer.WriteRecordBatch(batch);
                        writer.WriteEnd();
                    }
                    return Response(JsonSerializer.Serialize(new
                    {
                        statement_id = "stmt-1",
                        status = new { state = "SUCCEEDED" },
                        manifest = new
                        {
                            is_native_metadata_result = native,
                            total_row_count = totalRowCount,
                            schema = new
                            {
                                column_count = batch.ColumnCount,
                                columns = batch.Schema.FieldsList.Select((field, position) => new
                                {
                                    name = field.Name,
                                    position,
                                    type_name = field.DataType.TypeId == ArrowTypeId.String ? "STRING"
                                        : field.DataType.TypeId == ArrowTypeId.Int16 ? "SMALLINT" : "INT",
                                }).ToArray(),
                            },
                        },
                        result = new { attachment = raw.ToArray() },
                    }));
                });
            return new HttpClient(handler.Object);
        }

        private static HttpResponseMessage Response(string body)
            => new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent(body) };

        private static RecordBatch CreateBatch(
            string operation, bool native, string[] catalogs, string? requestedCatalog,
            string columnName = "a", string columnType = "INT")
        {
            Schema schema;
            if (native)
            {
                schema = operation switch
                {
                    "GetCatalogs" => MetadataSchemaFactory.CreateCatalogsSchema(),
                    "GetSchemas" => MetadataSchemaFactory.CreateSchemasSchema(),
                    "GetTables" => MetadataSchemaFactory.CreateTablesSchema(),
                    _ => new Schema(MetadataSchemaFactory.CreateColumnMetadataSchema().FieldsList.Take(23), null),
                };
            }
            else
            {
                string[] names = operation switch
                {
                    "GetCatalogs" => new[] { "catalog" },
                    "GetSchemas" => requestedCatalog == null ? new[] { "databaseName", "catalog" } : new[] { "databaseName" },
                    "GetTables" => new[] { "catalogName", "namespace", "tableName", "tableType" },
                    _ => new[] { "catalogName", "namespace", "tableName", "col_name", "columnType", "isNullable" },
                };
                schema = new Schema(names.Select(name => new Field(name, StringType.Default, true)), null);
            }

            IArrowArray[] arrays = schema.FieldsList.Select(field =>
            {
                if (field.DataType.TypeId == ArrowTypeId.String)
                {
                    StringArray.Builder strings = new StringArray.Builder();
                    foreach (string catalog in catalogs)
                    {
                        string? value = field.Name switch
                        {
                            "TABLE_CAT" or "TABLE_CATALOG" or "catalog" or "catalogName" => catalog,
                            "TABLE_SCHEM" or "databaseName" or "namespace" => "default",
                            "TABLE_NAME" or "tableName" => "t1",
                            "TABLE_TYPE" or "tableType" => "TABLE",
                            "COLUMN_NAME" or "col_name" => columnName,
                            "TYPE_NAME" or "columnType" => columnType,
                            "COLUMN_DEF" => "7",
                            "REMARKS" => "server comment",
                            "IS_AUTO_INCREMENT" => "YES",
                            "isNullable" => "true",
                            _ => null,
                        };
                        if (value == null) strings.AppendNull(); else strings.Append(value);
                    }
                    return (IArrowArray)strings.Build();
                }
                int number = field.Name == "NULLABLE" ? 1 : field.Name is "DATA_TYPE" or "COLUMN_SIZE" ? 4 : 0;
                return field.DataType.TypeId switch
                {
                    ArrowTypeId.Int16 => (IArrowArray)new Int16Array.Builder().AppendRange(
                        Enumerable.Repeat((short)number, catalogs.Length)).Build(),
                    ArrowTypeId.Int32 => new Int32Array.Builder().AppendRange(
                        Enumerable.Repeat(number, catalogs.Length)).Build(),
                    _ => throw new InvalidOperationException($"Unexpected metadata type: {field.DataType}"),
                };
            }).ToArray();
            return new RecordBatch(schema, arrays, catalogs.Length);
        }
    }
}
