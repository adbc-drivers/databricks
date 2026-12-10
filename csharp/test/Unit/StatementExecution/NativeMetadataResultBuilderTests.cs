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
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdbcDrivers.Databricks.StatementExecution;
using AdbcDrivers.HiveServer2;
using AdbcDrivers.HiveServer2.Hive2;
using Apache.Arrow;
using Apache.Arrow.Adbc;
using Apache.Arrow.Types;
using Xunit;

namespace AdbcDrivers.Databricks.Tests.Unit.StatementExecution
{
    public class NativeMetadataResultBuilderTests
    {
        [Theory]
        [InlineData("DECIMAL(10,2)", 0, 0, 10, 2)]
        [InlineData("INT", 10, 0, 10, 0)]
        [InlineData("FLOAT", 7, 7, 7, 7)]
        [InlineData("BINARY", 99, 3, 99, 3)]
        [InlineData("VARCHAR(42)", 99, 3, 42, 3)]
        [InlineData("CHAR(4)", 99, 3, 4, 3)]
        [InlineData("DOUBLE", null, null, 0, 0)]
        [InlineData("DOUBLE", 15, null, 15, 0)]
        [InlineData("DOUBLE", null, 15, 0, 15)]
        [InlineData("DECIMAL(10,2)", null, null, 10, 2)]
        [InlineData("VARCHAR(42)", null, null, 42, 0)]
        public async Task GetColumns_OnlyNormalizesThriftPrecisionAndScale(
            string typeName, int? columnSize, int? decimalDigits, int expectedSize, int expectedScale)
        {
            var target = new Schema(MetadataSchemaFactory.CreateColumnMetadataSchema().FieldsList.Reverse(), null);
            Assert.Equal(24, target.FieldsList.Count);
            var fields = target.FieldsList.Where(field => field.Name != "BASE_TYPE_NAME").Select(field =>
                field.Name == "ORDINAL_POSITION"
                    ? new Field(field.Name, Int64Type.Default, true)
                    : field).ToArray();
            var source = new Schema(fields, null);
            var arrays = new List<IArrowArray>();
            foreach (var field in fields)
            {
                if (field.Name == "ORDINAL_POSITION")
                    arrays.Add(new Int64Array.Builder().Append(0).Build());
                else if (field.Name == "TABLE_CAT")
                    arrays.Add(new StringArray.Builder().AppendNull().Build());
                else if (field.DataType.TypeId == ArrowTypeId.String)
                    arrays.Add(new StringArray.Builder().Append(field.Name == "TYPE_NAME" ? typeName : "value").Build());
                else if (field.DataType.TypeId == ArrowTypeId.Int8)
                    arrays.Add(new Int8Array.Builder().Append(0).Build());
                else if (field.DataType.TypeId == ArrowTypeId.Int16)
                    arrays.Add(new Int16Array.Builder().Append(0).Build());
                else if (field.Name == "BUFFER_LENGTH")
                    arrays.Add(new Int32Array.Builder().AppendNull().Build());
                else
                    arrays.Add(new Int32Array.Builder().Append(field.Name == "COLUMN_SIZE" ? columnSize
                        : field.Name == "DECIMAL_DIGITS" ? decimalDigits : 0).Build());
            }

            using var nativeBatch = new RecordBatch(source, arrays.ToArray(), 1);
            var result = NativeMetadataResultBuilder.Build(
                new MetadataBatches(new List<RecordBatch> { nativeBatch }, true, "main"),
                target, MetadataOperation.GetColumns);
            using var reader = result.Stream!;
            using var batch = await reader.ReadNextRecordBatchAsync();

            Assert.NotNull(batch);
            Assert.Equal(expectedSize, ((Int32Array)batch.Column("COLUMN_SIZE")).GetValue(0));
            Assert.True(batch.Column("BUFFER_LENGTH").IsNull(0));
            Assert.Equal(expectedScale, ((Int32Array)batch.Column("DECIMAL_DIGITS")).GetValue(0));
            Assert.Equal(0, ((Int32Array)batch.Column("ORDINAL_POSITION")).GetValue(0));
            Assert.Equal("main", ((StringArray)batch.Column("TABLE_CAT")).GetString(0));
            Assert.Equal(ColumnMetadataHelper.GetBaseTypeName(typeName), ((StringArray)batch.Column("BASE_TYPE_NAME")).GetString(0));
        }

        [Fact]
        public async Task GetTables_DefaultsEmptyTypeBeforeFilteringAndFillsRequestedCatalog()
        {
            var schema = new Schema(MetadataSchemaFactory.CreateTablesSchema().FieldsList.Reverse(), null);
            var arrays = schema.FieldsList.Select(field => (IArrowArray)(field.Name switch
            {
                "TABLE_CAT" => new StringArray.Builder().AppendNull().Build(),
                "TABLE_TYPE" => new StringArray.Builder().Append("").Build(),
                _ => new StringArray.Builder().Append(field.Name).Build(),
            })).ToArray();
            using var nativeBatch = new RecordBatch(schema, arrays, 1);

            var result = NativeMetadataResultBuilder.Build(
                new MetadataBatches(new List<RecordBatch> { nativeBatch }, true, "main", CatalogFilter.Exact("main")),
                schema, MetadataOperation.GetTables, tableTypes: new[] { "TABLE" });
            using var reader = result.Stream!;
            using var batch = await reader.ReadNextRecordBatchAsync();

            Assert.Equal(1, result.RowCount);
            Assert.Equal("main", ((StringArray)batch!.Column("TABLE_CAT")).GetString(0));
            Assert.Equal("TABLE", ((StringArray)batch.Column("TABLE_TYPE")).GetString(0));
        }

        [Fact]
        public async Task GetSchemas_FillsMissingCatalogByFieldName()
        {
            var schema = new Schema(MetadataSchemaFactory.CreateSchemasSchema().FieldsList.Reverse(), null);
            using var nativeBatch = new RecordBatch(schema, new IArrowArray[]
            {
                new StringArray.Builder().AppendNull().Build(),
                new StringArray.Builder().Append("default").Build(),
            }, 1);
            var response = new MetadataBatches(new List<RecordBatch> { nativeBatch }, true,
                "main", CatalogFilter.Exact("main"));

            var result = NativeMetadataResultBuilder.Build(response, schema, MetadataOperation.GetSchemas);
            using var reader = result.Stream!;
            using var batch = (await reader.ReadNextRecordBatchAsync())!;

            Assert.Equal("main", ((StringArray)batch.Column("TABLE_CATALOG")).GetString(0));
            Assert.Equal("default", ((StringArray)batch.Column("TABLE_SCHEM")).GetString(0));
            var decoded = Assert.Single(MetadataRowReader.Schemas(response));
            Assert.Equal("main", decoded.Catalog);
            Assert.Equal("default", decoded.Schema);
        }

        [Theory]
        [InlineData(null, false)]
        [InlineData(null, true)]
        [InlineData("main", false)]
        [InlineData("main", true)]
        public async Task GetTables_FlatAndDecodedResultsShareCatalogFilteringAndOrdering(
            string? catalog, bool filterTypes)
        {
            var schema = MetadataSchemaFactory.CreateTablesSchema();
            (string? Catalog, string Schema, string Table, string? Type)[] tables =
            {
                ("other", "a", "other_table", "TABLE"),
                (null, "b", "b_a", ""),
                ("main", "a", "a_view", "VIEW"),
                ("main", "a", "a_z", "TABLE"),
                ("main", "a", "a_a", null),
                ("main", "b", "b_z", "TABLE"),
                ("main", "a", "a_b", "TABLE"),
            };
            var arrays = schema.FieldsList.Select(field =>
            {
                var builder = new StringArray.Builder();
                foreach (var table in tables)
                {
                    string? value = field.Name switch
                    {
                        "TABLE_CAT" => table.Catalog,
                        "TABLE_SCHEM" => table.Schema,
                        "TABLE_NAME" => table.Table,
                        "TABLE_TYPE" => table.Type,
                        _ => "server_value",
                    };
                    if (value == null) builder.AppendNull(); else builder.Append(value);
                }
                return (IArrowArray)builder.Build();
            }).ToArray();
            using var nativeBatch = new RecordBatch(schema, arrays, tables.Length);
            string[]? tableTypes = filterTypes ? new[] { "TABLE" } : null;
            var response = new MetadataBatches(new List<RecordBatch> { nativeBatch }, true,
                catalog, CatalogFilter.Exact(catalog));
            var decoded = MetadataRowReader.Tables(response, tableTypes);
            var result = NativeMetadataResultBuilder.Build(
                response, schema, MetadataOperation.GetTables, tableTypes: tableTypes);
            using var reader = result.Stream!;
            using var batch = (await reader.ReadNextRecordBatchAsync())!;
            var names = (StringArray)batch.Column("TABLE_NAME");
            string[] expected = catalog == null
                ? new[] { "b_a", "a_a", "a_b", "a_z", "b_z", "other_table" }
                : new[] { "a_a", "a_b", "a_z", "b_a", "b_z" };
            if (!filterTypes) expected = expected.Concat(new[] { "a_view" }).ToArray();

            Assert.Equal(expected, decoded.Select(row => row.Table));
            Assert.Equal(expected, Enumerable.Range(0, batch.Length).Select(row => names.GetString(row)));
            Assert.All(Enumerable.Range(0, batch.Length), row =>
                Assert.Equal("server_value", ((StringArray)batch.Column("TYPE_CAT")).GetString(row)));
        }

        [Theory]
        [InlineData((int)MetadataOperation.GetSchemas, "%", true, 0)]
        [InlineData((int)MetadataOperation.GetColumns, "compar%", true, 0)]
        [InlineData((int)MetadataOperation.GetColumns, @"comparator\_tests", true, 0)]
        [InlineData((int)MetadataOperation.GetSchemas, "comparator_tests", true, 1)]
        [InlineData((int)MetadataOperation.GetColumns, "COMPARATOR_TESTS", true, 1)]
        [InlineData((int)MetadataOperation.GetSchemas, "compar%", false, 2)]
        public void NativeSchemasAndColumns_FilterLiteralCatalogsOnlyWhenRequested(
            int operationCode, string requestedCatalog, bool requireExactCatalog, int expectedRows)
        {
            var operation = (MetadataOperation)operationCode;
            var target = operation == MetadataOperation.GetSchemas
                ? MetadataSchemaFactory.CreateSchemasSchema()
                : MetadataSchemaFactory.CreateColumnMetadataSchema();
            var fields = operation == MetadataOperation.GetColumns
                ? target.FieldsList.Take(23).ToArray()
                : target.FieldsList.ToArray();
            string catalogField = operation == MetadataOperation.GetSchemas ? "TABLE_CATALOG" : "TABLE_CAT";
            var source = new Schema(fields, null);
            var arrays = fields.Select(field => field.DataType.TypeId switch
            {
                ArrowTypeId.String when field.Name == catalogField =>
                    (IArrowArray)new StringArray.Builder().Append("comparator_tests").Append("comparator-tests").Build(),
                ArrowTypeId.String => new StringArray.Builder().Append(field.Name == "TYPE_NAME" ? "INT" : "value")
                    .Append(field.Name == "TYPE_NAME" ? "INT" : "value").Build(),
                ArrowTypeId.Int8 => new Int8Array.Builder().Append(0).Append(0).Build(),
                ArrowTypeId.Int16 => new Int16Array.Builder().Append(0).Append(0).Build(),
                ArrowTypeId.Int32 => new Int32Array.Builder().Append(0).Append(0).Build(),
                _ => (IArrowArray)new Int64Array.Builder().Append(0).Append(0).Build(),
            }).ToArray();
            using var nativeBatch = new RecordBatch(source, arrays, 2);

            var result = NativeMetadataResultBuilder.Build(
                new MetadataBatches(new List<RecordBatch> { nativeBatch }, true, requestedCatalog,
                    CatalogFilter.Exact(requireExactCatalog ? requestedCatalog : null)),
                target, operation);

            Assert.Equal(expectedRows, result.RowCount);
        }

        [Theory]
        [InlineData((int)MetadataOperation.GetCatalogs)]
        [InlineData((int)MetadataOperation.GetSchemas)]
        [InlineData((int)MetadataOperation.GetPrimaryKeys)]
        [InlineData((int)MetadataOperation.GetCrossReference)]
        public async Task OtherNativeOperations_PreserveTheirSchemas(int operationCode)
        {
            var operation = (MetadataOperation)operationCode;
            var schema = operation switch
            {
                MetadataOperation.GetCatalogs => MetadataSchemaFactory.CreateCatalogsSchema(),
                MetadataOperation.GetSchemas => MetadataSchemaFactory.CreateSchemasSchema(),
                MetadataOperation.GetPrimaryKeys => MetadataSchemaFactory.CreatePrimaryKeysSchema(),
                _ => MetadataSchemaFactory.CreateCrossReferenceSchema(),
            };
            var arrays = schema.FieldsList.Select(field => field.DataType.TypeId switch
            {
                ArrowTypeId.String => (IArrowArray)new StringArray.Builder().Append("value").Build(),
                ArrowTypeId.Int8 => new Int8Array.Builder().Append(1).Build(),
                ArrowTypeId.Int16 => new Int16Array.Builder().Append(1).Build(),
                ArrowTypeId.Int32 => new Int32Array.Builder().Append(1).Build(),
                _ => (IArrowArray)new Int64Array.Builder().Append(1).Build(),
            }).ToArray();
            using var nativeBatch = new RecordBatch(schema, arrays, 1);

            var result = NativeMetadataResultBuilder.Build(
                new MetadataBatches(new List<RecordBatch> { nativeBatch }, true), schema, operation);
            using var reader = result.Stream!;
            using var batch = await reader.ReadNextRecordBatchAsync();

            Assert.Equal(1, result.RowCount);
            Assert.Equal(schema.FieldsList.Count, batch!.ColumnCount);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public void GetColumns_RejectsWrongColumnNameOrType(bool wrongType)
        {
            var target = MetadataSchemaFactory.CreateColumnMetadataSchema();
            var fields = target.FieldsList.Take(23).Select(field =>
                field.Name == "COLUMN_NAME"
                    ? new Field(wrongType ? field.Name : "wrong_name", wrongType ? (IArrowType)Int32Type.Default : field.DataType, true)
                    : field).ToArray();
            var schema = new Schema(fields, null);
            var arrays = fields.Select(field => field.DataType.TypeId switch
            {
                ArrowTypeId.String => (IArrowArray)new StringArray.Builder().Append("value").Build(),
                ArrowTypeId.Int8 => new Int8Array.Builder().Append(0).Build(),
                ArrowTypeId.Int16 => new Int16Array.Builder().Append(0).Build(),
                ArrowTypeId.Int32 => new Int32Array.Builder().Append(0).Build(),
                _ => (IArrowArray)new Int64Array.Builder().Append(0).Build(),
            }).ToArray();
            using var nativeBatch = new RecordBatch(schema, arrays, 1);

            Assert.Throws<DatabricksException>(() => NativeMetadataResultBuilder.Build(
                new MetadataBatches(new List<RecordBatch> { nativeBatch }, true), target, MetadataOperation.GetColumns));
        }

        [Fact]
        public async Task GetColumns_MultiBatchNonAlignedNullsUnicodeAndTypeCacheOverflow_PreservesEveryCell()
        {
            // Non-multiple-of-8 batch lengths exercise bitmap alignment across batches; >64 distinct
            // TYPE_NAME values exercise ColumnTypeCache overflow alongside repeated cache hits.
            Schema target = new Schema(MetadataSchemaFactory.CreateColumnMetadataSchema().FieldsList.Reverse(), null);
            Field[] sourceFields = target.FieldsList.Where(f => f.Name != "BASE_TYPE_NAME").ToArray();
            Schema sourceSchema = new Schema(sourceFields, null);

            string unicodeRemark = new string('A', 2048) + " café naïve 日本語 😀 " + new string('Z', 2048);
            int[] batchLengths = { 3, 5, 7, 13, 60 };
            int totalRows = batchLengths.Sum();

            string?[] expectedTypes = new string?[totalRows];
            string?[] expectedCats = new string?[totalRows];
            string?[] expectedRemarks = new string?[totalRows];
            int?[] rawSizes = new int?[totalRows];
            int?[] rawDigits = new int?[totalRows];
            int?[] rawBufLen = new int?[totalRows];

            for (int r = 0; r < totalRows; r++)
            {
                expectedTypes[r] = r switch
                {
                    0 => null,
                    1 => "",
                    2 => "BYTE",
                    3 => "SHORT",
                    4 => "LONG",
                    5 => "DECIMAL(12,4)",
                    6 => "NUMERIC(7,2)",
                    7 => "VARCHAR(33)",
                    8 => "CHAR(8)",
                    9 => "STRING",
                    10 => "geometry(0)",
                    11 => "DECIMAL",
                    12 => "VARCHAR",
                    _ => r < 80 ? $"STRUCT<f{r}:INT>" : "DECIMAL(12,4)",
                };
                expectedCats[r] = (r % 4 == 0) ? null : "main";
                expectedRemarks[r] = (r % 5 == 0) ? null : (r % 3 == 0 ? "" : $"{unicodeRemark}_{r}");
                rawSizes[r] = (r % 3 == 0) ? null : r + 1;
                rawDigits[r] = (r % 4 == 0) ? null : r % 9;
                rawBufLen[r] = (r % 2 == 0) ? null : r * 2;
            }

            List<RecordBatch> batches = new List<RecordBatch>();
            int offset = 0;
            foreach (int len in batchLengths)
            {
                IArrowArray[] cols = new IArrowArray[sourceFields.Length];
                for (int f = 0; f < sourceFields.Length; f++)
                {
                    Field field = sourceFields[f];
                    if (field.DataType.TypeId == ArrowTypeId.String)
                    {
                        StringArray.Builder sb = new StringArray.Builder();
                        for (int i = 0; i < len; i++)
                        {
                            int g = offset + i;
                            string? val = field.Name switch
                            {
                                "TABLE_CAT" => expectedCats[g],
                                "TYPE_NAME" => expectedTypes[g],
                                "REMARKS" => expectedRemarks[g],
                                "COLUMN_NAME" => $"col_{g}",
                                _ => (g % 7 == 0) ? null : $"{field.Name}_{g}",
                            };
                            if (val == null) sb.AppendNull(); else sb.Append(val);
                        }
                        cols[f] = sb.Build();
                    }
                    else if (field.DataType.TypeId == ArrowTypeId.Int16)
                    {
                        Int16Array.Builder ib = new Int16Array.Builder();
                        for (int i = 0; i < len; i++)
                        {
                            int g = offset + i;
                            if (g % 3 == 0) ib.AppendNull(); else ib.Append((short)(g - 10));
                        }
                        cols[f] = ib.Build();
                    }
                    else
                    {
                        Int32Array.Builder ib = new Int32Array.Builder();
                        for (int i = 0; i < len; i++)
                        {
                            int g = offset + i;
                            int? val = field.Name switch
                            {
                                "COLUMN_SIZE" => rawSizes[g],
                                "DECIMAL_DIGITS" => rawDigits[g],
                                "BUFFER_LENGTH" => rawBufLen[g],
                                "ORDINAL_POSITION" => g + 1,
                                _ => g,
                            };
                            if (val.HasValue) ib.Append(val.Value); else ib.AppendNull();
                        }
                        cols[f] = ib.Build();
                    }
                }
                batches.Add(new RecordBatch(sourceSchema, cols, len));
                offset += len;
            }

            try
            {
                MetadataBatches response = new MetadataBatches(batches, true, "fallback_cat");
                QueryResult result = NativeMetadataResultBuilder.Build(response, target, MetadataOperation.GetColumns);
                using var stream = result.Stream!;
                using RecordBatch output = (await stream.ReadNextRecordBatchAsync())!;

                Assert.Equal(totalRows, result.RowCount);
                Assert.Equal(totalRows, output.Length);

                StringArray outCat = (StringArray)output.Column("TABLE_CAT");
                StringArray outType = (StringArray)output.Column("TYPE_NAME");
                StringArray outBase = (StringArray)output.Column("BASE_TYPE_NAME");
                StringArray outRemarks = (StringArray)output.Column("REMARKS");
                Int32Array outSize = (Int32Array)output.Column("COLUMN_SIZE");
                Int32Array outDigits = (Int32Array)output.Column("DECIMAL_DIGITS");
                Int32Array outBuf = (Int32Array)output.Column("BUFFER_LENGTH");
                Int16Array outSourceType = (Int16Array)output.Column("SOURCE_DATA_TYPE");

                for (int r = 0; r < totalRows; r++)
                {
                    Assert.Equal(expectedCats[r] ?? "fallback_cat", outCat.GetString(r));
                    Assert.Equal(expectedTypes[r], outType.IsNull(r) ? null : outType.GetString(r));
                    string? expectedBase = expectedTypes[r] == null ? null : ColumnMetadataHelper.GetBaseTypeName(expectedTypes[r]!);
                    Assert.Equal(expectedBase, outBase.IsNull(r) ? null : outBase.GetString(r));
                    Assert.Equal(expectedRemarks[r], outRemarks.IsNull(r) ? null : outRemarks.GetString(r));

                    var expectedNorm = ColumnMetadataHelper.NormalizePrecisionAndScale(expectedTypes[r], rawSizes[r], rawDigits[r]);
                    Assert.Equal((int)expectedNorm.ColumnSize, outSize.GetValue(r));
                    Assert.Equal((int)expectedNorm.DecimalDigits, outDigits.GetValue(r));
                    Assert.Equal(rawBufLen[r], outBuf.GetValue(r));
                    Assert.Equal(r % 3 == 0 ? (short?)null : (short)(r - 10), outSourceType.GetValue(r));
                }
            }
            finally
            {
                foreach (RecordBatch batch in batches) batch.Dispose();
            }
        }

        [Fact]
        public async Task GetColumns_SlicedInputBatches_PreserveOffsetAndNulls()
        {
            Schema target = MetadataSchemaFactory.CreateColumnMetadataSchema();
            using RecordBatch fullBatch = BuildNativeColumnsBatch(
                target, 6,
                getString: (name, i) => name == "REMARKS" && i == 3 ? null
                    : name == "TYPE_NAME" ? (i == 2 ? "DECIMAL(9,3)" : "INT")
                    : name == "TABLE_CAT" ? "main"
                    : $"{name}_{i}",
                getInt32: (name, i) => name == "BUFFER_LENGTH" && i == 2 ? null : i + 100,
                getInt16: (_, i) => i == 4 ? null : (short)(i + 10));
            IArrowArray[] slicedArrays = Enumerable.Range(0, fullBatch.ColumnCount)
                .Select(i => ArrowArrayFactory.Slice(fullBatch.Column(i), 2, 3))
                .ToArray();
            using RecordBatch slicedBatch = new RecordBatch(fullBatch.Schema, slicedArrays, 3);

            MetadataBatches response = new MetadataBatches(new List<RecordBatch> { slicedBatch }, true, "main");
            QueryResult result = NativeMetadataResultBuilder.Build(response, target, MetadataOperation.GetColumns);
            using var stream = result.Stream!;
            using RecordBatch output = (await stream.ReadNextRecordBatchAsync())!;

            Assert.Equal(3, output.Length);
            StringArray colNames = (StringArray)output.Column("COLUMN_NAME");
            StringArray remarks = (StringArray)output.Column("REMARKS");
            Int32Array colSize = (Int32Array)output.Column("COLUMN_SIZE");
            Int32Array decDigits = (Int32Array)output.Column("DECIMAL_DIGITS");
            Int32Array bufLen = (Int32Array)output.Column("BUFFER_LENGTH");
            Int16Array srcType = (Int16Array)output.Column("SOURCE_DATA_TYPE");

            Assert.Equal("COLUMN_NAME_2", colNames.GetString(0));
            Assert.Equal("COLUMN_NAME_3", colNames.GetString(1));
            Assert.Equal("COLUMN_NAME_4", colNames.GetString(2));
            Assert.Equal("REMARKS_2", remarks.GetString(0));
            Assert.True(remarks.IsNull(1));
            Assert.Equal("REMARKS_4", remarks.GetString(2));
            Assert.Equal(9, colSize.GetValue(0));
            Assert.Equal(3, decDigits.GetValue(0));
            Assert.Equal(103, colSize.GetValue(1));
            Assert.Equal(103, decDigits.GetValue(1));
            Assert.True(bufLen.IsNull(0));
            Assert.Equal(103, bufLen.GetValue(1));
            Assert.Equal((short)12, srcType.GetValue(0));
            Assert.Equal((short)13, srcType.GetValue(1));
            Assert.True(srcType.IsNull(2));
        }

        [Fact]
        public async Task GetColumns_OutputBuffersAreIndependentOfInputBatchDisposal()
        {
            Schema target = MetadataSchemaFactory.CreateColumnMetadataSchema();
            RecordBatch CreateBatch(string remark) => BuildNativeColumnsBatch(
                target, 1,
                getString: (name, _) => name == "TYPE_NAME" ? "STRING" : name == "REMARKS" ? remark : "val",
                getInt32: (_, _) => 42,
                getInt16: (_, _) => (short)7);

            // (a) Disposing input before consuming output stream must not invalidate output.
            QueryResult result;
            using (RecordBatch input = CreateBatch("persisted remark"))
            {
                result = NativeMetadataResultBuilder.Build(
                    new MetadataBatches(new List<RecordBatch> { input }, true, "main"),
                    target, MetadataOperation.GetColumns);
            }
            using (var stream = result.Stream!)
            using (RecordBatch output = (await stream.ReadNextRecordBatchAsync())!)
            {
                Assert.Equal("persisted remark", ((StringArray)output.Column("REMARKS")).GetString(0));
                Assert.Equal("STRING", ((StringArray)output.Column("BASE_TYPE_NAME")).GetString(0));
                Assert.Equal(42, ((Int32Array)output.Column("ORDINAL_POSITION")).GetValue(0));
            }

            // (b) Disposing output before reading ColumnMetadataResult.Rows must not invalidate input.
            using RecordBatch input2 = CreateBatch("still readable");
            ColumnMetadataResult cmr = new ColumnMetadataResult(
                new[] { new MetadataBatches(new List<RecordBatch> { input2 }, true, "main") });
            QueryResult flat = await FlatColumnsResultBuilder.BuildFlatColumnsResultAsync(cmr, CancellationToken.None);
            using (var stream = flat.Stream!)
            using (RecordBatch output = (await stream.ReadNextRecordBatchAsync())!)
            {
                Assert.Equal("still readable", ((StringArray)output.Column("REMARKS")).GetString(0));
            }
            ColumnRow decoded = Assert.Single(cmr.Rows);
            Assert.Equal("val", decoded.Name);
            Assert.Equal("STRING", decoded.TypeName);
        }

        [Fact]
        public void GetColumns_NarrowingOverflowThrowsOverflowException()
        {
            Schema target = MetadataSchemaFactory.CreateColumnMetadataSchema();
            Field[] sourceFields = target.FieldsList.Where(f => f.Name != "BASE_TYPE_NAME").Select(f =>
                f.Name == "ORDINAL_POSITION" ? new Field(f.Name, Int64Type.Default, true) : f).ToArray();
            Schema sourceSchema = new Schema(sourceFields, null);
            IArrowArray[] arrays = sourceFields.Select(field => field.Name == "ORDINAL_POSITION"
                ? (IArrowArray)new Int64Array.Builder().Append((long)int.MaxValue + 1).Build()
                : field.DataType.TypeId == ArrowTypeId.String
                    ? new StringArray.Builder().Append(field.Name == "TYPE_NAME" ? "INT" : "v").Build()
                    : field.DataType.TypeId == ArrowTypeId.Int16
                        ? new Int16Array.Builder().Append(0).Build()
                        : new Int32Array.Builder().Append(0).Build()).ToArray();
            using RecordBatch batch = new RecordBatch(sourceSchema, arrays, 1);

            Assert.Throws<OverflowException>(() => NativeMetadataResultBuilder.Build(
                new MetadataBatches(new List<RecordBatch> { batch }, true, "main"),
                target, MetadataOperation.GetColumns));
        }

        [Fact]
        public void ColumnMetadataResult_MalformedZeroRowNativeBatch_StillThrowsEagerly()
        {
            Schema badSchema = new Schema(new[] { new Field("ONLY_ONE", StringType.Default, true) }, null);
            using RecordBatch emptyBad = new RecordBatch(badSchema, new IArrowArray[] { new StringArray.Builder().Build() }, 0);

            Assert.Throws<DatabricksException>(() => new ColumnMetadataResult(
                new[] { new MetadataBatches(new List<RecordBatch> { emptyBad }, true, "main") }));
        }

#if NET8_0_OR_GREATER
        [Fact]
        public void ColumnMetadataResult_NativeConstructor_DoesNotDecodeRowsEagerly()
        {
            Schema target = MetadataSchemaFactory.CreateColumnMetadataSchema();
            const int rowCount = 2000;
            using RecordBatch batch = BuildNativeColumnsBatch(
                target, rowCount,
                getString: (name, i) => name == "TYPE_NAME" ? "INT" : $"v_{i}",
                getInt32: (_, i) => i,
                getInt16: (_, _) => (short)0);
            MetadataBatches[] input = { new MetadataBatches(new List<RecordBatch> { batch }, true, "main") };

            // Warm up JIT
            _ = new ColumnMetadataResult(input);

            long before = GC.GetAllocatedBytesForCurrentThread();
            ColumnMetadataResult cmr = new ColumnMetadataResult(input);
            long ctorAllocated = GC.GetAllocatedBytesForCurrentThread() - before;

            Assert.True(cmr.IsNative);
            // Eagerly decoding 2000 ColumnRows allocates >1 MB; lazy construction validates schema only (<64 KB).
            Assert.InRange(ctorAllocated, 0, 64 * 1024);

            // Accessing Rows still decodes every row lazily.
            Assert.Equal(rowCount, cmr.Rows.Count);
        }
#endif

        [Fact]
        public async Task GetColumns_CollidingTypeNameHashes_ResolveIndependently()
        {
            // "VARCHAR(458)" and "CHAR(25942)" both hash to 0x63797476 under 32-bit FNV-1a.
            Schema target = MetadataSchemaFactory.CreateColumnMetadataSchema();
            string[] typeNames = { "VARCHAR(458)", "CHAR(25942)" };
            int[] rawSizes = { 1, 2 };
            int[] rawDigits = { 3, 4 };

            using RecordBatch batch = BuildNativeColumnsBatch(
                target, typeNames.Length,
                getString: (name, i) => name == "TYPE_NAME" ? typeNames[i] : "v",
                getInt32: (name, i) => name == "COLUMN_SIZE" ? rawSizes[i] : name == "DECIMAL_DIGITS" ? rawDigits[i] : 0);

            QueryResult result = NativeMetadataResultBuilder.Build(
                new MetadataBatches(new List<RecordBatch> { batch }, true, "main"),
                target, MetadataOperation.GetColumns);
            using var stream = result.Stream!;
            using RecordBatch output = (await stream.ReadNextRecordBatchAsync())!;

            StringArray outBase = (StringArray)output.Column("BASE_TYPE_NAME");
            Int32Array outSize = (Int32Array)output.Column("COLUMN_SIZE");
            Int32Array outDigits = (Int32Array)output.Column("DECIMAL_DIGITS");

            for (int i = 0; i < typeNames.Length; i++)
            {
                Assert.Equal(ColumnMetadataHelper.GetBaseTypeName(typeNames[i]), outBase.GetString(i));
                var expected = ColumnMetadataHelper.NormalizePrecisionAndScale(typeNames[i], rawSizes[i], rawDigits[i]);
                Assert.Equal((int)expected.ColumnSize, outSize.GetValue(i));
                Assert.Equal((int)expected.DecimalDigits, outDigits.GetValue(i));
            }
        }

        [Fact]
        public async Task GetColumns_NullTypeNameAfterNonNullRows_KeepsEarlierBaseTypesValid()
        {
            Schema target = MetadataSchemaFactory.CreateColumnMetadataSchema();
            string?[] typeNames = { "INT", "INT", null, "STRING" };

            using RecordBatch batch = BuildNativeColumnsBatch(
                target, typeNames.Length,
                getString: (name, i) => name == "TYPE_NAME" ? typeNames[i] : "v",
                getInt32: (name, i) => name == "COLUMN_SIZE" ? i + 10 : name == "DECIMAL_DIGITS" ? i + 1 : 0);

            QueryResult result = NativeMetadataResultBuilder.Build(
                new MetadataBatches(new List<RecordBatch> { batch }, true, "main"),
                target, MetadataOperation.GetColumns);
            using var stream = result.Stream!;
            using RecordBatch output = (await stream.ReadNextRecordBatchAsync())!;

            StringArray outBase = (StringArray)output.Column("BASE_TYPE_NAME");
            Int32Array outSize = (Int32Array)output.Column("COLUMN_SIZE");
            Int32Array outDigits = (Int32Array)output.Column("DECIMAL_DIGITS");

            for (int i = 0; i < typeNames.Length; i++)
            {
                string? expectedBase = typeNames[i] == null ? null : ColumnMetadataHelper.GetBaseTypeName(typeNames[i]!);
                Assert.Equal(expectedBase, outBase.IsNull(i) ? null : outBase.GetString(i));
                var expected = ColumnMetadataHelper.NormalizePrecisionAndScale(typeNames[i], i + 10, i + 1);
                Assert.Equal((int)expected.ColumnSize, outSize.GetValue(i));
                Assert.Equal((int)expected.DecimalDigits, outDigits.GetValue(i));
            }
        }

        private static RecordBatch BuildNativeColumnsBatch(
            Schema target, int rowCount,
            Func<string, int, string?>? getString = null,
            Func<string, int, int?>? getInt32 = null,
            Func<string, int, short?>? getInt16 = null)
        {
            Field[] sourceFields = target.FieldsList.Where(f => f.Name != "BASE_TYPE_NAME").ToArray();
            Schema sourceSchema = new Schema(sourceFields, null);
            IArrowArray[] cols = new IArrowArray[sourceFields.Length];
            for (int f = 0; f < sourceFields.Length; f++)
            {
                Field field = sourceFields[f];
                if (field.DataType.TypeId == ArrowTypeId.String)
                {
                    StringArray.Builder sb = new StringArray.Builder();
                    for (int i = 0; i < rowCount; i++)
                    {
                        string? value = getString != null ? getString(field.Name, i) : "v";
                        if (value == null) sb.AppendNull(); else sb.Append(value);
                    }
                    cols[f] = sb.Build();
                }
                else if (field.DataType.TypeId == ArrowTypeId.Int16)
                {
                    Int16Array.Builder ib = new Int16Array.Builder();
                    for (int i = 0; i < rowCount; i++)
                    {
                        short? value = getInt16 != null ? getInt16(field.Name, i) : (short)0;
                        if (value.HasValue) ib.Append(value.Value); else ib.AppendNull();
                    }
                    cols[f] = ib.Build();
                }
                else
                {
                    Int32Array.Builder i32 = new Int32Array.Builder();
                    for (int i = 0; i < rowCount; i++)
                    {
                        int? value = getInt32 != null ? getInt32(field.Name, i) : 0;
                        if (value.HasValue) i32.Append(value.Value); else i32.AppendNull();
                    }
                    cols[f] = i32.Build();
                }
            }
            return new RecordBatch(sourceSchema, cols, rowCount);
        }

        [Fact]
        public async Task GetColumns_CatalogFilteredNonPrefixRows_PreservesAllIntegerAndStringValues()
        {
            Schema target = MetadataSchemaFactory.CreateColumnMetadataSchema();

            // Kept rows are indices {1, 3, 5} (not a prefix) so any fast path that ignores KeptIndices
            // copies rows {0, 1, 2} and fails assertions on every integer and string column.
            string[] catalogs = { "other", "main", "other", "main", "other", "main" };
            string[] types = { "INT", "INT", "BIGINT", "DECIMAL(12,3)", "STRING", "VARCHAR(40)" };
            int[] dataTypes = { 100, 101, 102, 103, 104, 105 };
            int?[] colSizes = { 10, 11, 12, 0, 14, 0 };
            int?[] bufLens = { 20, null, 22, 23, 24, 25 };
            int?[] decDigits = { 30, 31, 32, 0, 34, 35 };
            int[] numPrec = { 40, 41, 42, 43, 44, 45 };
            int[] nullables = { 0, 1, 0, 1, 0, 1 };
            int[] sqlDataTypes = { 50, 51, 52, 53, 54, 55 };
            int?[] sqlDtSubs = { 60, 61, 62, null, 64, 65 };
            int?[] charOctets = { 70, 71, 72, 73, 74, null };
            int[] ordinals = { 1, 2, 3, 4, 5, 6 };
            short?[] sourceDataTypes = { 80, 81, 82, null, 84, 85 };

            using RecordBatch batch = BuildNativeColumnsBatch(
                target, catalogs.Length,
                getString: (name, i) => name switch
                {
                    "TABLE_CAT" => catalogs[i],
                    "TYPE_NAME" => types[i],
                    "COLUMN_NAME" => $"col_{i}",
                    "REMARKS" => i == 3 ? null : $"remark_{i}",
                    _ => $"{name}_{i}",
                },
                getInt32: (name, i) => name switch
                {
                    "DATA_TYPE" => dataTypes[i],
                    "COLUMN_SIZE" => colSizes[i],
                    "BUFFER_LENGTH" => bufLens[i],
                    "DECIMAL_DIGITS" => decDigits[i],
                    "NUM_PREC_RADIX" => numPrec[i],
                    "NULLABLE" => nullables[i],
                    "SQL_DATA_TYPE" => sqlDataTypes[i],
                    "SQL_DATETIME_SUB" => sqlDtSubs[i],
                    "CHAR_OCTET_LENGTH" => charOctets[i],
                    "ORDINAL_POSITION" => ordinals[i],
                    _ => i,
                },
                getInt16: (_, i) => sourceDataTypes[i]);
            MetadataBatches response = new MetadataBatches(
                new List<RecordBatch> { batch }, true, "main", CatalogFilter.Exact("main"));

            QueryResult result = NativeMetadataResultBuilder.Build(response, target, MetadataOperation.GetColumns);
            using var stream = result.Stream!;
            using RecordBatch output = (await stream.ReadNextRecordBatchAsync())!;

            int[] keptRows = { 1, 3, 5 };
            Assert.Equal(keptRows.Length, result.RowCount);
            Assert.Equal(keptRows.Length, output.Length);

            Int32Array outDataType = (Int32Array)output.Column("DATA_TYPE");
            Int32Array outColSize = (Int32Array)output.Column("COLUMN_SIZE");
            Int32Array outBufLen = (Int32Array)output.Column("BUFFER_LENGTH");
            Int32Array outDecDigits = (Int32Array)output.Column("DECIMAL_DIGITS");
            Int32Array outNumPrec = (Int32Array)output.Column("NUM_PREC_RADIX");
            Int32Array outNullable = (Int32Array)output.Column("NULLABLE");
            Int32Array outSqlDataType = (Int32Array)output.Column("SQL_DATA_TYPE");
            Int32Array outSqlDtSub = (Int32Array)output.Column("SQL_DATETIME_SUB");
            Int32Array outCharOctet = (Int32Array)output.Column("CHAR_OCTET_LENGTH");
            Int32Array outOrdinal = (Int32Array)output.Column("ORDINAL_POSITION");
            Int16Array outSourceType = (Int16Array)output.Column("SOURCE_DATA_TYPE");
            StringArray outColName = (StringArray)output.Column("COLUMN_NAME");
            StringArray outRemarks = (StringArray)output.Column("REMARKS");
            StringArray outBaseType = (StringArray)output.Column("BASE_TYPE_NAME");

            int[] expectedSizes = { 11, 12, 40 };
            int[] expectedDigits = { 31, 3, 35 };
            string[] expectedBases = { "INTEGER", "DECIMAL", "VARCHAR" };

            for (int outRow = 0; outRow < keptRows.Length; outRow++)
            {
                int srcRow = keptRows[outRow];
                Assert.Equal($"col_{srcRow}", outColName.GetString(outRow));
                Assert.Equal(srcRow == 3 ? null : $"remark_{srcRow}", outRemarks.IsNull(outRow) ? null : outRemarks.GetString(outRow));
                Assert.Equal(expectedBases[outRow], outBaseType.GetString(outRow));
                Assert.Equal(dataTypes[srcRow], outDataType.GetValue(outRow));
                Assert.Equal(expectedSizes[outRow], outColSize.GetValue(outRow));
                Assert.Equal(bufLens[srcRow], outBufLen.GetValue(outRow));
                Assert.Equal(expectedDigits[outRow], outDecDigits.GetValue(outRow));
                Assert.Equal(numPrec[srcRow], outNumPrec.GetValue(outRow));
                Assert.Equal(nullables[srcRow], outNullable.GetValue(outRow));
                Assert.Equal(sqlDataTypes[srcRow], outSqlDataType.GetValue(outRow));
                Assert.Equal(sqlDtSubs[srcRow], outSqlDtSub.GetValue(outRow));
                Assert.Equal(charOctets[srcRow], outCharOctet.GetValue(outRow));
                Assert.Equal(ordinals[srcRow], outOrdinal.GetValue(outRow));
                Assert.Equal(sourceDataTypes[srcRow], outSourceType.GetValue(outRow));
            }
        }
    }
}
