/*
 * Copyright (c) 2025 ADBC Drivers Contributors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

using System.Collections.Generic;
using AdbcDrivers.Databricks.StatementExecution;
using AdbcDrivers.HiveServer2.Hive2;
using Apache.Arrow.Types;
using Xunit;
using static AdbcDrivers.HiveServer2.Hive2.HiveServer2Connection;

namespace AdbcDrivers.Databricks.Tests.Unit.StatementExecution
{
    public class ColumnMetadataHelperAndArrowTypeParserTests
    {
        private static readonly Dictionary<string, string> s_databricksAliases = new(System.StringComparer.OrdinalIgnoreCase)
        {
            ["BYTE"] = "TINYINT",
            ["SHORT"] = "SMALLINT",
            ["LONG"] = "BIGINT",
        };

        public static IEnumerable<object[]> AllSqlTypeInputs()
        {
            string[] inputs =
            {
                "",
                "   ",
                "BOOLEAN",
                "boolean",
                "  BOOLEAN  ",
                "TINYINT",
                "BYTE",
                "byte",
                "  byte  ",
                "BYTE(1)",
                "SMALLINT",
                "SHORT",
                "short",
                "SHORT(2)",
                "INT",
                "int",
                "  int  ",
                "INTEGER",
                "iNTeGeR",
                "INT(10)",
                "BIGINT",
                "LONG",
                "long",
                "LONG(8)",
                "FLOAT",
                "REAL",
                "DOUBLE",
                "DECIMAL",
                "decimal",
                "DECIMAL(10)",
                "DECIMAL(10,2)",
                "DECIMAL(38, 6)",
                "  DECIMAL ( 18 , 4 )  ",
                "DECIMAL(100,2)",
                "DECIMAL(10,100)",
                "DECIMAL(abc)",
                "DECIMAL()",
                "DECIMAL(10,)",
                "DECIMAL(10,2) extra",
                "DEC",
                "DEC(15)",
                "DEC(15,3)",
                "DEC(abc)",
                "NUMERIC",
                "NUMERIC(12,4)",
                "NUMERIC(abc)",
                "STRING",
                "string",
                "STRING(100)",
                "STRING COLLATE UTF8_BINARY",
                "string collate unicode_ci_ai",
                "STRING(50) COLLATE UTF8_LCASE",
                "STRING COLLATE",
                "STRING COLLATE bad-name",
                "STRING<foo>",
                "VARCHAR",
                "VARCHAR(255)",
                "VARCHAR ( 100 )",
                "VARCHAR(255) COLLATE UNICODE_CI_AI",
                "VARCHAR(255)COLLATE UTF8_BINARY",
                "VARCHAR(9999999999)",
                "VARCHAR(12345678901)",
                "VARCHAR(abc)",
                "VARCHAR(255) extra",
                "NVARCHAR",
                "NVARCHAR(100)",
                "NVARCHAR(abc)",
                "LONGVARCHAR",
                "LONGVARCHAR(500)",
                "LONGVARCHAR(abc)",
                "LONGNVARCHAR",
                "LONGNVARCHAR(500)",
                "CHAR",
                "CHAR(50)",
                "CHAR(10) COLLATE UTF8_BINARY",
                "CHAR(9999999999)",
                "CHAR(12345678901)",
                "CHAR(abc)",
                "NCHAR",
                "NCHAR(5)",
                "NCHAR(5) COLLATE UTF8_BINARY",
                "NCHAR(abc)",
                "BINARY",
                "VARBINARY",
                "DATE",
                "TIMESTAMP",
                "TIMESTAMP_NTZ",
                "TIMESTAMP_LTZ",
                "TIMESTAMP_NTZ(6)",
                "TIMESTAMP_WITH_TIMEZONE",
                "TIME",
                "TIME_WITH_TIMEZONE",
                "INTERVAL",
                "INTERVAL YEAR",
                "INTERVAL YEAR TO MONTH",
                "INTERVAL DAY TO SECOND",
                "INTERVAL\tHOUR TO MINUTE",
                "INTERVAL\nYEAR",
                "INTERVAL YEAR\nTO MONTH",
                "INTERVAL(1)",
                "INTERVAL_CUSTOM",
                "ARRAY",
                "ARRAY<INT>",
                "ARRAY < ARRAY < STRING > >",
                "ARRAY<>",
                "ARRAY(1)",
                "ARRAY foo",
                "MAP",
                "MAP<STRING,INT>",
                "MAP < STRING , DECIMAL(10,2) >",
                "MAP foo",
                "STRUCT",
                "STRUCT<a:INT,b:STRING>",
                "STRUCT < x: DECIMAL(10,2) NOT NULL >",
                "STRUCT foo",
                "VOID",
                "NULL",
                "VARIANT",
                "BIT",
                "BLOB",
                "CLOB",
                "NCLOB",
                "DATALINK",
                "DISTINCT",
                "OTHER",
                "REF",
                "REF_CURSOR",
                "ROWID",
                "SQLXML",
                "GEOMETRY",
                "GEOMETRY(0)",
                "GEOMETRY(3857)",
                "GEOMETRY(ANY)",
                "GEOGRAPHY(4326)",
                "UNKNOWN_TYPE",
                "CUSTOM_TYPE(1,2)",
            };

            foreach (string input in inputs)
            {
                yield return new object[] { input };
            }
        }

        [Theory]
        [MemberData(nameof(AllSqlTypeInputs))]
        public void GetBaseTypeName_MatchesSqlTypeNameParserExactly(string typeName)
        {
            string upper = typeName.Trim().ToUpperInvariant();
            string expected = s_databricksAliases.TryGetValue(upper, out string? alias)
                ? alias
                : SqlTypeNameParser<SqlTypeNameParserResult>.Parse(typeName).BaseTypeName;

            Assert.Equal(expected, ColumnMetadataHelper.GetBaseTypeName(typeName));
        }

        [Theory]
        [MemberData(nameof(AllSqlTypeInputs))]
        public void GetColumnSizeAndDecimalDigits_MatchSqlTypeNameParserExactly(string typeName)
        {
            string baseName = ColumnMetadataHelper.GetBaseTypeName(typeName);

            if (baseName is "DECIMAL" or "NUMERIC")
            {
                bool parsed = SqlTypeNameParser<SqlDecimalParserResult>.TryParse(typeName, out SqlTypeNameParserResult? result)
                    && result is SqlDecimalParserResult;
                SqlDecimalParserResult? dec = parsed ? (SqlDecimalParserResult)result! : null;
                int expectedPrecision = dec?.Precision ?? SqlDecimalTypeParser.DecimalPrecisionDefault;
                int expectedScale = dec?.Scale ?? SqlDecimalTypeParser.DecimalScaleDefault;

                Assert.Equal(expectedPrecision, ColumnMetadataHelper.GetColumnSizeDefault(typeName));
                Assert.Equal(expectedScale, ColumnMetadataHelper.GetDecimalDigitsDefault(typeName));
            }
            else if (baseName is "VARCHAR" or "CHAR" or "NCHAR" or "NVARCHAR" or "LONGVARCHAR" or "LONGNVARCHAR")
            {
                bool parsed = SqlTypeNameParser<SqlCharVarcharParserResult>.TryParse(typeName, out SqlTypeNameParserResult? result)
                    && result is SqlCharVarcharParserResult;
                SqlCharVarcharParserResult? cv = parsed ? (SqlCharVarcharParserResult)result! : null;
                int defaultSize = baseName is "CHAR" or "NCHAR" ? 255 : SqlVarcharTypeParser.VarcharColumnSizeDefault;
                int expectedSize = cv?.ColumnSize ?? defaultSize;

                Assert.Equal(expectedSize, ColumnMetadataHelper.GetColumnSizeDefault(typeName));
            }
        }

        [Theory]
        [InlineData("DECIMAL(38,2)", 38, 2)]
        [InlineData("DECIMAL(10, 2)", 10, 2)]
        [InlineData("  decimal(5,   0)  ", 5, 0)]
        [InlineData("DECIMAL(38,6)", 38, 6)]
        [InlineData("DECIMAL", 38, 18)]
        [InlineData("DECIMAL(10)", 38, 18)]
        [InlineData("DEC(10,2)", 38, 18)]
        [InlineData("NUMERIC(10,2)", 38, 18)]
        [InlineData("DECIMAL(abc,2)", 38, 18)]
        [InlineData("DECIMAL(99999999999,2)", 38, 18)]
        public void ArrowTypeParser_Decimal_MapsPrecisionAndScale(string typeText, int expectedPrecision, int expectedScale)
        {
            IArrowType arrowType = ArrowTypeParser.MapToArrowType(typeText, enableComplexDatatypeSupport: false);
            Decimal128Type dec = Assert.IsType<Decimal128Type>(arrowType);
            Assert.Equal(expectedPrecision, dec.Precision);
            Assert.Equal(expectedScale, dec.Scale);
        }

        [Theory]
        [InlineData("BOOLEAN", typeof(BooleanType))]
        [InlineData("TINYINT", typeof(Int8Type))]
        [InlineData("BYTE", typeof(Int8Type))]
        [InlineData("SMALLINT", typeof(Int16Type))]
        [InlineData("SHORT", typeof(Int16Type))]
        [InlineData("INT", typeof(Int32Type))]
        [InlineData("INTEGER", typeof(Int32Type))]
        [InlineData("BIGINT", typeof(Int64Type))]
        [InlineData("LONG", typeof(Int64Type))]
        [InlineData("FLOAT", typeof(FloatType))]
        [InlineData("REAL", typeof(FloatType))]
        [InlineData("DOUBLE", typeof(DoubleType))]
        [InlineData("STRING", typeof(StringType))]
        [InlineData("STRING COLLATE UTF8_BINARY", typeof(StringType))]
        [InlineData("VARCHAR(100)", typeof(StringType))]
        [InlineData("CHAR(10)", typeof(StringType))]
        [InlineData("BINARY", typeof(BinaryType))]
        [InlineData("VARBINARY", typeof(BinaryType))]
        [InlineData("DATE", typeof(Date32Type))]
        [InlineData("TIMESTAMP", typeof(TimestampType))]
        [InlineData("TIMESTAMP_NTZ", typeof(TimestampType))]
        [InlineData("TIMESTAMP_LTZ", typeof(TimestampType))]
        [InlineData("INTERVAL YEAR TO MONTH", typeof(StringType))]
        [InlineData("VOID", typeof(StringType))]
        [InlineData("NULL", typeof(StringType))]
        [InlineData("VARIANT", typeof(StringType))]
        [InlineData("ARRAY<INT>", typeof(StringType))]
        [InlineData("MAP<STRING,INT>", typeof(StringType))]
        [InlineData("STRUCT<a:INT>", typeof(StringType))]
        public void ArrowTypeParser_MapToArrowType_ComplexDisabled_ReturnsExpectedType(string typeText, System.Type expectedArrowType)
        {
            IArrowType arrowType = ArrowTypeParser.MapToArrowType(typeText, enableComplexDatatypeSupport: false);
            Assert.IsType(expectedArrowType, arrowType);
        }

        [Theory]
        [InlineData("ARRAY<INT>", typeof(ListType))]
        [InlineData("MAP<STRING,INT>", typeof(MapType))]
        [InlineData("STRUCT<a:INT>", typeof(StructType))]
        public void ArrowTypeParser_MapToArrowType_ComplexEnabled_ReturnsNativeType(string typeText, System.Type expectedArrowType)
        {
            IArrowType arrowType = ArrowTypeParser.MapToArrowType(typeText, enableComplexDatatypeSupport: true);
            Assert.IsType(expectedArrowType, arrowType);
        }

        [Theory]
        [InlineData("BOOLEAN", (short)ColumnTypeId.BOOLEAN)]
        [InlineData("BYTE", (short)ColumnTypeId.TINYINT)]
        [InlineData("SHORT", (short)ColumnTypeId.SMALLINT)]
        [InlineData("INT", (short)ColumnTypeId.INTEGER)]
        [InlineData("LONG", (short)ColumnTypeId.BIGINT)]
        [InlineData("DEC(10,2)", (short)ColumnTypeId.DECIMAL)]
        [InlineData("NUMERIC(10,2)", (short)ColumnTypeId.DECIMAL)]
        [InlineData("STRING COLLATE UTF8_BINARY", (short)ColumnTypeId.VARCHAR)]
        [InlineData("VARCHAR(255) COLLATE UNICODE_CI_AI", (short)ColumnTypeId.VARCHAR)]
        [InlineData("NCHAR(10) COLLATE UTF8_BINARY", (short)ColumnTypeId.CHAR)]
        [InlineData("TIMESTAMP_NTZ", (short)ColumnTypeId.TIMESTAMP)]
        [InlineData("INTERVAL YEAR TO MONTH", (short)ColumnTypeId.OTHER)]
        [InlineData("GEOMETRY(0)", (short)ColumnTypeId.OTHER)]
        public void GetDataTypeCode_MatchesExpected(string typeName, short expectedCode)
        {
            Assert.Equal(expectedCode, ColumnMetadataHelper.GetDataTypeCode(typeName));
        }
    }
}
