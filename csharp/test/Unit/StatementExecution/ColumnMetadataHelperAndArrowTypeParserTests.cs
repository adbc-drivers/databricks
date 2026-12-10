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

using System;
using System.Collections.Generic;
using System.Text;
using System.Text.RegularExpressions;
using AdbcDrivers.Databricks.StatementExecution;
using AdbcDrivers.HiveServer2.Hive2;
using Apache.Arrow.Types;
using Xunit;
using static AdbcDrivers.HiveServer2.Hive2.HiveServer2Connection;

namespace AdbcDrivers.Databricks.Tests.Unit.StatementExecution
{
    public class ColumnMetadataHelperAndArrowTypeParserTests
    {
        private static readonly Dictionary<string, string> s_databricksAliases = new(StringComparer.OrdinalIgnoreCase)
        {
            ["BYTE"] = "TINYINT",
            ["SHORT"] = "SMALLINT",
            ["LONG"] = "BIGINT",
        };

        private static readonly Dictionary<string, short> s_oracleBaseTypeToCode = new(StringComparer.OrdinalIgnoreCase)
        {
            ["BOOLEAN"] = (short)ColumnTypeId.BOOLEAN,
            ["TINYINT"] = (short)ColumnTypeId.TINYINT,
            ["SMALLINT"] = (short)ColumnTypeId.SMALLINT,
            ["INTEGER"] = (short)ColumnTypeId.INTEGER,
            ["BIGINT"] = (short)ColumnTypeId.BIGINT,
            ["FLOAT"] = (short)ColumnTypeId.FLOAT,
            ["REAL"] = (short)ColumnTypeId.FLOAT,
            ["DOUBLE"] = (short)ColumnTypeId.DOUBLE,
            ["DECIMAL"] = (short)ColumnTypeId.DECIMAL,
            ["NUMERIC"] = (short)ColumnTypeId.NUMERIC,
            ["CHAR"] = (short)ColumnTypeId.CHAR,
            ["NCHAR"] = (short)ColumnTypeId.NCHAR,
            ["STRING"] = (short)ColumnTypeId.VARCHAR,
            ["VARCHAR"] = (short)ColumnTypeId.VARCHAR,
            ["NVARCHAR"] = (short)ColumnTypeId.NVARCHAR,
            ["LONGVARCHAR"] = (short)ColumnTypeId.LONGVARCHAR,
            ["LONGNVARCHAR"] = (short)ColumnTypeId.LONGNVARCHAR,
            ["BINARY"] = (short)ColumnTypeId.BINARY,
            ["VARBINARY"] = (short)ColumnTypeId.VARBINARY,
            ["LONGVARBINARY"] = (short)ColumnTypeId.LONGVARBINARY,
            ["DATE"] = (short)ColumnTypeId.DATE,
            ["TIMESTAMP"] = (short)ColumnTypeId.TIMESTAMP,
            ["ARRAY"] = (short)ColumnTypeId.ARRAY,
            ["MAP"] = (short)ColumnTypeId.JAVA_OBJECT,
            ["STRUCT"] = (short)ColumnTypeId.STRUCT,
            ["NULL"] = (short)ColumnTypeId.NULL,
            ["VOID"] = (short)ColumnTypeId.NULL,
            ["INTERVAL"] = (short)ColumnTypeId.OTHER,
            ["VARIANT"] = (short)ColumnTypeId.OTHER,
            ["OTHER"] = (short)ColumnTypeId.OTHER,
        };

        private static readonly HashSet<string> s_oracleNumericTypes = new(StringComparer.OrdinalIgnoreCase)
        {
            "TINYINT", "SMALLINT", "INTEGER", "BIGINT",
            "FLOAT", "REAL", "DOUBLE", "DECIMAL", "NUMERIC"
        };

        private static readonly HashSet<string> s_oracleCharTypes = new(StringComparer.OrdinalIgnoreCase)
        {
            "STRING", "VARCHAR", "CHAR", "NCHAR", "NVARCHAR",
            "LONGVARCHAR", "LONGNVARCHAR"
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
                "NVARCHAR(12345678901)",
                "NVARCHAR(abc)",
                "LONGVARCHAR",
                "LONGVARCHAR(500)",
                "LONGVARCHAR(12345678901)",
                "LONGVARCHAR(abc)",
                "LONGNVARCHAR",
                "LONGNVARCHAR(500)",
                "LONGNVARCHAR(12345678901)",
                "CHAR",
                "CHAR(50)",
                "CHAR(10) COLLATE UTF8_BINARY",
                "CHAR(9999999999)",
                "CHAR(12345678901)",
                "CHAR(abc)",
                "NCHAR",
                "NCHAR(5)",
                "NCHAR(5) COLLATE UTF8_BINARY",
                "NCHAR(12345678901)",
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
                "ARRAY(1)<INT>",
                "ARRAY foo",
                "MAP",
                "MAP<STRING,INT>",
                "MAP < STRING , DECIMAL(10,2) >",
                "MAP (a)<b,c>",
                "MAP foo",
                "STRUCT",
                "STRUCT<a:INT,b:STRING>",
                "STRUCT < x: DECIMAL(10,2) NOT NULL >",
                "STRUCT(x) <a:INT>",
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
        public void GetBaseTypeName_MatchesSqlTypeNameParserForAsciiInputs(string typeName)
        {
            string upper = typeName.Trim().ToUpperInvariant();
            string expected = s_databricksAliases.TryGetValue(upper, out string? alias)
                ? alias
                : SqlTypeNameParser<SqlTypeNameParserResult>.Parse(typeName).BaseTypeName;
            Assert.Equal(expected, ColumnMetadataHelper.GetBaseTypeName(typeName));
        }

        [Theory]
        [MemberData(nameof(AllSqlTypeInputs))]
        public void GetColumnSizeAndDecimalDigits_MatchSqlTypeNameParserForAsciiInputs(string typeName)
        {
            string baseName = ColumnMetadataHelper.GetBaseTypeName(typeName);

            if (baseName is "DECIMAL" or "NUMERIC")
            {
                bool parsed = SqlTypeNameParser<SqlDecimalParserResult>.TryParse(typeName, out SqlTypeNameParserResult? result, (int)ColumnTypeId.DECIMAL)
                    && result is SqlDecimalParserResult;
                SqlDecimalParserResult? dec = parsed ? (SqlDecimalParserResult)result! : null;
                int expectedPrecision = dec?.Precision ?? SqlDecimalTypeParser.DecimalPrecisionDefault;
                int expectedScale = dec?.Scale ?? SqlDecimalTypeParser.DecimalScaleDefault;

                Assert.Equal(expectedPrecision, ColumnMetadataHelper.GetColumnSizeDefault(typeName));
                Assert.Equal(expectedScale, ColumnMetadataHelper.GetDecimalDigitsDefault(typeName));
            }
            else if (baseName is "VARCHAR" or "CHAR" or "NCHAR" or "NVARCHAR" or "LONGVARCHAR" or "LONGNVARCHAR")
            {
                int hint = baseName is "CHAR" or "NCHAR" ? (int)ColumnTypeId.CHAR : (int)ColumnTypeId.VARCHAR;
                bool parsed = SqlTypeNameParser<SqlCharVarcharParserResult>.TryParse(typeName, out SqlTypeNameParserResult? result, hint)
                    && result is SqlCharVarcharParserResult;
                SqlCharVarcharParserResult? cv = parsed ? (SqlCharVarcharParserResult)result! : null;
                int defaultSize = baseName is "CHAR" or "NCHAR" ? 255 : SqlVarcharTypeParser.VarcharColumnSizeDefault;
                int expectedSize = cv?.ColumnSize ?? defaultSize;

                Assert.Equal(expectedSize, ColumnMetadataHelper.GetColumnSizeDefault(typeName));
            }
        }

        [Theory]
        [InlineData("NUMERIC(١٠)", "NUMERIC", 10, 0)] // Arabic-Indic digits are not accepted as ASCII parameters
        [InlineData("nvarchar(١)", "NVARCHAR", int.MaxValue, 0)]
        [InlineData("DECIMAL(１,2)", "DECIMAL", 10, 0)] // Fullwidth digit '１' falls back to defaults
        public void ParameterizedTypes_AcceptAsciiDigitsOnly(
            string typeName,
            string expectedBaseType,
            int expectedSize,
            int expectedDigits)
        {
            Assert.Equal(expectedBaseType, ColumnMetadataHelper.GetBaseTypeName(typeName));
            Assert.Equal(expectedSize, ColumnMetadataHelper.GetColumnSizeDefault(typeName));
            Assert.Equal(expectedDigits, ColumnMetadataHelper.GetDecimalDigitsDefault(typeName));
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
        // Precision/scale values overflowing Int32 fall back to Decimal128(38, 18); main threw OverflowException via int.Parse.
        [InlineData("DECIMAL(2147483648,2)", 38, 18)]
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
        public void ArrowTypeParser_MapToArrowType_ComplexDisabled_ReturnsExpectedType(string typeText, Type expectedArrowType)
        {
            IArrowType arrowType = ArrowTypeParser.MapToArrowType(typeText, enableComplexDatatypeSupport: false);
            Assert.IsType(expectedArrowType, arrowType);
        }

        [Theory]
        [InlineData("ARRAY<INT>", typeof(ListType))]
        [InlineData("MAP<STRING,INT>", typeof(MapType))]
        [InlineData("STRUCT<a:INT>", typeof(StructType))]
        public void ArrowTypeParser_MapToArrowType_ComplexEnabled_ReturnsNativeType(string typeText, Type expectedArrowType)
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

        [Fact]
        public void RandomizedAsciiDifferential_AllElevenHelpersMatchSqlTypeNameParser()
        {
            List<string> inputs = GenerateRandomizedAsciiSqlTypes(seed: 20261210, targetCount: 2200);
            Assert.True(inputs.Count >= 2000);

            foreach (string input in inputs)
            {
                string expectedBase = OracleGetBaseTypeName(input);
                string actualBase = ColumnMetadataHelper.GetBaseTypeName(input);
                Assert.True(expectedBase == actualBase, $"GetBaseTypeName mismatch for [{input}]: expected [{expectedBase}] actual [{actualBase}]");

                short expectedCode = OracleGetDataTypeCode(expectedBase);
                Assert.True(expectedCode == ColumnMetadataHelper.GetDataTypeCode(input), $"GetDataTypeCode mismatch for [{input}]");

                int? expectedSize = OracleGetColumnSizeDefault(input, expectedBase);
                Assert.True(expectedSize == ColumnMetadataHelper.GetColumnSizeDefault(input), $"GetColumnSizeDefault mismatch for [{input}]: expected [{expectedSize}] actual [{ColumnMetadataHelper.GetColumnSizeDefault(input)}]");

                int? expectedDigits = OracleGetDecimalDigitsDefault(input, expectedBase);
                Assert.True(expectedDigits == ColumnMetadataHelper.GetDecimalDigitsDefault(input), $"GetDecimalDigitsDefault mismatch for [{input}]");

                (long ColumnSize, long DecimalDigits) expectedNorm = OracleNormalizePrecisionAndScale(input, expectedBase, 7, 3);
                (long ColumnSize, long DecimalDigits) actualNorm = ColumnMetadataHelper.NormalizePrecisionAndScale(input, 7, 3);
                Assert.True(expectedNorm == actualNorm, $"NormalizePrecisionAndScale mismatch for [{input}]");

                int? expectedBuf = OracleGetBufferLength(input, expectedBase);
                Assert.True(expectedBuf == ColumnMetadataHelper.GetBufferLength(input), $"GetBufferLength mismatch for [{input}]");

                short? expectedRadix = s_oracleNumericTypes.Contains(expectedBase) ? (short)10 : null;
                Assert.True(expectedRadix == ColumnMetadataHelper.GetNumPrecRadix(input), $"GetNumPrecRadix mismatch for [{input}]");

                int? expectedOctet = s_oracleCharTypes.Contains(expectedBase) ? expectedSize : null;
                Assert.True(expectedOctet == ColumnMetadataHelper.GetCharOctetLength(input), $"GetCharOctetLength mismatch for [{input}]");

                short? expectedSub = expectedBase switch
                {
                    "DATE" => 1,
                    "TIMESTAMP" => 3,
                    _ => null,
                };
                Assert.True(expectedSub == ColumnMetadataHelper.GetSqlDatetimeSub(input), $"GetSqlDatetimeSub mismatch for [{input}]");

                string expectedArrowOff = DescribeArrowType(OracleMapToArrowType(input, enableComplex: false));
                string actualArrowOff = DescribeArrowType(ArrowTypeParser.MapToArrowType(input, enableComplexDatatypeSupport: false));
                Assert.True(expectedArrowOff == actualArrowOff, $"MapToArrowType(false) mismatch for [{input}]: expected [{expectedArrowOff}] actual [{actualArrowOff}]");

                string expectedArrowOn = DescribeArrowType(OracleMapToArrowType(input, enableComplex: true));
                string actualArrowOn = DescribeArrowType(ArrowTypeParser.MapToArrowType(input, enableComplexDatatypeSupport: true));
                Assert.True(expectedArrowOn == actualArrowOn, $"MapToArrowType(true) mismatch for [{input}]: expected [{expectedArrowOn}] actual [{actualArrowOn}]");
            }
        }

        private static List<string> GenerateRandomizedAsciiSqlTypes(int seed, int targetCount)
        {
            Random rng = new(seed);
            HashSet<string> unique = new(StringComparer.Ordinal);

            string[] simpleTokens =
            {
                "BOOLEAN", "TINYINT", "BYTE", "SMALLINT", "SHORT", "INT", "INTEGER", "BIGINT", "LONG",
                "FLOAT", "REAL", "DOUBLE", "BINARY", "VARBINARY", "DATE", "TIMESTAMP", "TIMESTAMP_NTZ",
                "TIMESTAMP_LTZ", "TIMESTAMP_WITH_TIMEZONE", "TIME", "TIME_WITH_TIMEZONE", "VOID", "NULL",
                "VARIANT", "BIT", "BLOB", "CLOB", "NCLOB", "DATALINK", "DISTINCT", "OTHER", "REF",
                "REF_CURSOR", "ROWID", "SQLXML", "GEOMETRY", "GEOGRAPHY", "UNKNOWN_TYPE", "CUSTOM"
            };
            string[] decimalTokens = { "DECIMAL", "DEC", "NUMERIC" };
            string[] charTokens = { "CHAR", "NCHAR", "STRING", "VARCHAR", "NVARCHAR", "LONGVARCHAR", "LONGNVARCHAR" };
            string[] collations = { "UTF8_BINARY", "UTF8_LCASE", "UNICODE_CI_AI", "bad-name", "" };
            string[] intervalUnits = { "YEAR", "MONTH", "DAY", "HOUR", "MINUTE", "SECOND" };
            string[] wsChoices = { "", " ", "  ", "\t", " \t " };
            string[] leafTypes = { "INT", "BIGINT", "STRING", "DOUBLE", "DECIMAL(10,2)", "DECIMAL(38, 6)", "VARCHAR(50)", "DATE", "TIMESTAMP_NTZ", "GEOMETRY(0)", "GEOGRAPHY(4326)", "BOOLEAN" };

            int attempts = 0;
            while (unique.Count < targetCount && attempts < targetCount * 10)
            {
                attempts++;
                string raw;
                int kind = rng.Next(8);
                switch (kind)
                {
                    case 0: // Simple type with optional mutation
                        raw = simpleTokens[rng.Next(simpleTokens.Length)];
                        if (rng.Next(4) == 0)
                        {
                            raw += rng.Next(3) switch
                            {
                                0 => $"({rng.Next(0, 5000)})",
                                1 => "(ANY)",
                                _ => " extra",
                            };
                        }
                        break;

                    case 1: // Decimal / Dec / Numeric
                    {
                        string tok = decimalTokens[rng.Next(decimalTokens.Length)];
                        int form = rng.Next(6);
                        raw = form switch
                        {
                            0 => tok,
                            1 => $"{tok}{wsChoices[rng.Next(wsChoices.Length)]}({wsChoices[rng.Next(wsChoices.Length)]}{rng.Next(0, 99)}{wsChoices[rng.Next(wsChoices.Length)]})",
                            2 => $"{tok}{wsChoices[rng.Next(wsChoices.Length)]}({wsChoices[rng.Next(wsChoices.Length)]}{rng.Next(0, 99)}{wsChoices[rng.Next(wsChoices.Length)]},{wsChoices[rng.Next(wsChoices.Length)]}{rng.Next(0, 99)}{wsChoices[rng.Next(wsChoices.Length)]})",
                            3 => $"{tok}({rng.Next(100, 999)},{rng.Next(0, 20)})",
                            4 => $"{tok}(abc)",
                            _ => $"{tok}({rng.Next(1, 38)},{rng.Next(0, 10)}) extra",
                        };
                        break;
                    }

                    case 2: // Char / Varchar / String + length + collation
                    {
                        string tok = charTokens[rng.Next(charTokens.Length)];
                        StringBuilder sb = new(tok);
                        if (rng.Next(2) == 0)
                        {
                            string len = rng.Next(6) switch
                            {
                                0 => rng.Next(1, 500).ToString(),
                                1 => "9999999999",
                                2 => "12345678901",
                                3 => "abc",
                                4 => "",
                                _ => rng.Next(1, 99999).ToString(),
                            };
                            sb.Append(wsChoices[rng.Next(wsChoices.Length)]).Append('(')
                              .Append(wsChoices[rng.Next(wsChoices.Length)]).Append(len)
                              .Append(wsChoices[rng.Next(wsChoices.Length)]).Append(')');
                        }
                        if (rng.Next(2) == 0)
                        {
                            string col = collations[rng.Next(collations.Length)];
                            string preWs = rng.Next(4) == 0 ? "" : (rng.Next(2) == 0 ? " " : "\t");
                            sb.Append(preWs).Append("COLLATE ").Append(col);
                        }
                        raw = sb.ToString();
                        break;
                    }

                    case 3: // Interval
                    {
                        string u1 = intervalUnits[rng.Next(intervalUnits.Length)];
                        string u2 = intervalUnits[rng.Next(intervalUnits.Length)];
                        int form = rng.Next(5);
                        raw = form switch
                        {
                            0 => "INTERVAL",
                            1 => $"INTERVAL {u1}",
                            2 => $"INTERVAL {u1} TO {u2}",
                            3 => $"INTERVAL\n{u1}",
                            _ => $"INTERVAL {u1}\nTO {u2}",
                        };
                        break;
                    }

                    case 4: // Nested ARRAY / MAP / STRUCT
                    {
                        string a = leafTypes[rng.Next(leafTypes.Length)];
                        string b = leafTypes[rng.Next(leafTypes.Length)];
                        int form = rng.Next(6);
                        raw = form switch
                        {
                            0 => $"ARRAY{wsChoices[rng.Next(wsChoices.Length)]}<{wsChoices[rng.Next(wsChoices.Length)]}{a}{wsChoices[rng.Next(wsChoices.Length)]}>",
                            1 => $"MAP{wsChoices[rng.Next(wsChoices.Length)]}<{a},{wsChoices[rng.Next(wsChoices.Length)]}{b}>",
                            2 => $"STRUCT<f1:{a}, f2:{b} NOT NULL>",
                            3 => $"ARRAY<STRUCT<x:{a} COLLATE UTF8_BINARY, y:MAP<STRING,{b}>>>",
                            4 => $"ARRAY({rng.Next(1, 5)})<{a}>",
                            _ => $"STRUCT({rng.Next(1, 5)}) <f1:{a}>",
                        };
                        break;
                    }

                    case 5: // Geospatial
                    {
                        string g = rng.Next(2) == 0 ? "GEOMETRY" : "GEOGRAPHY";
                        raw = rng.Next(5) switch
                        {
                            0 => g,
                            1 => $"{g}(0)",
                            2 => $"{g}(4326)",
                            3 => $"{g}(ANY)",
                            _ => $"{g}(foo)",
                        };
                        break;
                    }

                    case 6: // Random mutations on valid types
                    {
                        string baseStr = leafTypes[rng.Next(leafTypes.Length)];
                        raw = rng.Next(4) switch
                        {
                            0 => baseStr + " foo",
                            1 => baseStr + "<x>",
                            2 => baseStr + "()",
                            _ => baseStr.Substring(0, Math.Max(1, baseStr.Length - 1)),
                        };
                        break;
                    }

                    default: // Arbitrary ASCII junk / edge shapes
                        raw = rng.Next(4) switch
                        {
                            0 => $"TYPE_{rng.Next(100)}({rng.Next(10)},{rng.Next(10)})",
                            1 => $"FOO_{rng.Next(100)}<BAR>",
                            2 => "MAP (a)<b,c>",
                            _ => $"DEC({rng.Next(1, 38)}, {rng.Next(0, 9)})",
                        };
                        break;
                }

                // Randomize case and outer whitespace
                StringBuilder mutated = new(raw.Length + 4);
                mutated.Append(wsChoices[rng.Next(wsChoices.Length)]);
                for (int i = 0; i < raw.Length; i++)
                {
                    char c = raw[i];
                    if (c >= 'A' && c <= 'Z' && rng.Next(2) == 0)
                        c = (char)(c + 32);
                    else if (c >= 'a' && c <= 'z' && rng.Next(2) == 0)
                        c = (char)(c - 32);
                    mutated.Append(c);
                }
                mutated.Append(wsChoices[rng.Next(wsChoices.Length)]);
                unique.Add(mutated.ToString());
            }

            return new List<string>(unique);
        }

        // Reference oracle mirroring main's pre-change ColumnMetadataHelper & ArrowTypeParser
        // using SqlTypeNameParser's regex parsers directly.
        private static readonly Regex s_oracleArrowDecimalRegex = new(
            @"DECIMAL\((\d+),\s*(\d+)\)",
            RegexOptions.IgnoreCase);

        private static string OracleGetBaseTypeName(string typeName)
        {
            string upper = typeName.Trim().ToUpperInvariant();
            if (s_databricksAliases.TryGetValue(upper, out string? canonical))
                return canonical;

            // Use the specialized regex parsers directly (exact same regexes as SqlTypeNameParser,
            // avoiding SqlSimpleTypeParser's per-call RegexOptions.Compiled recompilation in the test oracle
            // since SqlSimpleTypeParser only matches bare simple names whose BaseTypeName equals StripBaseTypeName).
            if (SqlCharTypeParser.Default.TryParse(typeName, out SqlCharVarcharParserResult? charRes) && charRes != null)
                return charRes.BaseTypeName;
            if (SqlVarcharTypeParser.Default.TryParse(typeName, out SqlCharVarcharParserResult? varcharRes) && varcharRes != null)
                return varcharRes.BaseTypeName;
            if (SqlDecimalTypeParser.Default.TryParse(typeName, out SqlDecimalParserResult? decRes) && decRes != null)
                return decRes.BaseTypeName;
            if (SqlIntegerTypeParser.Default.TryParse(typeName, out SqlTypeNameParserResult? intRes) && intRes != null)
                return intRes.BaseTypeName;
            if (SqlTimestampTypeParser.Default.TryParse(typeName, out SqlTypeNameParserResult? tsRes) && tsRes != null)
                return tsRes.BaseTypeName;
            if (SqlStructTypeParser.Default.TryParse(typeName, out SqlTypeNameParserResult? structResult) && structResult != null)
                return structResult.BaseTypeName;
            if (SqlArrayTypeParser.Default.TryParse(typeName, out SqlTypeNameParserResult? arrRes) && arrRes != null)
                return arrRes.BaseTypeName;
            if (SqlMapTypeParser.Default.TryParse(typeName, out SqlTypeNameParserResult? mapRes) && mapRes != null)
                return mapRes.BaseTypeName;
            if (SqlIntervalTypeParser.Default.TryParse(typeName, out SqlTypeNameParserResult? ivRes) && ivRes != null)
                return ivRes.BaseTypeName;

            string trimmed = typeName.Trim();
            int cut = trimmed.IndexOf('<');
            if (cut < 0) cut = trimmed.IndexOf('(');
            string baseName = cut >= 0 ? trimmed.Substring(0, cut) : trimmed;
            return baseName.Trim().ToUpperInvariant();
        }

        private static short OracleGetDataTypeCode(string baseName)
        {
            return s_oracleBaseTypeToCode.TryGetValue(baseName, out short code)
                ? code
                : (short)ColumnTypeId.OTHER;
        }

        private static int? OracleGetColumnSizeDefault(string typeName, string baseName)
        {
            switch (baseName)
            {
                case "BOOLEAN":
                case "TINYINT": return 1;
                case "SMALLINT": return 2;
                case "INTEGER":
                case "FLOAT":
                case "REAL":
                case "DATE": return 4;
                case "BIGINT":
                case "DOUBLE":
                case "TIMESTAMP": return 8;
                case "DECIMAL":
                case "NUMERIC":
                    return SqlDecimalTypeParser.Default.TryParse(typeName, out SqlDecimalParserResult? dr) && dr != null
                        ? dr.Precision
                        : SqlDecimalTypeParser.DecimalPrecisionDefault;
                case "VARCHAR":
                case "LONGVARCHAR":
                case "LONGNVARCHAR":
                case "NVARCHAR":
                    return SqlVarcharTypeParser.Default.TryParse(typeName, out SqlCharVarcharParserResult? vr) && vr != null
                        ? vr.ColumnSize
                        : SqlVarcharTypeParser.VarcharColumnSizeDefault;
                case "STRING": return int.MaxValue;
                case "CHAR":
                case "NCHAR":
                    return SqlCharTypeParser.Default.TryParse(typeName, out SqlCharVarcharParserResult? cr) && cr != null
                        ? cr.ColumnSize
                        : 255;
                case "BINARY":
                case "VARBINARY":
                case "LONGVARBINARY": return 0;
                case "NULL":
                case "VOID": return 1;
                case "INTERVAL":
                {
                    string upper = typeName.Trim().ToUpperInvariant();
                    if (upper.Contains("YEAR") || upper.Contains("MONTH")) return 4;
                    if (upper.Contains("DAY") || upper.Contains("HOUR") || upper.Contains("MINUTE") || upper.Contains("SECOND")) return 8;
                    return 4;
                }
                default: return 0;
            }
        }

        private static int? OracleGetDecimalDigitsDefault(string typeName, string baseName)
        {
            return baseName switch
            {
                "DECIMAL" or "NUMERIC" => SqlDecimalTypeParser.Default.TryParse(typeName, out SqlDecimalParserResult? dr) && dr != null
                    ? dr.Scale
                    : SqlDecimalTypeParser.DecimalScaleDefault,
                "FLOAT" or "REAL" => 7,
                "DOUBLE" => 15,
                "TIMESTAMP" => 6,
                _ => 0,
            };
        }

        private static (long, long) OracleNormalizePrecisionAndScale(string typeName, string baseName, long? colSize, long? decDigits)
        {
            if (baseName is "DECIMAL" or "NUMERIC")
            {
                colSize = OracleGetColumnSizeDefault(typeName, baseName);
                decDigits = OracleGetDecimalDigitsDefault(typeName, baseName);
            }
            else if (s_oracleCharTypes.Contains(baseName))
            {
                colSize = OracleGetColumnSizeDefault(typeName, baseName);
            }
            return (colSize ?? 0, decDigits ?? 0);
        }

        private static int? OracleGetBufferLength(string typeName, string baseName)
        {
            switch (baseName)
            {
                case "BOOLEAN":
                case "TINYINT": return 1;
                case "SMALLINT": return 2;
                case "INTEGER":
                case "FLOAT":
                case "REAL": return 4;
                case "BIGINT":
                case "DOUBLE":
                case "TIMESTAMP":
                case "DATE": return 8;
                case "DECIMAL":
                case "NUMERIC":
                    int precision = SqlDecimalTypeParser.Default.TryParse(typeName, out SqlDecimalParserResult? dr) && dr != null
                        ? dr.Precision
                        : SqlDecimalTypeParser.DecimalPrecisionDefault;
                    return ((precision + 8) / 9) * 5 + 1;
                default: return null;
            }
        }

        private static IArrowType OracleMapToArrowType(string typeText, bool enableComplex)
        {
            string baseType = OracleGetBaseTypeName(typeText).ToUpperInvariant();
            if (baseType is "ARRAY" or "MAP" or "STRUCT")
            {
                return enableComplex ? ArrowTypeParser.ParseComplexType(typeText) : StringType.Default;
            }
            return baseType switch
            {
                "BOOLEAN" => BooleanType.Default,
                "BYTE" or "TINYINT" => Int8Type.Default,
                "SHORT" or "SMALLINT" => Int16Type.Default,
                "INT" or "INTEGER" => Int32Type.Default,
                "LONG" or "BIGINT" => Int64Type.Default,
                "FLOAT" or "REAL" => FloatType.Default,
                "DOUBLE" => DoubleType.Default,
                "DECIMAL" or "NUMERIC" => OracleParseArrowDecimal(typeText),
                "STRING" or "VARCHAR" or "CHAR" => StringType.Default,
                "BINARY" or "VARBINARY" => BinaryType.Default,
                "DATE" => Date32Type.Default,
                "TIMESTAMP" or "TIMESTAMP_NTZ" or "TIMESTAMP_LTZ" => TimestampType.Default,
                "INTERVAL" => StringType.Default,
                "NULL" or "VOID" => StringType.Default,
                "GEOMETRY" or "GEOGRAPHY" => GeospatialArrowType.TryCreate(typeText, out StructType st) ? st : StringType.Default,
                _ => StringType.Default,
            };
        }

        private static IArrowType OracleParseArrowDecimal(string typeText)
        {
            Match m = s_oracleArrowDecimalRegex.Match(typeText);
            if (m.Success && int.TryParse(m.Groups[1].Value, out int p) && int.TryParse(m.Groups[2].Value, out int s))
            {
                return new Decimal128Type(p, s);
            }
            return new Decimal128Type(38, 18);
        }

        private static string DescribeArrowType(IArrowType t)
        {
            return t switch
            {
                Decimal128Type d => $"decimal({d.Precision},{d.Scale})",
                ListType l => $"list<{DescribeArrowType(l.ValueDataType)}>",
                MapType m => $"map<{DescribeArrowType(m.KeyField.DataType)},{DescribeArrowType(m.ValueField.DataType)}>",
                StructType s => "struct<" + string.Join(",", System.Linq.Enumerable.Select(s.Fields, f => $"{f.Name}:{DescribeArrowType(f.DataType)}")) + ">",
                _ => t.Name,
            };
        }
    }
}
