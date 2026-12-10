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
using AdbcDrivers.HiveServer2.Hive2;
using static AdbcDrivers.HiveServer2.Hive2.HiveServer2Connection;

namespace AdbcDrivers.Databricks.StatementExecution
{
    /// <summary>
    /// Computes column metadata (data type codes, column sizes, decimal digits,
    /// buffer lengths, etc.) from SQL type name strings. Provides defaults for
    /// metadata fields that are not returned directly by the server.
    /// </summary>
    internal static class ColumnMetadataHelper
    {
        private static readonly Dictionary<string, short> s_baseTypeToCodeMap = new(StringComparer.OrdinalIgnoreCase)
        {
            { "BOOLEAN", (short)ColumnTypeId.BOOLEAN },
            { "TINYINT", (short)ColumnTypeId.TINYINT },
            { "SMALLINT", (short)ColumnTypeId.SMALLINT },
            { "INTEGER", (short)ColumnTypeId.INTEGER },
            { "BIGINT", (short)ColumnTypeId.BIGINT },
            { "FLOAT", (short)ColumnTypeId.FLOAT },
            { "REAL", (short)ColumnTypeId.FLOAT },
            { "DOUBLE", (short)ColumnTypeId.DOUBLE },
            { "DECIMAL", (short)ColumnTypeId.DECIMAL },
            { "NUMERIC", (short)ColumnTypeId.NUMERIC },
            { "CHAR", (short)ColumnTypeId.CHAR },
            { "NCHAR", (short)ColumnTypeId.NCHAR },
            { "STRING", (short)ColumnTypeId.VARCHAR },
            { "VARCHAR", (short)ColumnTypeId.VARCHAR },
            { "NVARCHAR", (short)ColumnTypeId.NVARCHAR },
            { "LONGVARCHAR", (short)ColumnTypeId.LONGVARCHAR },
            { "LONGNVARCHAR", (short)ColumnTypeId.LONGNVARCHAR },
            { "BINARY", (short)ColumnTypeId.BINARY },
            { "VARBINARY", (short)ColumnTypeId.VARBINARY },
            { "LONGVARBINARY", (short)ColumnTypeId.LONGVARBINARY },
            { "DATE", (short)ColumnTypeId.DATE },
            { "TIMESTAMP", (short)ColumnTypeId.TIMESTAMP },
            { "ARRAY", (short)ColumnTypeId.ARRAY },
            { "MAP", (short)ColumnTypeId.JAVA_OBJECT },
            { "STRUCT", (short)ColumnTypeId.STRUCT },
            { "NULL", (short)ColumnTypeId.NULL },
            { "VOID", (short)ColumnTypeId.NULL },
            { "INTERVAL", (short)ColumnTypeId.OTHER },
            { "VARIANT", (short)ColumnTypeId.OTHER },
            { "OTHER", (short)ColumnTypeId.OTHER },
        };

        private const int CharColumnSizeDefault = 255;

        private static readonly HashSet<string> s_numericBaseTypes = new(StringComparer.OrdinalIgnoreCase)
        {
            "TINYINT", "SMALLINT", "INTEGER", "BIGINT",
            "FLOAT", "REAL", "DOUBLE", "DECIMAL", "NUMERIC"
        };

        private static readonly HashSet<string> s_charBaseTypes = new(StringComparer.OrdinalIgnoreCase)
        {
            "STRING", "VARCHAR", "CHAR", "NCHAR", "NVARCHAR",
            "LONGVARCHAR", "LONGNVARCHAR"
        };

        internal static short GetDataTypeCode(string typeName)
        {
            string baseName = GetBaseTypeName(typeName);
            if (s_baseTypeToCodeMap.TryGetValue(baseName, out short code))
                return code;
            return (short)ColumnTypeId.OTHER;
        }

        internal static string GetBaseTypeName(string typeName)
        {
            ReadOnlySpan<char> trimmed = typeName.AsSpan().Trim();
            if (trimmed.IsEmpty)
                return string.Empty;

            int tokenEnd = 0;
            while (tokenEnd < trimmed.Length
                && !char.IsWhiteSpace(trimmed[tokenEnd])
                && trimmed[tokenEnd] != '('
                && trimmed[tokenEnd] != '<')
            {
                tokenEnd++;
            }

            ReadOnlySpan<char> token = trimmed.Slice(0, tokenEnd);
            ReadOnlySpan<char> rest = trimmed.Slice(tokenEnd);

            if (rest.IsEmpty)
            {
                return NormalizeSimpleBaseTypeName(token);
            }

            // Parameterized / qualified types matching SqlTypeNameParser rules without regex compilation.
            if (EqualsIgnoreCase(token, "DECIMAL") || EqualsIgnoreCase(token, "DEC") || EqualsIgnoreCase(token, "NUMERIC"))
            {
                if (TryParseDecimalSuffix(rest, out _, out _))
                    return "DECIMAL";
            }
            else if (EqualsIgnoreCase(token, "STRING"))
            {
                if (TryParseCharOrVarcharSuffix(rest, SqlVarcharTypeParser.VarcharColumnSizeDefault, out _))
                    return "STRING";
            }
            else if (EqualsIgnoreCase(token, "VARCHAR")
                || EqualsIgnoreCase(token, "LONGVARCHAR")
                || EqualsIgnoreCase(token, "LONGNVARCHAR")
                || EqualsIgnoreCase(token, "NVARCHAR"))
            {
                if (TryParseCharOrVarcharSuffix(rest, SqlVarcharTypeParser.VarcharColumnSizeDefault, out _))
                    return "VARCHAR";
            }
            else if (EqualsIgnoreCase(token, "CHAR") || EqualsIgnoreCase(token, "NCHAR"))
            {
                if (TryParseCharOrVarcharSuffix(rest, CharColumnSizeDefault, out _))
                    return "CHAR";
            }
            else if (EqualsIgnoreCase(token, "INTERVAL"))
            {
                int pos = 0;
                if (SkipWhitespace(rest, ref pos) > 0 && rest.Slice(pos).IndexOf('\n') < 0)
                    return "INTERVAL";
            }
            else if (EqualsIgnoreCase(token, "ARRAY"))
            {
                if (StartsWithTypeDelimiter(rest))
                    return "ARRAY";
            }
            else if (EqualsIgnoreCase(token, "MAP"))
            {
                if (StartsWithTypeDelimiter(rest))
                    return "MAP";
            }
            else if (EqualsIgnoreCase(token, "STRUCT"))
            {
                if (StartsWithTypeDelimiter(rest))
                    return "STRUCT";
            }

            return StripBaseTypeName(trimmed);
        }

        /// <summary>
        /// Arrow field metadata key that carries the Spark SQL type name for a column,
        /// e.g. <c>"INTERVAL YEAR TO MONTH"</c>, <c>"ARRAY&lt;INT&gt;"</c>, <c>"TIMESTAMP_NTZ"</c>.
        ///
        /// <para>
        /// For Thrift results the Databricks server embeds this key directly inside the
        /// Arrow IPC field metadata. For SEA results we embed it ourselves using
        /// <c>column.TypeText</c> from the manifest, which matches the Thrift server's
        /// values exactly (verified on live warehouse). Downstream stream wrappers
        /// (<see cref="IntervalSerializingStream"/>, <see cref="ComplexTypeSerializingStream"/>)
        /// can rely on it being present regardless of result path.
        /// </para>
        ///
        /// <para>
        /// Mirrors <c>ARROW_METADATA_KEY</c> in the JDBC driver
        /// (<c>DatabricksJdbcConstants.java</c>).
        /// </para>
        /// </summary>
        internal const string ArrowMetadataKey = "Spark:DataType:SqlName";

        internal static int? GetColumnSizeDefault(string typeName)
        {
            string baseName = GetBaseTypeName(typeName);
            switch (baseName)
            {
                case "BOOLEAN":
                case "TINYINT":
                    return 1;
                case "SMALLINT":
                    return 2;
                case "INTEGER":
                case "FLOAT":
                case "REAL":
                case "DATE":
                    return 4;
                case "BIGINT":
                case "DOUBLE":
                case "TIMESTAMP":
                    return 8;
                case "DECIMAL":
                case "NUMERIC":
                    return GetParsedPrecision(typeName) ?? SqlDecimalTypeParser.DecimalPrecisionDefault;
                case "VARCHAR":
                case "LONGVARCHAR":
                case "LONGNVARCHAR":
                case "NVARCHAR":
                    return GetParsedColumnSize(typeName) ?? SqlVarcharTypeParser.VarcharColumnSizeDefault;
                case "STRING":
                    return int.MaxValue;
                case "CHAR":
                case "NCHAR":
                    return GetParsedColumnSize(typeName) ?? 255;
                case "BINARY":
                case "VARBINARY":
                case "LONGVARBINARY":
                    return 0;
                case "NULL":
                case "VOID":
                    return 1;
                case "INTERVAL":
                    return GetIntervalSize(typeName);
                default:
                    return 0;
            }
        }

        internal static int? GetDecimalDigitsDefault(string typeName)
        {
            string baseName = GetBaseTypeName(typeName);
            return baseName switch
            {
                "DECIMAL" or "NUMERIC" => GetParsedScale(typeName) ?? SqlDecimalTypeParser.DecimalScaleDefault,
                "FLOAT" or "REAL" => 7,
                "DOUBLE" => 15,
                "TIMESTAMP" => 6,
                _ => 0
            };
        }

        internal static (long ColumnSize, long DecimalDigits) NormalizePrecisionAndScale(
            string? typeName, long? columnSize, long? decimalDigits)
        {
            if (typeName != null)
            {
                string baseName = GetBaseTypeName(typeName);
                if (baseName is "DECIMAL" or "NUMERIC")
                {
                    columnSize = GetColumnSizeDefault(typeName);
                    decimalDigits = GetDecimalDigitsDefault(typeName);
                }
                else if (s_charBaseTypes.Contains(baseName))
                    columnSize = GetColumnSizeDefault(typeName);
            }
            // Thrift defaults null sizes and digits to zero before type-specific overrides.
            return (columnSize ?? 0, decimalDigits ?? 0);
        }

        internal static int? GetBufferLength(string typeName)
        {
            string baseName = GetBaseTypeName(typeName);
            switch (baseName)
            {
                case "BOOLEAN":
                case "TINYINT":
                    return 1;
                case "SMALLINT":
                    return 2;
                case "INTEGER":
                case "FLOAT":
                case "REAL":
                    return 4;
                case "BIGINT":
                case "DOUBLE":
                case "TIMESTAMP":
                case "DATE":
                    return 8;
                case "DECIMAL":
                case "NUMERIC":
                    int precision = GetParsedPrecision(typeName) ?? SqlDecimalTypeParser.DecimalPrecisionDefault;
                    return ((precision + 8) / 9) * 5 + 1;
                default:
                    return null;
            }
        }

        internal static short? GetNumPrecRadix(string typeName)
        {
            string baseName = GetBaseTypeName(typeName);
            return s_numericBaseTypes.Contains(baseName) ? (short)10 : null;
        }

        internal static int? GetCharOctetLength(string typeName)
        {
            string baseName = GetBaseTypeName(typeName);
            return s_charBaseTypes.Contains(baseName) ? GetColumnSizeDefault(typeName) : null;
        }

        internal static short? GetSqlDatetimeSub(string typeName)
        {
            string baseName = GetBaseTypeName(typeName);
            return baseName switch
            {
                "DATE" => 1,
                "TIMESTAMP" => 3,
                _ => null
            };
        }

        internal static void PopulateTableInfoFromTypeName(
            TableInfo tableInfo,
            string columnName,
            string typeName,
            int ordinalPosition,
            bool isNullable = true,
            string? comment = null,
            string? columnDefault = null,
            bool isAutoIncrement = false)
        {
            tableInfo.ColumnName.Add(columnName);
            tableInfo.TypeName.Add(typeName);
            tableInfo.ColType.Add(GetDataTypeCode(typeName));
            tableInfo.BaseTypeName.Add(GetBaseTypeName(typeName));
            var precisionAndScale = NormalizePrecisionAndScale(
                typeName, GetColumnSizeDefault(typeName), GetDecimalDigitsDefault(typeName));
            tableInfo.Precision.Add(checked((int)precisionAndScale.ColumnSize));
            tableInfo.Scale.Add((short)precisionAndScale.DecimalDigits);
            tableInfo.OrdinalPosition.Add(ordinalPosition);
            tableInfo.Nullable.Add(isNullable ? (short)1 : (short)0);
            tableInfo.IsNullable.Add(isNullable ? "YES" : "NO");
            tableInfo.IsAutoIncrement.Add(isAutoIncrement);
            tableInfo.ColumnDefault.Add(columnDefault ?? "");
        }

        private static int? GetParsedPrecision(string typeName)
        {
            return TryParseDecimal(typeName, out int precision, out _) ? precision : null;
        }

        private static int? GetParsedScale(string typeName)
        {
            return TryParseDecimal(typeName, out _, out int scale) ? scale : null;
        }

        private static int? GetParsedColumnSize(string typeName)
        {
            return TryParseCharOrVarchar(typeName, out _, out int columnSize) ? columnSize : null;
        }

        private static int GetIntervalSize(string typeName)
        {
            string upper = typeName.Trim().ToUpperInvariant();
            if (upper.Contains("YEAR") || upper.Contains("MONTH"))
                return 4;
            if (upper.Contains("DAY") || upper.Contains("HOUR") || upper.Contains("MINUTE") || upper.Contains("SECOND"))
                return 8;
            return 4;
        }

        private static bool TryParseDecimal(string typeName, out int precision, out int scale)
        {
            precision = SqlDecimalTypeParser.DecimalPrecisionDefault;
            scale = SqlDecimalTypeParser.DecimalScaleDefault;

            ReadOnlySpan<char> trimmed = typeName.AsSpan().Trim();
            int tokenEnd = 0;
            while (tokenEnd < trimmed.Length && !char.IsWhiteSpace(trimmed[tokenEnd]) && trimmed[tokenEnd] != '(')
            {
                tokenEnd++;
            }

            ReadOnlySpan<char> token = trimmed.Slice(0, tokenEnd);
            if (!EqualsIgnoreCase(token, "DECIMAL")
                && !EqualsIgnoreCase(token, "DEC")
                && !EqualsIgnoreCase(token, "NUMERIC"))
            {
                return false;
            }

            return TryParseDecimalSuffix(trimmed.Slice(tokenEnd), out precision, out scale);
        }

        private static bool TryParseCharOrVarchar(string typeName, out string baseTypeName, out int columnSize)
        {
            baseTypeName = string.Empty;
            columnSize = 0;

            ReadOnlySpan<char> trimmed = typeName.AsSpan().Trim();
            int tokenEnd = 0;
            while (tokenEnd < trimmed.Length && !char.IsWhiteSpace(trimmed[tokenEnd]) && trimmed[tokenEnd] != '(')
            {
                tokenEnd++;
            }

            ReadOnlySpan<char> token = trimmed.Slice(0, tokenEnd);
            int defaultSize;
            if (EqualsIgnoreCase(token, "CHAR") || EqualsIgnoreCase(token, "NCHAR"))
            {
                baseTypeName = "CHAR";
                defaultSize = CharColumnSizeDefault;
            }
            else if (EqualsIgnoreCase(token, "STRING"))
            {
                baseTypeName = "STRING";
                defaultSize = SqlVarcharTypeParser.VarcharColumnSizeDefault;
            }
            else if (EqualsIgnoreCase(token, "VARCHAR")
                || EqualsIgnoreCase(token, "LONGVARCHAR")
                || EqualsIgnoreCase(token, "LONGNVARCHAR")
                || EqualsIgnoreCase(token, "NVARCHAR"))
            {
                baseTypeName = "VARCHAR";
                defaultSize = SqlVarcharTypeParser.VarcharColumnSizeDefault;
            }
            else
            {
                return false;
            }

            return TryParseCharOrVarcharSuffix(trimmed.Slice(tokenEnd), defaultSize, out columnSize);
        }

        private static string NormalizeSimpleBaseTypeName(ReadOnlySpan<char> token)
        {
            // Fast path returning interned literals for all common Databricks SQL types without allocating.
            switch (token.Length)
            {
                case 3:
                    if (EqualsIgnoreCase(token, "INT")) return "INTEGER";
                    if (EqualsIgnoreCase(token, "DEC")) return "DECIMAL";
                    if (EqualsIgnoreCase(token, "MAP")) return "MAP";
                    if (EqualsIgnoreCase(token, "BIT")) return "BIT";
                    if (EqualsIgnoreCase(token, "REF")) return "REF";
                    break;
                case 4:
                    if (EqualsIgnoreCase(token, "LONG")) return "BIGINT";
                    if (EqualsIgnoreCase(token, "BYTE")) return "TINYINT";
                    if (EqualsIgnoreCase(token, "DATE")) return "DATE";
                    if (EqualsIgnoreCase(token, "CHAR")) return "CHAR";
                    if (EqualsIgnoreCase(token, "VOID")) return "VOID";
                    if (EqualsIgnoreCase(token, "NULL")) return "NULL";
                    if (EqualsIgnoreCase(token, "REAL")) return "REAL";
                    if (EqualsIgnoreCase(token, "TIME")) return "TIME";
                    if (EqualsIgnoreCase(token, "BLOB")) return "BLOB";
                    if (EqualsIgnoreCase(token, "CLOB")) return "CLOB";
                    break;
                case 5:
                    if (EqualsIgnoreCase(token, "FLOAT")) return "FLOAT";
                    if (EqualsIgnoreCase(token, "SHORT")) return "SMALLINT";
                    if (EqualsIgnoreCase(token, "NCHAR")) return "CHAR";
                    if (EqualsIgnoreCase(token, "ARRAY")) return "ARRAY";
                    if (EqualsIgnoreCase(token, "OTHER")) return "OTHER";
                    if (EqualsIgnoreCase(token, "ROWID")) return "ROWID";
                    if (EqualsIgnoreCase(token, "NCLOB")) return "NCLOB";
                    break;
                case 6:
                    if (EqualsIgnoreCase(token, "STRING")) return "STRING";
                    if (EqualsIgnoreCase(token, "BIGINT")) return "BIGINT";
                    if (EqualsIgnoreCase(token, "DOUBLE")) return "DOUBLE";
                    if (EqualsIgnoreCase(token, "BINARY")) return "BINARY";
                    if (EqualsIgnoreCase(token, "STRUCT")) return "STRUCT";
                    if (EqualsIgnoreCase(token, "SQLXML")) return "SQLXML";
                    break;
                case 7:
                    if (EqualsIgnoreCase(token, "BOOLEAN")) return "BOOLEAN";
                    if (EqualsIgnoreCase(token, "INTEGER")) return "INTEGER";
                    if (EqualsIgnoreCase(token, "DECIMAL")) return "DECIMAL";
                    if (EqualsIgnoreCase(token, "NUMERIC")) return "DECIMAL";
                    if (EqualsIgnoreCase(token, "VARCHAR")) return "VARCHAR";
                    if (EqualsIgnoreCase(token, "TINYINT")) return "TINYINT";
                    if (EqualsIgnoreCase(token, "VARIANT")) return "VARIANT";
                    break;
                case 8:
                    if (EqualsIgnoreCase(token, "SMALLINT")) return "SMALLINT";
                    if (EqualsIgnoreCase(token, "NVARCHAR")) return "VARCHAR";
                    if (EqualsIgnoreCase(token, "INTERVAL")) return "INTERVAL";
                    if (EqualsIgnoreCase(token, "GEOMETRY")) return "GEOMETRY";
                    if (EqualsIgnoreCase(token, "DATALINK")) return "DATALINK";
                    if (EqualsIgnoreCase(token, "DISTINCT")) return "DISTINCT";
                    break;
                case 9:
                    if (EqualsIgnoreCase(token, "TIMESTAMP")) return "TIMESTAMP";
                    if (EqualsIgnoreCase(token, "GEOGRAPHY")) return "GEOGRAPHY";
                    break;
                case 11:
                    if (EqualsIgnoreCase(token, "LONGVARCHAR")) return "VARCHAR";
                    break;
                case 12:
                    if (EqualsIgnoreCase(token, "LONGNVARCHAR")) return "VARCHAR";
                    break;
                case 13:
                    if (EqualsIgnoreCase(token, "TIMESTAMP_NTZ") || EqualsIgnoreCase(token, "TIMESTAMP_LTZ"))
                        return "TIMESTAMP";
                    break;
            }

            return token.ToString().ToUpperInvariant();
        }

        private static string StripBaseTypeName(ReadOnlySpan<char> trimmed)
        {
            int cut = trimmed.IndexOf('<');
            if (cut < 0)
            {
                cut = trimmed.IndexOf('(');
            }

            ReadOnlySpan<char> baseSpan = cut >= 0 ? trimmed.Slice(0, cut).TrimEnd() : trimmed;
            return baseSpan.ToString().ToUpperInvariant();
        }

        private static bool TryParseDecimalSuffix(ReadOnlySpan<char> rest, out int precision, out int scale)
        {
            precision = SqlDecimalTypeParser.DecimalPrecisionDefault;
            scale = SqlDecimalTypeParser.DecimalScaleDefault;

            int pos = 0;
            SkipWhitespace(rest, ref pos);
            if (pos == rest.Length)
                return true;

            if (rest[pos] != '(')
                return false;
            pos++;

            SkipWhitespace(rest, ref pos);
            if (!TryReadAsciiDigits(rest, ref pos, 1, 2, out precision))
                return false;

            SkipWhitespace(rest, ref pos);
            if (pos < rest.Length && rest[pos] == ',')
            {
                pos++;
                SkipWhitespace(rest, ref pos);
                if (!TryReadAsciiDigits(rest, ref pos, 1, 2, out scale))
                    return false;
                SkipWhitespace(rest, ref pos);
            }

            if (pos >= rest.Length || rest[pos] != ')')
                return false;
            pos++;

            return pos == rest.Length;
        }

        private static bool TryParseCharOrVarcharSuffix(ReadOnlySpan<char> rest, int defaultSize, out int columnSize)
        {
            columnSize = defaultSize;

            int pos = 0;
            int wsBeforeParen = SkipWhitespace(rest, ref pos);
            bool hadParen = false;
            if (pos < rest.Length && rest[pos] == '(')
            {
                hadParen = true;
                pos++;
                SkipWhitespace(rest, ref pos);
                int digitStart = pos;
                while (pos < rest.Length && rest[pos] >= '0' && rest[pos] <= '9')
                {
                    pos++;
                }

                int digitCount = pos - digitStart;
                if (digitCount < 1 || digitCount > 10)
                    return false;

                if (TryParseNonNegativeInt(rest.Slice(digitStart, digitCount), out int parsedSize))
                {
                    columnSize = parsedSize;
                }

                SkipWhitespace(rest, ref pos);
                if (pos >= rest.Length || rest[pos] != ')')
                    return false;
                pos++;
            }

            if (pos == rest.Length)
                return true;

            // Optional (\s+COLLATE\s+[A-Za-z0-9_]+)
            int wsBeforeCollate = hadParen ? SkipWhitespace(rest, ref pos) : wsBeforeParen;
            if (wsBeforeCollate == 0)
                return false;

            if (rest.Length - pos < 7 || !EqualsIgnoreCase(rest.Slice(pos, 7), "COLLATE"))
                return false;
            pos += 7;

            if (SkipWhitespace(rest, ref pos) == 0)
                return false;

            int collationStart = pos;
            while (pos < rest.Length && IsAsciiWordChar(rest[pos]))
            {
                pos++;
            }

            return pos > collationStart && pos == rest.Length;
        }

        private static int SkipWhitespace(ReadOnlySpan<char> span, ref int pos)
        {
            int start = pos;
            while (pos < span.Length && char.IsWhiteSpace(span[pos]))
            {
                pos++;
            }

            return pos - start;
        }

        private static bool TryReadAsciiDigits(ReadOnlySpan<char> span, ref int pos, int minDigits, int maxDigits, out int value)
        {
            value = 0;
            int start = pos;
            int result = 0;
            while (pos < span.Length && span[pos] >= '0' && span[pos] <= '9')
            {
                result = result * 10 + (span[pos] - '0');
                pos++;
            }

            int count = pos - start;
            if (count < minDigits || count > maxDigits)
                return false;

            value = result;
            return true;
        }

        private static bool TryParseNonNegativeInt(ReadOnlySpan<char> digits, out int value)
        {
            long acc = 0;
            for (int i = 0; i < digits.Length; i++)
            {
                acc = acc * 10 + (digits[i] - '0');
                if (acc > int.MaxValue)
                {
                    value = 0;
                    return false;
                }
            }

            value = (int)acc;
            return true;
        }

        private static bool IsAsciiWordChar(char c)
        {
            return (c >= 'A' && c <= 'Z')
                || (c >= 'a' && c <= 'z')
                || (c >= '0' && c <= '9')
                || c == '_';
        }

        private static bool StartsWithTypeDelimiter(ReadOnlySpan<char> rest)
        {
            int pos = 0;
            SkipWhitespace(rest, ref pos);
            return pos < rest.Length && (rest[pos] == '<' || rest[pos] == '(');
        }

        private static bool EqualsIgnoreCase(ReadOnlySpan<char> span, string literal)
        {
            return span.Equals(literal.AsSpan(), StringComparison.OrdinalIgnoreCase);
        }
    }
}
