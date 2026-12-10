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
using Apache.Arrow;
using Apache.Arrow.Types;
using AdbcDrivers.Databricks.StatementExecution;

namespace AdbcDrivers.Databricks
{
    /// <summary>
    /// Parses Databricks SQL type strings (as they appear in manifest <c>type_text</c>)
    /// into native Apache Arrow types.
    ///
    /// <para>
    /// Used by the SEA manifest-schema mapper when
    /// <c>EnableComplexDatatypeSupport=true</c> so the exposed schema reports native
    /// <see cref="ListType"/> / <see cref="MapType"/> / <see cref="StructType"/>
    /// matching the unwrapped batches. The inverse direction — converting native
    /// Arrow complex arrays to JSON strings — is handled by
    /// <see cref="ComplexTypeSerializingStream"/>.
    /// </para>
    ///
    /// <para>
    /// Grammar (per Databricks SQL docs):
    /// <list type="bullet">
    ///   <item><description><c>ARRAY &lt; elementType &gt;</c></description></item>
    ///   <item><description><c>MAP &lt; keyType, valueType &gt;</c></description></item>
    ///   <item><description><c>STRUCT &lt; [fieldName [:] fieldType [NOT NULL] [COLLATE collationName] [COMMENT str] [, ...]] &gt;</c></description></item>
    /// </list>
    /// </para>
    /// </summary>
    internal static class ArrowTypeParser
    {
        /// <summary>
        /// Maps a Databricks SQL type name from the SEA manifest to its Arrow output
        /// type. The behavior for ARRAY / MAP / STRUCT depends on
        /// <paramref name="enableComplexDatatypeSupport"/>:
        /// <list type="bullet">
        ///   <item><description><c>false</c>: <see cref="StringType"/> (paired with
        ///   <see cref="ComplexTypeSerializingStream"/> that serializes the native
        ///   arrays to JSON strings).</description></item>
        ///   <item><description><c>true</c>: native nested Arrow types parsed from
        ///   the manifest's <c>type_text</c> (see <see cref="ParseComplexType"/>).</description></item>
        /// </list>
        /// Other primitives ignore the complex-type flag. GEOMETRY / GEOGRAPHY are
        /// parsed as internal tagged transport structs; the result stream applies the
        /// configured public representation later.
        /// </summary>
        internal static IArrowType MapToArrowType(
            string typeText,
            bool enableComplexDatatypeSupport)
        {
            string baseType = ColumnMetadataHelper.GetBaseTypeName(typeText);
            if (baseType is "ARRAY" or "MAP" or "STRUCT")
            {
                return enableComplexDatatypeSupport
                    ? ParseComplexType(typeText)
                    : StringType.Default;
            }
            return MapPrimitiveType(typeText, baseType);
        }

        /// <summary>
        /// Parses <paramref name="typeText"/> into a native Arrow type. Returns
        /// <see cref="StringType"/> on any parse failure — callers can rely on this,
        /// the method never throws. Exposed for tests; production callers should use
        /// <see cref="MapToArrowType"/> which handles the complex-type option.
        /// </summary>
        internal static IArrowType ParseComplexType(string typeText)
        {
            if (string.IsNullOrWhiteSpace(typeText)) return StringType.Default;
            try { return ParseSqlType(typeText.Trim()); }
            catch (FormatException) { return StringType.Default; }
        }

        /// <summary>
        /// Maps a primitive (non-complex) Databricks SQL type name to its Arrow type.
        /// Used by <see cref="MapToArrowType"/> for top-level columns and by
        /// <see cref="ParseComplexType"/> for primitive leaves inside ARRAY/MAP/STRUCT.
        /// </summary>
        private static IArrowType MapPrimitiveType(string typeText)
            => MapPrimitiveType(typeText, ColumnMetadataHelper.GetBaseTypeName(typeText));

        private static IArrowType MapPrimitiveType(string typeText, string baseType)
        {
            return baseType switch
            {
                "BOOLEAN" => BooleanType.Default,
                "BYTE" or "TINYINT" => Int8Type.Default,
                "SHORT" or "SMALLINT" => Int16Type.Default,
                "INT" or "INTEGER" => Int32Type.Default,
                "LONG" or "BIGINT" => Int64Type.Default,
                "FLOAT" or "REAL" => FloatType.Default,
                "DOUBLE" => DoubleType.Default,
                "DECIMAL" or "NUMERIC" => ParseDecimalType(typeText),
                "STRING" or "VARCHAR" or "CHAR" => StringType.Default,
                "BINARY" or "VARBINARY" => BinaryType.Default,
                "DATE" => Date32Type.Default,
                "TIMESTAMP" or "TIMESTAMP_NTZ" or "TIMESTAMP_LTZ" => TimestampType.Default,
                // INTERVAL is converted to string by IntervalSerializingStream; StringType is the output contract.
                "INTERVAL" => StringType.Default,
                // An untyped NULL column (SQL type VOID, e.g. `SELECT NULL`) is reported as STRING to
                // match Thrift, which returns STRING_TYPE for untyped NULL. The SEA IPC data arrives as
                // an Arrow NullArray; NullColumnSerializingStream converts it to an all-null StringArray
                // so the declared StringType schema and the batch array agree (the output contract).
                "NULL" or "VOID" => StringType.Default,
                "GEOMETRY" or "GEOGRAPHY" => MapGeospatialType(typeText),
                _ => StringType.Default,
            };
        }

        private static IArrowType MapGeospatialType(string typeText)
        {
            if (GeospatialArrowType.TryCreate(typeText, out StructType type))
            {
                return type;
            }
            return StringType.Default;
        }

        private static IArrowType ParseDecimalType(string typeText)
        {
            if (TryParseArrowDecimalPrecisionScale(typeText, out int precision, out int scale))
            {
                return new Decimal128Type(precision, scale);
            }
            return new Decimal128Type(38, 18);
        }

        private static bool TryParseArrowDecimalPrecisionScale(string typeText, out int precision, out int scale)
        {
            const string Prefix = "DECIMAL(";
            int searchFrom = 0;
            while (searchFrom < typeText.Length)
            {
                int idx = typeText.IndexOf(Prefix, searchFrom, StringComparison.OrdinalIgnoreCase);
                if (idx < 0)
                    break;

                int pos = idx + Prefix.Length;
                if (TryReadUnsignedInt(typeText, ref pos, out int p)
                    && pos < typeText.Length
                    && typeText[pos] == ',')
                {
                    pos++;
                    while (pos < typeText.Length && char.IsWhiteSpace(typeText[pos]))
                    {
                        pos++;
                    }
                    if (TryReadUnsignedInt(typeText, ref pos, out int s)
                        && pos < typeText.Length
                        && typeText[pos] == ')')
                    {
                        precision = p;
                        scale = s;
                        return true;
                    }
                }

                searchFrom = idx + 1;
            }

            precision = 0;
            scale = 0;
            return false;
        }

        private static bool TryReadUnsignedInt(string text, ref int pos, out int value)
        {
            int start = pos;
            long acc = 0;
            while (pos < text.Length && text[pos] >= '0' && text[pos] <= '9')
            {
                acc = acc * 10 + (text[pos] - '0');
                if (acc > int.MaxValue)
                {
                    value = 0;
                    return false;
                }
                pos++;
            }

            if (pos == start)
            {
                value = 0;
                return false;
            }

            value = (int)acc;
            return true;
        }

        private static IArrowType ParseSqlType(string s)
        {
            s = s.Trim();
            int lt = s.IndexOf('<');
            if (lt < 0) return MapPrimitiveType(s);
            // The matching '>' must be the last character; reject trailing junk.
            if (!s.EndsWith(">") || FindMatching(s, lt) != s.Length - 1) throw new FormatException();
            string baseName = s.Substring(0, lt).Trim().ToUpperInvariant();
            string inner = s.Substring(lt + 1, s.Length - lt - 2);

            if (baseName == "ARRAY") return new ListType(ParseSqlType(inner));
            if (baseName == "MAP")
            {
                var kv = SplitTopLevel(inner, ',');
                if (kv.Count != 2) throw new FormatException();
                return new MapType(ParseSqlType(kv[0]), ParseSqlType(kv[1]));
            }
            if (baseName == "STRUCT")
            {
                var fields = new List<Field>();
                foreach (string part in SplitTopLevel(inner, ','))
                {
                    string p = part.Trim();
                    // Field syntax: "name:type" or "name type" (colon optional per Databricks grammar).
                    int sep = p.IndexOf(':');
                    if (sep < 0) sep = p.IndexOf(' ');
                    if (sep < 0) throw new FormatException();
                    string name = p.Substring(0, sep).Trim();
                    string typeStr = StripFieldModifiers(p.Substring(sep + 1));
                    fields.Add(new Field(name, ParseSqlType(typeStr), nullable: true));
                }
                return new StructType(fields);
            }
            return StringType.Default;
        }

        /// <summary>
        /// Strips trailing modifiers from a struct field's type portion. Per the
        /// Databricks STRUCT grammar:
        /// <c>fieldName [:] fieldType [NOT NULL] [COLLATE collationName] [COMMENT str]</c>.
        /// Modifiers appear at bracket depth 0 (outside any nested <c>&lt;&gt;</c> / <c>()</c>).
        /// </summary>
        private static string StripFieldModifiers(string s)
        {
            int depth = 0;
            for (int i = 0; i < s.Length; i++)
            {
                char c = s[i];
                if (c == '<' || c == '(') depth++;
                else if (c == '>' || c == ')') depth--;
                else if (depth == 0 && c == ' ')
                {
                    int j = i + 1;
                    while (j < s.Length && s[j] == ' ') j++;
                    if (StartsWithKeyword(s, j, "NOT") ||
                        StartsWithKeyword(s, j, "COLLATE") ||
                        StartsWithKeyword(s, j, "COMMENT"))
                    {
                        return s.Substring(0, i);
                    }
                }
            }
            return s;
        }

        private static bool StartsWithKeyword(string s, int pos, string keyword)
        {
            if (pos + keyword.Length > s.Length) return false;
            if (string.Compare(s, pos, keyword, 0, keyword.Length, StringComparison.OrdinalIgnoreCase) != 0) return false;
            int end = pos + keyword.Length;
            return end == s.Length || char.IsWhiteSpace(s[end]);
        }

        /// <summary>Splits <paramref name="s"/> at occurrences of <paramref name="sep"/> that are at bracket depth 0.</summary>
        private static List<string> SplitTopLevel(string s, char sep)
        {
            var parts = new List<string>();
            int depth = 0, start = 0;
            for (int i = 0; i < s.Length; i++)
            {
                char c = s[i];
                if (c == '<' || c == '(') depth++;
                else if (c == '>' || c == ')') depth--;
                else if (c == sep && depth == 0) { parts.Add(s.Substring(start, i - start)); start = i + 1; }
            }
            parts.Add(s.Substring(start));
            return parts;
        }

        /// <summary>Returns the index of the '>' that matches the '&lt;' at <paramref name="ltPos"/>, or -1 if unbalanced.</summary>
        private static int FindMatching(string s, int ltPos)
        {
            int depth = 0;
            for (int i = ltPos; i < s.Length; i++)
            {
                if (s[i] == '<') depth++;
                else if (s[i] == '>' && --depth == 0) return i;
            }
            return -1;
        }
    }
}
