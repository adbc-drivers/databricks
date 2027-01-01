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
using System.IO;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Apache.Arrow;
using Apache.Arrow.Adbc.Extensions;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using AdbcDrivers.Databricks.StatementExecution;

namespace AdbcDrivers.Databricks
{
    /// <summary>
    /// Wraps an <see cref="IArrowArrayStream"/> and converts ARRAY, MAP, and STRUCT columns
    /// into STRING columns containing their JSON representation.
    ///
    /// <para>
    /// Applied when <c>EnableComplexDatatypeSupport=false</c> (the default) on both the Thrift
    /// and SEA paths so that both return consistent, correctly-escaped JSON strings for complex
    /// types regardless of what the server emits.
    /// </para>
    ///
    /// <para><strong>Why both schema and data must be converted:</strong>
    /// Arrow streaming is strongly typed: the <see cref="Schema"/> and the arrays inside each
    /// <see cref="RecordBatch"/> must agree on the column type.
    /// <list type="bullet">
    ///   <item><description>
    ///     <strong>SEA path:</strong> the manifest schema already declares complex columns as
    ///     <see cref="StringType"/>, so only the batch data (native <c>ListArray</c> /
    ///     <c>StructArray</c> / etc.) needs converting; the schema is passed through unchanged.
    ///   </description></item>
    ///   <item><description>
    ///     <strong>Thrift path:</strong> the driver requests <c>ComplexTypesAsArrow=true</c>
    ///     from the server, so the inner IPC schema carries native
    ///     <c>ListType</c> / <c>MapType</c> / <c>StructType</c>. Both the schema and the batch
    ///     data must be flattened to <see cref="StringType"/> / <see cref="StringArray"/> to
    ///     keep them in agreement. <see cref="FlattenComplexColumns"/> handles the schema side.
    ///   </description></item>
    /// </list>
    /// </para>
    ///
    /// <para><strong>Column detection:</strong>
    /// Complex columns are identified by the <c>Spark:DataType:SqlName</c> field metadata
    /// (<see cref="ColumnMetadataHelper.ArrowMetadataKey"/>) that
    /// <c>TryGetSchemaFromManifest</c> embeds when building the manifest schema. This is
    /// the same key the Databricks server embeds in Arrow IPC field metadata for Thrift results
    /// (and that the JDBC driver reads as <c>ARROW_METADATA_KEY</c>). Detecting via this
    /// metadata — rather than by inspecting the Arrow field type — is necessary because the
    /// manifest schema already uses <see cref="StringType"/> for complex columns, making
    /// Arrow-type-based detection always return false.
    /// </para>
    /// </summary>
    internal sealed class ComplexTypeSerializingStream : IArrowArrayStream
    {
        private const int MaxDepth = 64;

        // Use the relaxed encoder so complex-type values are serialized as data, not HTML:
        // a double quote becomes \" (not ") and non-ASCII / < > & are emitted verbatim
        // rather than \uXXXX-escaped. The output is still valid JSON; "unsafe" only refers to
        // embedding directly in HTML, which is the consuming application's concern, not ours.
        private static readonly JsonSerializerOptions JsonOptions = new JsonSerializerOptions
        {
            Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
        };

        private readonly IArrowArrayStream _inner;
        private readonly Schema _schema;
        private readonly HashSet<int> _complexColumnIndices;

        public ComplexTypeSerializingStream(IArrowArrayStream inner)
        {
            _inner = inner ?? throw new ArgumentNullException(nameof(inner));
            _complexColumnIndices = DetectComplexColumns(inner.Schema);
            // Flatten complex columns to StringType so the exposed schema matches the
            // string-serialized batches this stream produces. For SEA the inner schema
            // already has StringType for complex columns (manifest-driven), so this is a
            // no-op. For Thrift with ComplexTypesAsArrow=true, the inner IPC schema has
            // native ListType/MapType/StructType — we must report StringType to keep
            // schema and batch types consistent.
            _schema = FlattenComplexColumns(inner.Schema, _complexColumnIndices);
        }

        private static Schema FlattenComplexColumns(Schema schema, HashSet<int> complexIndices)
        {
            if (complexIndices.Count == 0) return schema;
            List<Field> fields = new List<Field>(schema.FieldsList.Count);
            for (int i = 0; i < schema.FieldsList.Count; i++)
            {
                Field f = schema.FieldsList[i];
                IArrowType arrowType = complexIndices.Contains(i) ? StringType.Default : f.DataType;
                fields.Add(new Field(f.Name, arrowType, f.IsNullable, f.Metadata));
            }
            return new Schema(fields, schema.Metadata);
        }

        public Schema Schema => _schema;

        public async ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default)
        {
            RecordBatch? batch = await _inner.ReadNextRecordBatchAsync(cancellationToken).ConfigureAwait(false);
            if (batch == null)
                return null;

            if (_complexColumnIndices.Count == 0)
                return batch;

            return ConvertComplexColumns(batch);
        }

        public void Dispose() => _inner.Dispose();

        private RecordBatch ConvertComplexColumns(RecordBatch batch)
        {
            IArrowArray[] arrays = new IArrowArray[batch.ColumnCount];
            for (int i = 0; i < batch.ColumnCount; i++)
            {
                arrays[i] = _complexColumnIndices.Contains(i) ? SerializeToStringArray(batch.Column(i)) : batch.Column(i);
            }
            return new ConvertedRecordBatch(_schema, arrays, batch);
        }

        private static StringArray SerializeToStringArray(IArrowArray array)
        {
            StringArray.Builder builder = new StringArray.Builder();
            Action<Utf8JsonWriter, int> writeValue = CreateValueWriter(array);
            using MemoryStream buffer = new MemoryStream();
            using Utf8JsonWriter writer = new Utf8JsonWriter(buffer, new JsonWriterOptions
            {
                Encoder = JsonOptions.Encoder,
                MaxDepth = MaxDepth,
            });
            for (int i = 0; i < array.Length; i++)
            {
                if (array.IsNull(i))
                    builder.AppendNull();
                else
                {
                    buffer.SetLength(0);
                    writer.Reset(buffer);
                    writeValue(writer, i);
                    writer.Flush();
                    builder.Append(new ReadOnlySpan<byte>(buffer.GetBuffer(), 0, checked((int)buffer.Length)));
                }
            }
            return builder.Build();
        }

        private static Action<Utf8JsonWriter, int> CreateValueWriter(IArrowArray array)
        {
            Action<Utf8JsonWriter, int> writeValue = array switch
            {
                ListArray list => CreateListWriter(list),
                StructArray structure => CreateStructWriter(structure),
                BooleanArray values => (writer, index) => writer.WriteBooleanValue(values.GetValue(index)!.Value),
                Int8Array values => (writer, index) => writer.WriteNumberValue(values.GetValue(index)!.Value),
                Int16Array values => (writer, index) => writer.WriteNumberValue(values.GetValue(index)!.Value),
                Int32Array values => (writer, index) => writer.WriteNumberValue(values.GetValue(index)!.Value),
                Int64Array values => (writer, index) => writer.WriteNumberValue(values.GetValue(index)!.Value),
                UInt8Array values => (writer, index) => writer.WriteNumberValue(values.GetValue(index)!.Value),
                UInt16Array values => (writer, index) => writer.WriteNumberValue(values.GetValue(index)!.Value),
                UInt32Array values => (writer, index) => writer.WriteNumberValue(values.GetValue(index)!.Value),
                UInt64Array values => (writer, index) => writer.WriteNumberValue(values.GetValue(index)!.Value),
                FloatArray values => (writer, index) => writer.WriteNumberValue(values.GetValue(index)!.Value),
                DoubleArray values => (writer, index) => writer.WriteNumberValue(values.GetValue(index)!.Value),
                StringArray values => (writer, index) => writer.WriteStringValue(values.GetString(index)),
                BinaryArray values => (writer, index) => writer.WriteBase64StringValue(values.GetBytes(index)),
                Decimal128Array values => (writer, index) => writer.WriteRawValue(values.GetString(index)!),
                Decimal256Array values => (writer, index) => writer.WriteRawValue(values.GetString(index)!),
                Date32Array values => (writer, index) => writer.WriteStringValue(values.GetDateTime(index)?.ToString("yyyy-MM-dd")),
                _ => (writer, index) => JsonSerializer.Serialize(writer, ToObject(array, index), JsonOptions),
            };
            return (writer, index) =>
            {
                ValidateDepth(writer);
                if (array.IsNull(index))
                    writer.WriteNullValue();
                else
                    writeValue(writer, index);
            };
        }

        private static Action<Utf8JsonWriter, int> CreateListWriter(ListArray array)
        {
            if (array.Values is StructArray entries && IsMapStruct(entries))
                return CreateMapWriter(array, entries);

            Action<Utf8JsonWriter, int> writeElement = CreateValueWriter(array.Values);
            return (writer, index) =>
            {
                writer.WriteStartArray();
                int end = array.ValueOffsets[index + 1];
                for (int element = array.ValueOffsets[index]; element < end; element++)
                    writeElement(writer, element);
                writer.WriteEndArray();
            };
        }

        private static Action<Utf8JsonWriter, int> CreateMapWriter(ListArray array, StructArray entries)
        {
            IArrowArray keys = entries.Fields[0];
            Action<Utf8JsonWriter, int> writeElement = CreateValueWriter(entries.Fields[1]);
            List<KeyValuePair<string, int>> sorted = new List<KeyValuePair<string, int>>();
            Comparer<KeyValuePair<string, int>> comparer = Comparer<KeyValuePair<string, int>>.Create((left, right) =>
            {
                int comparison = Comparer<string>.Default.Compare(left.Key, right.Key);
                return comparison != 0 ? comparison : left.Value.CompareTo(right.Value);
            });
            return (writer, index) =>
            {
                sorted.Clear();
                int end = array.ValueOffsets[index + 1];
                for (int element = array.ValueOffsets[index]; element < end; element++)
                    sorted.Add(new KeyValuePair<string, int>(ToObject(keys, element)?.ToString() ?? "null", element));
                sorted.Sort(comparer);

                writer.WriteStartObject();
                for (int element = 0; element < sorted.Count; element++)
                {
                    string key = sorted[element].Key;
                    while (element + 1 < sorted.Count && Comparer<string>.Default.Compare(key, sorted[element + 1].Key) == 0)
                        element++;
                    writer.WritePropertyName(key);
                    writeElement(writer, sorted[element].Value);
                }
                writer.WriteEndObject();
            };
        }

        private static Action<Utf8JsonWriter, int> CreateStructWriter(StructArray array)
        {
            StructType type = (StructType)array.Data.DataType;
            Dictionary<string, int> fieldIndices = new Dictionary<string, int>();
            for (int field = 0; field < type.Fields.Count; field++)
                fieldIndices[type.Fields[field].Name] = field;

            List<(JsonEncodedText Name, Action<Utf8JsonWriter, int> Write)> fields =
                new List<(JsonEncodedText, Action<Utf8JsonWriter, int>)>(fieldIndices.Count);
            foreach (KeyValuePair<string, int> field in fieldIndices)
                fields.Add((JsonEncodedText.Encode(field.Key, JsonOptions.Encoder), CreateValueWriter(array.Fields[field.Value])));

            return (writer, index) =>
            {
                writer.WriteStartObject();
                foreach ((JsonEncodedText name, Action<Utf8JsonWriter, int> write) in fields)
                {
                    writer.WritePropertyName(name);
                    write(writer, index);
                }
                writer.WriteEndObject();
            };
        }

        private static void ValidateDepth(Utf8JsonWriter writer)
        {
            if (writer.CurrentDepth >= MaxDepth)
                throw new JsonException($"The object depth exceeds the maximum allowed depth of {MaxDepth}.");
        }

        /// <summary>
        /// Detects complex columns by inspecting the <c>Spark:DataType:SqlName</c> metadata
        /// on each field. This works for all result paths because they all expose the manifest
        /// schema, which carries that metadata and already types complex columns as StringType.
        /// </summary>
        private static HashSet<int> DetectComplexColumns(Schema schema)
        {
            HashSet<int> indices = new HashSet<int>();
            for (int i = 0; i < schema.FieldsList.Count; i++)
            {
                Field field = schema.FieldsList[i];
                if (field.Metadata != null &&
                    field.Metadata.TryGetValue(ColumnMetadataHelper.ArrowMetadataKey, out string? sqlName) &&
                    sqlName != null &&
                    (sqlName.StartsWith("ARRAY", StringComparison.OrdinalIgnoreCase) ||
                     sqlName.StartsWith("MAP", StringComparison.OrdinalIgnoreCase) ||
                     sqlName.StartsWith("STRUCT", StringComparison.OrdinalIgnoreCase)))
                {
                    indices.Add(i);
                }
            }
            return indices;
        }

        // --- JSON serialization helpers ---

        private static object? ToObject(IArrowArray array, int index)
        {
            if (array.IsNull(index))
                return null;

            // Handle complex types with recursive traversal, and types needing specific
            // string formatting. All other primitives delegate to ValueAt().
            return array switch
            {
                ListArray la => ToListOrMap(la, index),
                StructArray sa => ToDict(sa, index),
                // DECIMAL: emit as a bare JSON number (not a quoted string) so the output matches
                // the JDBC driver and is valid JSON. The decimal's string form is written raw so
                // values beyond C# decimal's ~28-digit range (DECIMAL(38, …)) keep full precision.
                Decimal128Array dec => RawNumber(dec.GetString(index)),
                Decimal256Array dec => RawNumber(dec.GetString(index)),
                Date32Array d32 => d32.GetDateTime(index)?.ToString("yyyy-MM-dd"),
                // INTERVAL: native YearMonth/Duration arrays serialize to {} via System.Text.Json
                // (no public properties). Render the same "Y-M" / "D HH:MM:SS.nnnnnnnnn" strings
                // IntervalSerializingStream produces for top-level interval columns.
                YearMonthIntervalArray ym => IntervalSerializingStream.FormatYearMonth(ym.GetValue(index)!.Value.Months),
                DurationArray dur => IntervalSerializingStream.FormatDuration(dur.GetValue(index)!.Value, ((DurationType)dur.Data.DataType).Unit),
                _ => array.ValueAt(index, StructResultType.Object)      // int, long, double, float, bool, string, timestamp, etc.
            };
        }

        /// <summary>
        /// Wraps a numeric string as a raw JSON number node so <see cref="JsonSerializer"/> emits it
        /// unquoted (e.g. <c>1</c>, not <c>"1"</c>) with full precision.
        /// </summary>
        private static JsonNode? RawNumber(string? numericText) =>
            numericText == null ? null : JsonNode.Parse(numericText);

        private static object ToListOrMap(ListArray listArray, int index)
        {
            IArrowArray values = listArray.Values;
            int start = (int)listArray.ValueOffsets[index];
            int end = (int)listArray.ValueOffsets[index + 1];

            // Arrow MAP is stored as List<Struct<key, value>>
            if (values is StructArray structValues && IsMapStruct(structValues))
                return ToMapDict(structValues, start, end);

            List<object?> list = new List<object?>();
            for (int i = start; i < end; i++)
                list.Add(ToObject(values, i));
            return list;
        }

        private static bool IsMapStruct(StructArray structArray)
        {
            StructType type = (StructType)structArray.Data.DataType;
            return type.Fields.Count == 2 &&
                   type.Fields[0].Name == "key" &&
                   type.Fields[1].Name == "value";
        }

        private static SortedDictionary<string, object?> ToMapDict(StructArray entries, int start, int end)
        {
            IArrowArray keyArray = entries.Fields[0];
            IArrowArray valueArray = entries.Fields[1];
            // Use SortedDictionary for deterministic key ordering in the JSON output
            SortedDictionary<string, object?> result = new SortedDictionary<string, object?>();
            for (int i = start; i < end; i++)
            {
                // Convert any key type to its string representation; treat null keys as "null"
                string key = ToObject(keyArray, i)?.ToString() ?? "null";
                result[key] = ToObject(valueArray, i);
            }
            return result;
        }

        private static Dictionary<string, object?> ToDict(StructArray structArray, int index)
        {
            StructType type = (StructType)structArray.Data.DataType;
            Dictionary<string, object?> dict = new Dictionary<string, object?>();
            for (int i = 0; i < type.Fields.Count; i++)
                dict[type.Fields[i].Name] = ToObject(structArray.Fields[i], index);
            return dict;
        }
    }
}
