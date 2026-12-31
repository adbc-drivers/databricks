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
using System.Buffers;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Apache.Arrow;
using Apache.Arrow.Adbc.Extensions;
using Apache.Arrow.Ipc;
using Apache.Arrow.Memory;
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
        private const int MaxRetainedBufferBytes = 1 * 1024 * 1024;
        // System.Text.Json caps UTF-8 span tokens at 166,666,666 bytes and rents up to 6x input bytes
        // from ArrayPool when escaping; cap direct UTF-8 at 128 KiB so escape scratch stays <= 1 MiB.
        private const int MaxUtf8JsonTokenBytes = 166_666_666;
        internal const int DefaultMaxDirectUtf8Bytes = 128 * 1024;

        // Use the relaxed encoder so complex-type values are serialized as data, not HTML:
        // a double quote becomes \" (not ") and non-ASCII / < > & are emitted verbatim
        // rather than \uXXXX-escaped. The output is still valid JSON; "unsafe" only refers to
        // embedding directly in HTML, which is the consuming application's concern, not ours.
        private static readonly JsonSerializerOptions JsonOptions = new JsonSerializerOptions
        {
            Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
        };

        private static readonly JsonWriterOptions WriterOptions = new JsonWriterOptions
        {
            Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
            MaxDepth = MaxDepth,
        };

        private readonly IArrowArrayStream _inner;
        private readonly MemoryAllocator _allocator;
        private readonly int _maxDirectUtf8Bytes;
        private readonly Schema _schema;
        private readonly HashSet<int> _complexColumnIndices;
        private ArrowUtf8BufferWriter? _utf8Writer;
        private ArrowBuffer.Builder<byte>? _offsetBuilder;
        private ArrowBuffer.Builder<byte>? _validityBuilder;

        public ComplexTypeSerializingStream(IArrowArrayStream inner)
            : this(inner, MemoryAllocator.Default.Value, DefaultMaxDirectUtf8Bytes)
        {
        }

        internal ComplexTypeSerializingStream(
            IArrowArrayStream inner,
            MemoryAllocator allocator,
            int maxDirectUtf8Bytes = DefaultMaxDirectUtf8Bytes)
        {
            _inner = inner ?? throw new ArgumentNullException(nameof(inner));
            _allocator = allocator ?? throw new ArgumentNullException(nameof(allocator));
            _maxDirectUtf8Bytes = Math.Min(Math.Max(0, maxDirectUtf8Bytes), MaxUtf8JsonTokenBytes);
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
            {
                ReleaseScratchBuffers();
                return null;
            }

            if (_complexColumnIndices.Count == 0)
                return batch;

            return ConvertComplexColumns(batch);
        }

        public void Dispose()
        {
            ReleaseScratchBuffers();
            _inner.Dispose();
        }

        internal bool HasRetainedScratchState =>
            _utf8Writer != null || _offsetBuilder != null || _validityBuilder != null;

        internal bool HasRetainedUtf8Writer => _utf8Writer != null;

        private void ReleaseScratchBuffers()
        {
            _utf8Writer = null;
            _offsetBuilder = null;
            _validityBuilder = null;
        }

        private RecordBatch ConvertComplexColumns(RecordBatch batch)
        {
            IArrowArray[] arrays = new IArrowArray[batch.ColumnCount];
            try
            {
                for (int i = 0; i < batch.ColumnCount; i++)
                {
                    arrays[i] = _complexColumnIndices.Contains(i) ? SerializeToStringArray(batch.Column(i)) : batch.Column(i);
                }
                return new RecordBatch(_schema, arrays, batch.Length);
            }
            catch
            {
                for (int i = 0; i < arrays.Length; i++)
                {
                    if (_complexColumnIndices.Contains(i))
                    {
                        arrays[i]?.Dispose();
                    }
                }
                throw;
            }
        }

        private StringArray SerializeToStringArray(IArrowArray array)
        {
            int length = array.Length;
            int offsetByteLength = checked((length + 1) * sizeof(int));
            if (length == 0)
            {
                ArrowBuffer emptyOffsets = new ArrowBuffer.Builder<int>(1).Append(0).Build(_allocator);
                try
                {
                    return new StringArray(0, emptyOffsets, ArrowBuffer.Empty, ArrowBuffer.Empty, 0, 0);
                }
                catch
                {
                    emptyOffsets.Dispose();
                    throw;
                }
            }

            int knownNullCount = array.NullCount;
            if (knownNullCount == length)
            {
                int allNullBitmapByteLength = (length + 7) >> 3;
                int allNullOffsetPaddedLength = checked((offsetByteLength + 63) & ~63);
                int allNullBitmapPaddedLength = checked((allNullBitmapByteLength + 63) & ~63);
                ArrowBuffer allNullOffsets = ArrowBuffer.Empty;
                ArrowBuffer allNullValidity = ArrowBuffer.Empty;
                try
                {
                    allNullOffsets = BuildZeroedBuffer(ref _offsetBuilder, allNullOffsetPaddedLength, _allocator);
                    allNullValidity = BuildZeroedBuffer(ref _validityBuilder, allNullBitmapPaddedLength, _allocator);
                    return new StringArray(length, allNullOffsets, ArrowBuffer.Empty, allNullValidity, length, 0);
                }
                catch
                {
                    allNullValidity.Dispose();
                    allNullOffsets.Dispose();
                    throw;
                }
            }

            Action<Utf8JsonWriter, int> writeValue = CreateValueWriter(array, _maxDirectUtf8Bytes, checkNull: false);

            bool mayHaveNulls = knownNullCount != 0;
            int bitmapByteLength = mayHaveNulls ? ((length + 7) >> 3) : 0;
            int offsetPaddedLength = checked((offsetByteLength + 63) & ~63);
            int bitmapPaddedLength = mayHaveNulls ? checked((bitmapByteLength + 63) & ~63) : 0;

            ArrowUtf8BufferWriter? bufferWriter = null;
            ArrowBuffer.Builder<byte>? offsetBuilder = null;
            ArrowBuffer.Builder<byte>? validityBuilder = null;
            ArrowBuffer offsetsBuffer = ArrowBuffer.Empty;
            ArrowBuffer dataBuffer = ArrowBuffer.Empty;
            ArrowBuffer validityBuffer = ArrowBuffer.Empty;
            try
            {
                // Retained builders are cleared once in finally, so on entry they are already zeroed with Length == 0.
                bufferWriter = _utf8Writer ?? (_utf8Writer = new ArrowUtf8BufferWriter());

                offsetBuilder = _offsetBuilder ?? (_offsetBuilder = new ArrowBuffer.Builder<byte>());
                if (offsetBuilder.Capacity < offsetPaddedLength)
                    offsetBuilder.Reserve(offsetPaddedLength);

                if (mayHaveNulls)
                {
                    validityBuilder = _validityBuilder ?? (_validityBuilder = new ArrowBuffer.Builder<byte>());
                    if (validityBuilder.Capacity < bitmapPaddedLength)
                        validityBuilder.Reserve(bitmapPaddedLength);
                }

                int nullCount = 0;
                using (Utf8JsonWriter writer = new Utf8JsonWriter(bufferWriter, WriterOptions))
                {
                    Span<int> offsets = MemoryMarshal.Cast<byte, int>(offsetBuilder.Span.Slice(0, offsetByteLength));
                    offsets[0] = 0;

                    if (!mayHaveNulls)
                    {
                        for (int i = 0; i < length; i++)
                        {
                            if (i > 0)
                                writer.Reset();
                            writeValue(writer, i);
                            writer.Flush();
                            offsets[i + 1] = bufferWriter.WrittenCount;
                        }
                    }
                    else
                    {
                        Span<byte> validitySpan = validityBuilder!.Span.Slice(0, bitmapByteLength);
                        bool writerUsed = false;
                        for (int i = 0; i < length; i++)
                        {
                            if (array.IsNull(i))
                            {
                                nullCount++;
                                offsets[i + 1] = bufferWriter.WrittenCount;
                            }
                            else
                            {
                                validitySpan[i >> 3] |= (byte)(1 << (i & 7));
                                if (writerUsed)
                                    writer.Reset();
                                else
                                    writerUsed = true;
                                writeValue(writer, i);
                                writer.Flush();
                                offsets[i + 1] = bufferWriter.WrittenCount;
                            }
                        }
                    }
                }

                if (offsetPaddedLength > offsetByteLength)
                    offsetBuilder.Span.Slice(offsetByteLength, offsetPaddedLength - offsetByteLength).Clear();
                offsetBuilder.Resize(offsetPaddedLength);

                offsetsBuffer = offsetBuilder.Build(_allocator);
                dataBuffer = bufferWriter.BuildBuffer(_allocator);
                if (nullCount > 0)
                {
                    validityBuilder!.Resize(bitmapPaddedLength);
                    validityBuffer = validityBuilder.Build(_allocator);
                }

                return new StringArray(length, offsetsBuffer, dataBuffer, validityBuffer, nullCount, 0);
            }
            catch
            {
                validityBuffer.Dispose();
                dataBuffer.Dispose();
                offsetsBuffer.Dispose();
                throw;
            }
            finally
            {
                TrimScratch(ref _offsetBuilder, offsetBuilder);
                if (bufferWriter != null)
                {
                    if (bufferWriter.Capacity > MaxRetainedBufferBytes)
                    {
                        bufferWriter.ReleaseSpillBuffer();
                        _utf8Writer = null;
                    }
                    else
                    {
                        bufferWriter.Clear();
                    }
                }
                TrimScratch(ref _validityBuilder, validityBuilder);
            }
        }

        private static void TrimScratch(ref ArrowBuffer.Builder<byte>? field, ArrowBuffer.Builder<byte>? used)
        {
            if (used == null)
                return;
            if (used.Capacity > MaxRetainedBufferBytes)
                field = null;
            else
                used.Clear();
        }

        private static ArrowBuffer BuildZeroedBuffer(ref ArrowBuffer.Builder<byte>? scratch, int paddedLength, MemoryAllocator allocator)
        {
            ArrowBuffer.Builder<byte> builder = scratch ?? (scratch = new ArrowBuffer.Builder<byte>());
            try
            {
                // Retained builders are already zeroed with Length == 0; nothing non-zero is written here.
                if (builder.Capacity < paddedLength)
                    builder.Reserve(paddedLength);
                builder.Resize(paddedLength);
                return builder.Build(allocator);
            }
            finally
            {
                if (builder.Capacity > MaxRetainedBufferBytes)
                    scratch = null;
                else
                    builder.Resize(0);
            }
        }

        private static Action<Utf8JsonWriter, int> CreateValueWriter(
            IArrowArray array,
            int maxDirectUtf8Bytes,
            bool checkNull = true)
        {
            Action<Utf8JsonWriter, int> writeValue = array switch
            {
                ListArray list => CreateListWriter(list, maxDirectUtf8Bytes),
                StructArray structure => CreateStructWriter(structure, maxDirectUtf8Bytes),
                BooleanArray values => (writer, index) => writer.WriteBooleanValue(BitUtility.GetBit(values.ValueBuffer.Span, values.Offset + index)),
                Int8Array values => (writer, index) => writer.WriteNumberValue(values.Values[index]),
                Int16Array values => (writer, index) => writer.WriteNumberValue(values.Values[index]),
                Int32Array values => (writer, index) => writer.WriteNumberValue(values.Values[index]),
                Int64Array values => (writer, index) => writer.WriteNumberValue(values.Values[index]),
                UInt8Array values => (writer, index) => writer.WriteNumberValue(values.Values[index]),
                UInt16Array values => (writer, index) => writer.WriteNumberValue(values.Values[index]),
                UInt32Array values => (writer, index) => writer.WriteNumberValue(values.Values[index]),
                UInt64Array values => (writer, index) => writer.WriteNumberValue(values.Values[index]),
                FloatArray values => (writer, index) => writer.WriteNumberValue(values.Values[index]),
                DoubleArray values => (writer, index) => writer.WriteNumberValue(values.Values[index]),
                StringArray values => (writer, index) => WriteUtf8StringValue(writer, values, index, maxDirectUtf8Bytes),
                BinaryArray values => (writer, index) => writer.WriteBase64StringValue(values.GetBytes(index)),
                Decimal128Array values => (writer, index) => writer.WriteRawValue(values.GetString(index)!),
                Decimal256Array values => (writer, index) => writer.WriteRawValue(values.GetString(index)!),
                Date32Array values => (writer, index) => writer.WriteStringValue(values.GetDateTime(index)?.ToString("yyyy-MM-dd")),
                _ => (writer, index) => JsonSerializer.Serialize(writer, ToObject(array, index), JsonOptions),
            };
            if (!checkNull || array.NullCount == 0)
                return writeValue;

            return (writer, index) =>
            {
                if (array.IsNull(index))
                    writer.WriteNullValue();
                else
                    writeValue(writer, index);
            };
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static bool CanWriteDirectUtf8(ReadOnlySpan<byte> utf8, int maxDirectUtf8Bytes = DefaultMaxDirectUtf8Bytes)
        {
#if NET8_0_OR_GREATER
            int limit = Math.Min(maxDirectUtf8Bytes, MaxUtf8JsonTokenBytes);
            return utf8.Length <= limit && System.Text.Unicode.Utf8.IsValid(utf8);
#else
            return false;
#endif
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static void WriteUtf8StringValue(Utf8JsonWriter writer, StringArray values, int index, int maxDirectUtf8Bytes)
        {
#if NET8_0_OR_GREATER
            ReadOnlySpan<byte> utf8 = values.GetBytes(index);
            if (CanWriteDirectUtf8(utf8, maxDirectUtf8Bytes))
            {
                writer.WriteStringValue(utf8);
                return;
            }
#endif
            writer.WriteStringValue(values.GetString(index));
        }

        private static Action<Utf8JsonWriter, int> CreateListWriter(ListArray array, int maxDirectUtf8Bytes)
        {
            if (array.Values is StructArray entries && IsMapStruct(entries))
                return CreateMapWriter(array, entries, maxDirectUtf8Bytes);

            Action<Utf8JsonWriter, int> writeElement = CreateValueWriter(array.Values, maxDirectUtf8Bytes);
            return (writer, index) =>
            {
                writer.WriteStartArray();
                ReadOnlySpan<int> offsets = array.ValueOffsets;
                int start = offsets[index];
                int end = offsets[index + 1];
                if (start < end)
                {
                    ValidateDepth(writer);
                    for (int element = start; element < end; element++)
                        writeElement(writer, element);
                }
                writer.WriteEndArray();
            };
        }

        private static Action<Utf8JsonWriter, int> CreateMapWriter(ListArray array, StructArray entries, int maxDirectUtf8Bytes)
        {
            IArrowArray keys = entries.Fields[0];
            Action<Utf8JsonWriter, int> writeElement = CreateValueWriter(entries.Fields[1], maxDirectUtf8Bytes);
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
                if (sorted.Count > 0)
                {
                    ValidateDepth(writer);
                    for (int element = 0; element < sorted.Count; element++)
                    {
                        string key = sorted[element].Key;
                        while (element + 1 < sorted.Count && Comparer<string>.Default.Compare(key, sorted[element + 1].Key) == 0)
                            element++;
                        writer.WritePropertyName(key);
                        writeElement(writer, sorted[element].Value);
                    }
                }
                writer.WriteEndObject();
            };
        }

        private static Action<Utf8JsonWriter, int> CreateStructWriter(StructArray array, int maxDirectUtf8Bytes)
        {
            StructType type = (StructType)array.Data.DataType;
            Dictionary<string, int> fieldIndices = new Dictionary<string, int>();
            for (int field = 0; field < type.Fields.Count; field++)
                fieldIndices[type.Fields[field].Name] = field;

            (JsonEncodedText Name, Action<Utf8JsonWriter, int> Write)[] fields =
                new (JsonEncodedText, Action<Utf8JsonWriter, int>)[fieldIndices.Count];
            int idx = 0;
            foreach (KeyValuePair<string, int> field in fieldIndices)
                fields[idx++] = (JsonEncodedText.Encode(field.Key, JsonOptions.Encoder), CreateValueWriter(array.Fields[field.Value], maxDirectUtf8Bytes));

            return (writer, index) =>
            {
                writer.WriteStartObject();
                if (fields.Length > 0)
                {
                    ValidateDepth(writer);
                    for (int f = 0; f < fields.Length; f++)
                    {
                        writer.WritePropertyName(fields[f].Name);
                        fields[f].Write(writer, index);
                    }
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

        internal sealed class ArrowUtf8BufferWriter : IBufferWriter<byte>
        {
            // Largest 64-byte-aligned length within Array.MaxLength (0x7FFFFFC7) and Int32.MaxValue.
            internal const int MaxArrowBufferBytes = 0x7FFFFFC0;

            private readonly ArrowBuffer.Builder<byte> _builder = new ArrowBuffer.Builder<byte>();
            private readonly int _directReserveLimit;
            private readonly int _maxBufferBytes;
            private byte[]? _spillBuffer;

            public ArrowUtf8BufferWriter(
                int directReserveLimit = MaxArrowBufferBytes,
                int maxBufferBytes = MaxArrowBufferBytes)
            {
                _directReserveLimit = directReserveLimit;
                _maxBufferBytes = maxBufferBytes;
            }

            public int WrittenCount => _builder.Length;

            public int Capacity => _builder.Capacity;

            internal int SpillCount { get; private set; }

            public void Clear()
            {
                ReleaseSpillBuffer();
                _builder.Clear();
            }

            public void ReleaseSpillBuffer()
            {
                byte[]? spill = _spillBuffer;
                if (spill != null)
                {
                    _spillBuffer = null;
                    System.Array.Clear(spill, 0, spill.Length);
                    ArrayPool<byte>.Shared.Return(spill);
                }
            }

            public void Advance(int count)
            {
                if (_spillBuffer != null)
                {
                    byte[] spill = _spillBuffer;
                    _spillBuffer = null;
                    try
                    {
                        if (count > 0)
                        {
                            if ((long)_builder.Length + count > _maxBufferBytes)
                                throw new OverflowException($"Serialized JSON column exceeds maximum Arrow buffer size ({_maxBufferBytes} bytes).");
                            _builder.Append(spill.AsSpan(0, count));
                        }
                    }
                    finally
                    {
                        if (count > 0)
                            System.Array.Clear(spill, 0, Math.Min(count, spill.Length));
                        ArrayPool<byte>.Shared.Return(spill);
                    }
                    return;
                }

                if ((long)_builder.Length + count > _maxBufferBytes)
                    throw new OverflowException($"Serialized JSON column exceeds maximum Arrow buffer size ({_maxBufferBytes} bytes).");
                _builder.Resize(_builder.Length + count);
            }

            public Memory<byte> GetMemory(int sizeHint = 0)
            {
                int needed = sizeHint > 0 ? sizeHint : 256;
                if (_spillBuffer == null && _builder.Capacity - _builder.Length >= needed)
                    return _builder.Memory.Slice(_builder.Length);
                if (ShouldUseSpill(needed))
                    return RentSpillBuffer(needed);
                _builder.Reserve(needed);
                return _builder.Memory.Slice(_builder.Length);
            }

            public Span<byte> GetSpan(int sizeHint = 0)
            {
                int needed = sizeHint > 0 ? sizeHint : 256;
                if (_spillBuffer == null && _builder.Capacity - _builder.Length >= needed)
                    return _builder.Span.Slice(_builder.Length);
                if (ShouldUseSpill(needed))
                    return RentSpillBuffer(needed);
                _builder.Reserve(needed);
                return _builder.Span.Slice(_builder.Length);
            }

            public ArrowBuffer BuildBuffer(MemoryAllocator allocator)
            {
                int written = _builder.Length;
                if (written == 0)
                    return ArrowBuffer.Empty;

                int padded = checked((written + 63) & ~63);
                if (padded > _maxBufferBytes)
                    throw new OverflowException($"Serialized JSON column exceeds maximum Arrow buffer size ({_maxBufferBytes} bytes).");
                if (padded > written)
                {
                    if (_builder.Capacity < padded)
                        _builder.Reserve(padded - written);
                    _builder.Span.Slice(written, padded - written).Clear();
                    _builder.Resize(padded);
                }

                return _builder.Build(allocator);
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            private bool ShouldUseSpill(int needed) =>
                _spillBuffer != null || (long)_builder.Length + needed > _directReserveLimit;

            private byte[] RentSpillBuffer(int needed)
            {
                if (_spillBuffer != null)
                {
                    if (_spillBuffer.Length >= needed)
                        return _spillBuffer;
                    ReleaseSpillBuffer();
                }
                SpillCount++;
                _spillBuffer = ArrayPool<byte>.Shared.Rent(needed);
                return _spillBuffer;
            }
        }
    }
}
