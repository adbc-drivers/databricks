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
using System.Buffers.Text;
using System.Collections.Generic;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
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
        private const int MaxRetainedBufferBytes = 4 * 1024 * 1024;

        // Use the relaxed encoder so complex-type values are serialized as data, not HTML:
        // a double quote becomes \" (not ") and non-ASCII / < > & are emitted verbatim
        // rather than \uXXXX-escaped. The output is still valid JSON; "unsafe" only refers to
        // embedding directly in HTML, which is the consuming application's concern, not ours.
        private static readonly JsonSerializerOptions s_jsonOptions = new JsonSerializerOptions
        {
            Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
        };

        private static readonly JsonWriterOptions s_writerOptions = new JsonWriterOptions
        {
            Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
            MaxDepth = MaxDepth,
        };

        private static readonly byte[] s_nullUtf8 = new byte[] { (byte)'n', (byte)'u', (byte)'l', (byte)'l' };

        private static readonly PooledMemoryAllocator s_memoryAllocator = new PooledMemoryAllocator();

        private readonly IArrowArrayStream _inner;
        private readonly Schema _schema;
        private readonly HashSet<int> _complexColumnIndices;
        private readonly int[] _estimatedBytesPerRow;
        private Utf8MapKeyCache? _mapKeyCache;
        private ArrowUtf8BufferWriter? _utf8Writer;
        private ArrowBuffer.Builder<byte>? _offsetBuilder;
        private ArrowBuffer.Builder<byte>? _validityBuilder;

        public ComplexTypeSerializingStream(IArrowArrayStream inner)
        {
            _inner = inner ?? throw new ArgumentNullException(nameof(inner));
            _complexColumnIndices = DetectComplexColumns(inner.Schema);
            _estimatedBytesPerRow = new int[inner.Schema.FieldsList.Count];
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

        public void Dispose()
        {
            _utf8Writer = null;
            _offsetBuilder = null;
            _validityBuilder = null;
            _mapKeyCache = null;
            _inner.Dispose();
        }

        private RecordBatch ConvertComplexColumns(RecordBatch batch)
        {
            IArrowArray[] arrays = new IArrowArray[batch.ColumnCount];
            for (int i = 0; i < batch.ColumnCount; i++)
            {
                arrays[i] = _complexColumnIndices.Contains(i) ? SerializeToStringArray(batch.Column(i), i) : batch.Column(i);
            }
            return new RecordBatch(_schema, arrays, batch.Length);
        }

        private StringArray SerializeToStringArray(IArrowArray array, int columnIndex)
        {
            int length = array.Length;
            int offsetByteLength = checked((length + 1) * sizeof(int));
            if (length == 0)
            {
                byte[] emptyOffsets = new byte[sizeof(int)];
                return new StringArray(0, new ArrowBuffer(emptyOffsets), ArrowBuffer.Empty, ArrowBuffer.Empty, 0, 0);
            }

            CultureInfo culture = CultureInfo.CurrentCulture;
            BatchWriteContext context = new BatchWriteContext(
                this,
                culture,
                culture.Calendar is GregorianCalendar,
                culture.NumberFormat.NegativeSign == "-");

            Action<Utf8JsonWriter, int> writeValue = CreateValueWriter(array, context, checkNull: false);

            long initialCapacityLong;
            if (columnIndex < _estimatedBytesPerRow.Length && _estimatedBytesPerRow[columnIndex] > 0)
            {
                initialCapacityLong = (long)length * _estimatedBytesPerRow[columnIndex] + (length * 4L) + 256L;
            }
            else
            {
                initialCapacityLong = EstimateBatchBytes(array, 0) + 256L;
            }
            int initialCapacity = (int)Math.Max(256L, Math.Min(initialCapacityLong, 64L * 1024 * 1024));

            bool mayHaveNulls = MayHaveNulls(array);
            int bitmapByteLength = mayHaveNulls ? ((length + 7) >> 3) : 0;
            int offsetPaddedLength = checked((offsetByteLength + 63) & ~63);
            int bitmapPaddedLength = mayHaveNulls ? checked((bitmapByteLength + 63) & ~63) : 0;

            ArrowUtf8BufferWriter bufferWriter = _utf8Writer ?? (_utf8Writer = new ArrowUtf8BufferWriter());
            bufferWriter.Reset(initialCapacity);

            ArrowBuffer.Builder<byte> offsetBuilder = _offsetBuilder ?? (_offsetBuilder = new ArrowBuffer.Builder<byte>());
            offsetBuilder.Clear();
            if (offsetBuilder.Capacity < offsetPaddedLength)
            {
                offsetBuilder.Reserve(offsetPaddedLength);
            }

            ArrowBuffer.Builder<byte>? validityBuilder = null;
            if (mayHaveNulls)
            {
                validityBuilder = _validityBuilder ?? (_validityBuilder = new ArrowBuffer.Builder<byte>());
                validityBuilder.Clear();
                if (validityBuilder.Capacity < bitmapPaddedLength)
                {
                    validityBuilder.Reserve(bitmapPaddedLength);
                }
                validityBuilder.Span.Slice(0, bitmapPaddedLength).Clear();
            }

            using Utf8JsonWriter writer = new Utf8JsonWriter(bufferWriter, s_writerOptions);

            int nullCount = 0;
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

            int nonNullRows = length - nullCount;
            if (nonNullRows > 0 && columnIndex < _estimatedBytesPerRow.Length)
            {
                int bytesPerRow = (bufferWriter.WrittenCount + nonNullRows - 1) / nonNullRows;
                _estimatedBytesPerRow[columnIndex] = Math.Max(8, bytesPerRow);
            }

            if (offsetPaddedLength > offsetByteLength)
            {
                offsetBuilder.Span.Slice(offsetByteLength, offsetPaddedLength - offsetByteLength).Clear();
            }
            offsetBuilder.Resize(offsetPaddedLength);
            ArrowBuffer offsetsBuffer = offsetBuilder.Build(s_memoryAllocator);
            offsetBuilder.Clear();
            if (offsetBuilder.Capacity > MaxRetainedBufferBytes)
            {
                _offsetBuilder = null;
            }

            ArrowBuffer dataBuffer = bufferWriter.BuildPooledBuffer();
            if (bufferWriter.Capacity > MaxRetainedBufferBytes)
            {
                _utf8Writer = null;
            }

            ArrowBuffer validityBuffer;
            if (nullCount > 0)
            {
                validityBuilder!.Resize(bitmapPaddedLength);
                validityBuffer = validityBuilder.Build(s_memoryAllocator);
                validityBuilder.Clear();
                if (validityBuilder.Capacity > MaxRetainedBufferBytes)
                {
                    _validityBuilder = null;
                }
            }
            else
            {
                validityBuffer = ArrowBuffer.Empty;
            }

            return new StringArray(length, offsetsBuffer, dataBuffer, validityBuffer, nullCount, 0);
        }

        private static long EstimateBatchBytes(IArrowArray array, int depth)
        {
            if (array.Length == 0 || depth > 8)
            {
                return 0;
            }

            switch (array)
            {
                case StringArray sa:
                {
                    ReadOnlySpan<int> offsets = sa.ValueOffsets;
                    return (long)(offsets[sa.Length] - offsets[0]) + sa.Length * 3L;
                }
                case BinaryArray ba:
                {
                    ReadOnlySpan<int> offsets = ba.ValueOffsets;
                    return ((long)(offsets[ba.Length] - offsets[0]) * 4L / 3L) + ba.Length * 4L;
                }
                case ListArray la:
                {
                    ReadOnlySpan<int> offsets = la.ValueOffsets;
                    int totalElems = offsets[la.Length] - offsets[0];
                    if (totalElems <= 0)
                    {
                        return la.Length * 2L;
                    }
                    long childEstimate = EstimateBatchBytes(la.Values, depth + 1);
                    if (la.Values.Length > 0 && totalElems < la.Values.Length)
                    {
                        childEstimate = (childEstimate * totalElems) / la.Values.Length;
                    }
                    return childEstimate + la.Length * 3L + totalElems;
                }
                case StructArray st:
                {
                    StructType type = (StructType)st.Data.DataType;
                    long total = st.Length * 2L;
                    for (int f = 0; f < type.Fields.Count; f++)
                    {
                        total += (long)st.Length * (type.Fields[f].Name.Length + 4L);
                        total += EstimateBatchBytes(st.Fields[f], depth + 1);
                    }
                    return total;
                }
                case DoubleArray:
                    return array.Length * 18L;
                case Date32Array:
                    return array.Length * 12L;
                case Decimal128Array:
                case Decimal256Array:
                    return array.Length * 16L;
                default:
                    return array.Length * 8L;
            }
        }

        private Utf8MapKeyCache GetMapKeyCache(CompareInfo compareInfo)
        {
            Utf8MapKeyCache cache = _mapKeyCache ?? (_mapKeyCache = new Utf8MapKeyCache());
            cache.EnsureCulture(compareInfo);
            return cache;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static bool MayHaveNulls(IArrowArray array) =>
            array.NullCount != 0;

        private static Action<Utf8JsonWriter, int> CreateValueWriter(
            IArrowArray array,
            BatchWriteContext context,
            bool checkNull = true)
        {
            Action<Utf8JsonWriter, int> writeNonNull = array switch
            {
                ListArray list => CreateListWriter(list, context),
                StructArray structure => CreateStructWriter(structure, context),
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
                StringArray values => (writer, index) => WriteUtf8StringValue(writer, values, index),
                BinaryArray values => (writer, index) => writer.WriteBase64StringValue(values.GetBytes(index)),
                Decimal128Array values => (writer, index) => writer.WriteRawValue(values.GetString(index)!),
                Decimal256Array values => (writer, index) => writer.WriteRawValue(values.GetString(index)!),
                Date32Array values => context.IsGregorianCalendar
                    ? (writer, index) => WriteGregorianDateValue(writer, values.GetDateTime(index)!.Value)
                    : (writer, index) => writer.WriteStringValue(values.GetDateTime(index)?.ToString("yyyy-MM-dd")),
                _ => (writer, index) => JsonSerializer.Serialize(writer, ToObject(array, index), s_jsonOptions),
            };

            if (!checkNull || !MayHaveNulls(array))
            {
                return writeNonNull;
            }

            return (writer, index) =>
            {
                if (array.IsNull(index))
                    writer.WriteNullValue();
                else
                    writeNonNull(writer, index);
            };
        }

        private static Action<Utf8JsonWriter, int> CreateStructFieldWriter(
            JsonEncodedText name,
            IArrowArray array,
            BatchWriteContext context)
        {
            Action<Utf8JsonWriter, int>? writeNonNull = array switch
            {
                BooleanArray values => (writer, index) => writer.WriteBoolean(name, BitUtility.GetBit(values.ValueBuffer.Span, values.Offset + index)),
                Int8Array values => (writer, index) => writer.WriteNumber(name, values.Values[index]),
                Int16Array values => (writer, index) => writer.WriteNumber(name, values.Values[index]),
                Int32Array values => (writer, index) => writer.WriteNumber(name, values.Values[index]),
                Int64Array values => (writer, index) => writer.WriteNumber(name, values.Values[index]),
                UInt8Array values => (writer, index) => writer.WriteNumber(name, values.Values[index]),
                UInt16Array values => (writer, index) => writer.WriteNumber(name, values.Values[index]),
                UInt32Array values => (writer, index) => writer.WriteNumber(name, values.Values[index]),
                UInt64Array values => (writer, index) => writer.WriteNumber(name, values.Values[index]),
                FloatArray values => (writer, index) => writer.WriteNumber(name, values.Values[index]),
                DoubleArray values => (writer, index) => writer.WriteNumber(name, values.Values[index]),
                StringArray values => (writer, index) => WriteUtf8StringProperty(writer, name, values, index),
                BinaryArray values => (writer, index) => writer.WriteBase64String(name, values.GetBytes(index)),
                Date32Array values when context.IsGregorianCalendar => (writer, index) => WriteGregorianDateProperty(writer, name, values.GetDateTime(index)!.Value),
                _ => null,
            };

            if (writeNonNull != null)
            {
                if (!MayHaveNulls(array))
                    return writeNonNull;

                return (writer, index) =>
                {
                    if (array.IsNull(index))
                        writer.WriteNull(name);
                    else
                        writeNonNull(writer, index);
                };
            }

            Action<Utf8JsonWriter, int> writeValue = CreateValueWriter(array, context, checkNull: true);
            return (writer, index) =>
            {
                writer.WritePropertyName(name);
                writeValue(writer, index);
            };
        }

        private static Action<Utf8JsonWriter, int> CreateListWriter(ListArray array, BatchWriteContext context)
        {
            if (array.Values is StructArray entries && IsMapStruct(entries))
                return CreateMapWriter(array, entries, context);

            switch (array.Values)
            {
                case Int32Array intValues:
                {
                    bool elemHasNulls = MayHaveNulls(intValues);
                    return (writer, index) =>
                    {
                        writer.WriteStartArray();
                        ReadOnlySpan<int> offsets = array.ValueOffsets;
                        int start = offsets[index];
                        int end = offsets[index + 1];
                        if (start < end)
                        {
                            ValidateDepth(writer);
                            ReadOnlySpan<int> vals = intValues.Values;
                            if (!elemHasNulls)
                            {
                                for (int element = start; element < end; element++)
                                    writer.WriteNumberValue(vals[element]);
                            }
                            else
                            {
                                for (int element = start; element < end; element++)
                                {
                                    if (intValues.IsNull(element)) writer.WriteNullValue();
                                    else writer.WriteNumberValue(vals[element]);
                                }
                            }
                        }
                        writer.WriteEndArray();
                    };
                }

                case Int64Array longValues:
                {
                    bool elemHasNulls = MayHaveNulls(longValues);
                    return (writer, index) =>
                    {
                        writer.WriteStartArray();
                        ReadOnlySpan<int> offsets = array.ValueOffsets;
                        int start = offsets[index];
                        int end = offsets[index + 1];
                        if (start < end)
                        {
                            ValidateDepth(writer);
                            ReadOnlySpan<long> vals = longValues.Values;
                            if (!elemHasNulls)
                            {
                                for (int element = start; element < end; element++)
                                    writer.WriteNumberValue(vals[element]);
                            }
                            else
                            {
                                for (int element = start; element < end; element++)
                                {
                                    if (longValues.IsNull(element)) writer.WriteNullValue();
                                    else writer.WriteNumberValue(vals[element]);
                                }
                            }
                        }
                        writer.WriteEndArray();
                    };
                }

                case DoubleArray doubleValues:
                {
                    bool elemHasNulls = MayHaveNulls(doubleValues);
                    return (writer, index) =>
                    {
                        writer.WriteStartArray();
                        ReadOnlySpan<int> offsets = array.ValueOffsets;
                        int start = offsets[index];
                        int end = offsets[index + 1];
                        if (start < end)
                        {
                            ValidateDepth(writer);
                            ReadOnlySpan<double> vals = doubleValues.Values;
                            if (!elemHasNulls)
                            {
                                for (int element = start; element < end; element++)
                                    writer.WriteNumberValue(vals[element]);
                            }
                            else
                            {
                                for (int element = start; element < end; element++)
                                {
                                    if (doubleValues.IsNull(element)) writer.WriteNullValue();
                                    else writer.WriteNumberValue(vals[element]);
                                }
                            }
                        }
                        writer.WriteEndArray();
                    };
                }

                case StringArray stringValues:
                {
                    bool elemHasNulls = MayHaveNulls(stringValues);
                    return (writer, index) =>
                    {
                        writer.WriteStartArray();
                        ReadOnlySpan<int> offsets = array.ValueOffsets;
                        int start = offsets[index];
                        int end = offsets[index + 1];
                        if (start < end)
                        {
                            ValidateDepth(writer);
                            if (!elemHasNulls)
                            {
                                for (int element = start; element < end; element++)
                                    WriteUtf8StringValue(writer, stringValues, element);
                            }
                            else
                            {
                                for (int element = start; element < end; element++)
                                {
                                    if (stringValues.IsNull(element)) writer.WriteNullValue();
                                    else WriteUtf8StringValue(writer, stringValues, element);
                                }
                            }
                        }
                        writer.WriteEndArray();
                    };
                }

                default:
                {
                    Action<Utf8JsonWriter, int> writeElement = CreateValueWriter(array.Values, context, checkNull: true);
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
            }
        }

        private static Action<Utf8JsonWriter, int> CreateMapWriter(
            ListArray array,
            StructArray entries,
            BatchWriteContext context)
        {
            IArrowArray keys = entries.Fields[0];
            Action<Utf8JsonWriter, int> writeElement = CreateValueWriter(entries.Fields[1], context, checkNull: true);
            CompareInfo compareInfo = context.Culture.CompareInfo;

            if (keys is StringArray stringKeys)
            {
                return CreateCachedMapWriter(array, new StringMapKeyReader(stringKeys), writeElement, context.Stream.GetMapKeyCache(compareInfo), compareInfo);
            }

            if (keys is Int32Array int32Keys && context.IsAsciiNegativeSign)
            {
                return CreateCachedMapWriter(array, new Int32MapKeyReader(int32Keys, context.Culture), writeElement, context.Stream.GetMapKeyCache(compareInfo), compareInfo);
            }

            if (keys is Int64Array int64Keys && context.IsAsciiNegativeSign)
            {
                return CreateCachedMapWriter(array, new Int64MapKeyReader(int64Keys, context.Culture), writeElement, context.Stream.GetMapKeyCache(compareInfo), compareInfo);
            }

            return CreateFallbackMapWriter(array, keys, writeElement, compareInfo);
        }

        private static Action<Utf8JsonWriter, int> CreateCachedMapWriter<TKeyReader>(
            ListArray array,
            TKeyReader keyReader,
            Action<Utf8JsonWriter, int> writeElement,
            Utf8MapKeyCache keyCache,
            CompareInfo compareInfo)
            where TKeyReader : struct, IMapKeyReader
        {
            MapEntry[] entryBuffer = new MapEntry[16];
            List<KeyValuePair<string, int>>? fallbackSorted = null;
            Comparison<KeyValuePair<string, int>>? fallbackComparison = null;

            return (writer, index) =>
            {
                ReadOnlySpan<int> offsets = array.ValueOffsets;
                int start = offsets[index];
                int end = offsets[index + 1];
                int count = end - start;

                writer.WriteStartObject();
                if (count == 0)
                {
                    writer.WriteEndObject();
                    return;
                }

                ValidateDepth(writer);

                Span<byte> scratch = stackalloc byte[24];
                if (count == 1)
                {
                    if (keyReader.TryCacheKey(keyCache, start, scratch, out int slotIndex))
                    {
                        writer.WritePropertyName(keyCache.Slots[slotIndex].EncodedName);
                    }
                    else
                    {
                        keyReader.WritePropertyNameUncached(writer, start, scratch);
                    }
                    writeElement(writer, start);
                    writer.WriteEndObject();
                    return;
                }

                if (entryBuffer.Length < count)
                {
                    entryBuffer = new MapEntry[Math.Max(count, entryBuffer.Length * 2)];
                }

                bool allCached = true;
                bool strictlySorted = true;
                byte[]? prevSortKey = null;
                CachedMapKey[] slots = keyCache.Slots;

                for (int k = 0; k < count; k++)
                {
                    int element = start + k;
                    if (!keyReader.TryCacheKey(keyCache, element, scratch, out int slotIndex))
                    {
                        allCached = false;
                        break;
                    }

                    entryBuffer[k] = new MapEntry(slotIndex, element);
                    byte[] sortKey = slots[slotIndex].SortKey;
                    if (prevSortKey != null && strictlySorted && prevSortKey.AsSpan().SequenceCompareTo(sortKey) >= 0)
                    {
                        strictlySorted = false;
                    }
                    prevSortKey = sortKey;
                }

                if (allCached)
                {
                    WriteCachedMapEntries(writer, entryBuffer, count, strictlySorted, slots, writeElement);
                }
                else
                {
                    fallbackSorted ??= new List<KeyValuePair<string, int>>(count);
                    fallbackComparison ??= CreateStringKeyComparison(compareInfo);
                    fallbackSorted.Clear();
                    for (int element = start; element < end; element++)
                    {
                        fallbackSorted.Add(new KeyValuePair<string, int>(keyReader.GetKeyString(element), element));
                    }
                    WriteFallbackSortedMapEntries(writer, fallbackSorted, fallbackComparison, compareInfo, writeElement);
                }

                writer.WriteEndObject();
            };
        }

        private static Action<Utf8JsonWriter, int> CreateFallbackMapWriter(
            ListArray array,
            IArrowArray keys,
            Action<Utf8JsonWriter, int> writeElement,
            CompareInfo compareInfo)
        {
            List<KeyValuePair<string, int>> sorted = new List<KeyValuePair<string, int>>();
            Comparison<KeyValuePair<string, int>> comparison = CreateStringKeyComparison(compareInfo);
            return (writer, index) =>
            {
                ReadOnlySpan<int> offsets = array.ValueOffsets;
                int start = offsets[index];
                int end = offsets[index + 1];

                writer.WriteStartObject();
                if (start < end)
                {
                    ValidateDepth(writer);
                    sorted.Clear();
                    for (int element = start; element < end; element++)
                        sorted.Add(new KeyValuePair<string, int>(ToObject(keys, element)?.ToString() ?? "null", element));
                    WriteFallbackSortedMapEntries(writer, sorted, comparison, compareInfo, writeElement);
                }
                writer.WriteEndObject();
            };
        }

        private static Comparison<KeyValuePair<string, int>> CreateStringKeyComparison(CompareInfo compareInfo) =>
            (left, right) =>
            {
                int comparison = compareInfo.Compare(left.Key, right.Key, CompareOptions.None);
                return comparison != 0 ? comparison : left.Value.CompareTo(right.Value);
            };

        private static void WriteCachedMapEntries(
            Utf8JsonWriter writer,
            MapEntry[] entries,
            int count,
            bool strictlySorted,
            CachedMapKey[] slots,
            Action<Utf8JsonWriter, int> writeElement)
        {
            if (strictlySorted)
            {
                for (int k = 0; k < count; k++)
                {
                    writer.WritePropertyName(slots[entries[k].SlotIndex].EncodedName);
                    writeElement(writer, entries[k].ElementIndex);
                }
                return;
            }

            if (count <= 16)
            {
                for (int i = 1; i < count; i++)
                {
                    MapEntry current = entries[i];
                    byte[] currentSortKey = slots[current.SlotIndex].SortKey;
                    int j = i - 1;
                    while (j >= 0)
                    {
                        MapEntry prev = entries[j];
                        int cmp = slots[prev.SlotIndex].SortKey.AsSpan().SequenceCompareTo(currentSortKey);
                        if (cmp < 0 || (cmp == 0 && prev.ElementIndex < current.ElementIndex))
                            break;
                        entries[j + 1] = prev;
                        j--;
                    }
                    entries[j + 1] = current;
                }
            }
            else
            {
#if NET8_0_OR_GREATER
                entries.AsSpan(0, count).Sort(new CachedMapEntryComparer(slots));
#else
                System.Array.Sort(entries, 0, count, new CachedMapEntryComparer(slots));
#endif
            }

            for (int k = 0; k < count; k++)
            {
                int firstSlot = entries[k].SlotIndex;
                byte[] firstSortKey = slots[firstSlot].SortKey;
                while (k + 1 < count && firstSortKey.AsSpan().SequenceEqual(slots[entries[k + 1].SlotIndex].SortKey))
                    k++;
                writer.WritePropertyName(slots[firstSlot].EncodedName);
                writeElement(writer, entries[k].ElementIndex);
            }
        }

        private static void WriteFallbackSortedMapEntries(
            Utf8JsonWriter writer,
            List<KeyValuePair<string, int>> sorted,
            Comparison<KeyValuePair<string, int>> comparison,
            CompareInfo compareInfo,
            Action<Utf8JsonWriter, int> writeElement)
        {
            if (sorted.Count > 1)
            {
                sorted.Sort(comparison);
            }

            for (int element = 0; element < sorted.Count; element++)
            {
                string key = sorted[element].Key;
                while (element + 1 < sorted.Count && compareInfo.Compare(key, sorted[element + 1].Key, CompareOptions.None) == 0)
                    element++;
                writer.WritePropertyName(key);
                writeElement(writer, sorted[element].Value);
            }
        }

        private static Action<Utf8JsonWriter, int> CreateStructWriter(StructArray array, BatchWriteContext context)
        {
            StructType type = (StructType)array.Data.DataType;
            Dictionary<string, int> fieldIndices = new Dictionary<string, int>(type.Fields.Count);
            for (int field = 0; field < type.Fields.Count; field++)
                fieldIndices[type.Fields[field].Name] = field;

            Action<Utf8JsonWriter, int>[] fieldWriters = new Action<Utf8JsonWriter, int>[fieldIndices.Count];
            int idx = 0;
            foreach (KeyValuePair<string, int> field in fieldIndices)
            {
                JsonEncodedText encodedName = JsonEncodedText.Encode(field.Key, s_jsonOptions.Encoder);
                fieldWriters[idx++] = CreateStructFieldWriter(encodedName, array.Fields[field.Value], context);
            }

            if (fieldWriters.Length == 0)
            {
                return (writer, _) =>
                {
                    writer.WriteStartObject();
                    writer.WriteEndObject();
                };
            }

            return (writer, index) =>
            {
                writer.WriteStartObject();
                ValidateDepth(writer);
                for (int f = 0; f < fieldWriters.Length; f++)
                {
                    fieldWriters[f](writer, index);
                }
                writer.WriteEndObject();
            };
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static void WriteUtf8StringValue(Utf8JsonWriter writer, StringArray values, int index)
        {
            ReadOnlySpan<byte> utf8 = values.GetBytes(index);
            if (IsValidUtf8(utf8))
                writer.WriteStringValue(utf8);
            else
                writer.WriteStringValue(values.GetString(index));
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static void WriteUtf8StringProperty(Utf8JsonWriter writer, JsonEncodedText name, StringArray values, int index)
        {
            ReadOnlySpan<byte> utf8 = values.GetBytes(index);
            if (IsValidUtf8(utf8))
                writer.WriteString(name, utf8);
            else
                writer.WriteString(name, values.GetString(index));
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static void WriteUtf8PropertyName(Utf8JsonWriter writer, StringArray values, int index)
        {
            ReadOnlySpan<byte> utf8 = values.GetBytes(index);
            if (IsValidUtf8(utf8))
                writer.WritePropertyName(utf8);
            else
                writer.WritePropertyName(values.GetString(index));
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static void WriteGregorianDateValue(Utf8JsonWriter writer, DateTime dt)
        {
            Span<byte> utf8 = stackalloc byte[10];
            FormatGregorianDate(dt, utf8);
            writer.WriteStringValue(utf8);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static void WriteGregorianDateProperty(Utf8JsonWriter writer, JsonEncodedText name, DateTime dt)
        {
            Span<byte> utf8 = stackalloc byte[10];
            FormatGregorianDate(dt, utf8);
            writer.WriteString(name, utf8);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static void FormatGregorianDate(DateTime dt, Span<byte> utf8)
        {
            int year = dt.Year;
            int month = dt.Month;
            int day = dt.Day;
            utf8[0] = (byte)('0' + (year / 1000));
            utf8[1] = (byte)('0' + ((year / 100) % 10));
            utf8[2] = (byte)('0' + ((year / 10) % 10));
            utf8[3] = (byte)('0' + (year % 10));
            utf8[4] = (byte)'-';
            utf8[5] = (byte)('0' + (month / 10));
            utf8[6] = (byte)('0' + (month % 10));
            utf8[7] = (byte)'-';
            utf8[8] = (byte)('0' + (day / 10));
            utf8[9] = (byte)('0' + (day % 10));
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static bool IsValidUtf8(ReadOnlySpan<byte> bytes)
        {
#if NET8_0_OR_GREATER
            return System.Text.Unicode.Utf8.IsValid(bytes);
#else
            return IsValidUtf8Fallback(bytes);
#endif
        }

        internal static bool IsValidUtf8Fallback(ReadOnlySpan<byte> bytes)
        {
            for (int i = 0; i < bytes.Length; i++)
            {
                if (bytes[i] >= 0x80)
                    return IsValidUtf8Slow(bytes, i);
            }
            return true;
        }

        private static bool IsValidUtf8Slow(ReadOnlySpan<byte> bytes, int i)
        {
            int len = bytes.Length;
            while (i < len)
            {
                byte b0 = bytes[i];
                if (b0 < 0x80)
                {
                    i++;
                    continue;
                }
                if (b0 >= 0xC2 && b0 <= 0xDF)
                {
                    if (i + 1 >= len || (bytes[i + 1] & 0xC0) != 0x80)
                        return false;
                    i += 2;
                }
                else if (b0 >= 0xE0 && b0 <= 0xEF)
                {
                    if (i + 2 >= len)
                        return false;
                    byte b1 = bytes[i + 1];
                    byte b2 = bytes[i + 2];
                    if ((b1 & 0xC0) != 0x80 || (b2 & 0xC0) != 0x80)
                        return false;
                    if (b0 == 0xE0 && b1 < 0xA0)
                        return false;
                    if (b0 == 0xED && b1 >= 0xA0)
                        return false;
                    i += 3;
                }
                else if (b0 >= 0xF0 && b0 <= 0xF4)
                {
                    if (i + 3 >= len)
                        return false;
                    byte b1 = bytes[i + 1];
                    byte b2 = bytes[i + 2];
                    byte b3 = bytes[i + 3];
                    if ((b1 & 0xC0) != 0x80 || (b2 & 0xC0) != 0x80 || (b3 & 0xC0) != 0x80)
                        return false;
                    if (b0 == 0xF0 && b1 < 0x90)
                        return false;
                    if (b0 == 0xF4 && b1 >= 0x90)
                        return false;
                    i += 4;
                }
                else
                {
                    return false;
                }
            }
            return true;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static void ValidateDepth(Utf8JsonWriter writer)
        {
            if (writer.CurrentDepth >= MaxDepth)
                ThrowMaxDepth();
        }

        private static void ThrowMaxDepth() =>
            throw new JsonException($"The object depth exceeds the maximum allowed depth of {MaxDepth}.");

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

        private interface IMapKeyReader
        {
            bool TryCacheKey(Utf8MapKeyCache cache, int element, Span<byte> scratch, out int slotIndex);
            void WritePropertyNameUncached(Utf8JsonWriter writer, int element, Span<byte> scratch);
            string GetKeyString(int element);
        }

        private readonly struct StringMapKeyReader : IMapKeyReader
        {
            private readonly StringArray _keys;
            private readonly bool _hasNulls;

            public StringMapKeyReader(StringArray keys)
            {
                _keys = keys;
                _hasNulls = MayHaveNulls(keys);
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            public bool TryCacheKey(Utf8MapKeyCache cache, int element, Span<byte> scratch, out int slotIndex)
            {
                ReadOnlySpan<byte> keyBytes = (_hasNulls && _keys.IsNull(element)) ? s_nullUtf8 : _keys.GetBytes(element);
                return cache.TryGetOrAdd(keyBytes, out slotIndex);
            }

            public void WritePropertyNameUncached(Utf8JsonWriter writer, int element, Span<byte> scratch)
            {
                if (_hasNulls && _keys.IsNull(element))
                    writer.WritePropertyName(s_nullUtf8);
                else
                    WriteUtf8PropertyName(writer, _keys, element);
            }

            public string GetKeyString(int element) =>
                (_hasNulls && _keys.IsNull(element)) ? "null" : _keys.GetString(element);
        }

        private readonly struct Int32MapKeyReader : IMapKeyReader
        {
            private readonly Int32Array _keys;
            private readonly CultureInfo _culture;
            private readonly bool _hasNulls;

            public Int32MapKeyReader(Int32Array keys, CultureInfo culture)
            {
                _keys = keys;
                _culture = culture;
                _hasNulls = MayHaveNulls(keys);
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            public bool TryCacheKey(Utf8MapKeyCache cache, int element, Span<byte> scratch, out int slotIndex)
            {
                if (_hasNulls && _keys.IsNull(element))
                    return cache.TryGetOrAdd(s_nullUtf8, out slotIndex);
                Utf8Formatter.TryFormat(_keys.Values[element], scratch, out int written);
                return cache.TryGetOrAdd(scratch.Slice(0, written), out slotIndex);
            }

            public void WritePropertyNameUncached(Utf8JsonWriter writer, int element, Span<byte> scratch)
            {
                if (_hasNulls && _keys.IsNull(element))
                {
                    writer.WritePropertyName(s_nullUtf8);
                }
                else
                {
                    Utf8Formatter.TryFormat(_keys.Values[element], scratch, out int written);
                    writer.WritePropertyName(scratch.Slice(0, written));
                }
            }

            public string GetKeyString(int element) =>
                (_hasNulls && _keys.IsNull(element)) ? "null" : _keys.Values[element].ToString(_culture);
        }

        private readonly struct Int64MapKeyReader : IMapKeyReader
        {
            private readonly Int64Array _keys;
            private readonly CultureInfo _culture;
            private readonly bool _hasNulls;

            public Int64MapKeyReader(Int64Array keys, CultureInfo culture)
            {
                _keys = keys;
                _culture = culture;
                _hasNulls = MayHaveNulls(keys);
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            public bool TryCacheKey(Utf8MapKeyCache cache, int element, Span<byte> scratch, out int slotIndex)
            {
                if (_hasNulls && _keys.IsNull(element))
                    return cache.TryGetOrAdd(s_nullUtf8, out slotIndex);
                Utf8Formatter.TryFormat(_keys.Values[element], scratch, out int written);
                return cache.TryGetOrAdd(scratch.Slice(0, written), out slotIndex);
            }

            public void WritePropertyNameUncached(Utf8JsonWriter writer, int element, Span<byte> scratch)
            {
                if (_hasNulls && _keys.IsNull(element))
                {
                    writer.WritePropertyName(s_nullUtf8);
                }
                else
                {
                    Utf8Formatter.TryFormat(_keys.Values[element], scratch, out int written);
                    writer.WritePropertyName(scratch.Slice(0, written));
                }
            }

            public string GetKeyString(int element) =>
                (_hasNulls && _keys.IsNull(element)) ? "null" : _keys.Values[element].ToString(_culture);
        }

        private readonly struct BatchWriteContext
        {
            public readonly ComplexTypeSerializingStream Stream;
            public readonly CultureInfo Culture;
            public readonly bool IsGregorianCalendar;
            public readonly bool IsAsciiNegativeSign;

            public BatchWriteContext(
                ComplexTypeSerializingStream stream,
                CultureInfo culture,
                bool isGregorianCalendar,
                bool isAsciiNegativeSign)
            {
                Stream = stream;
                Culture = culture;
                IsGregorianCalendar = isGregorianCalendar;
                IsAsciiNegativeSign = isAsciiNegativeSign;
            }
        }

        private readonly struct MapEntry
        {
            public readonly int SlotIndex;
            public readonly int ElementIndex;

            public MapEntry(int slotIndex, int elementIndex)
            {
                SlotIndex = slotIndex;
                ElementIndex = elementIndex;
            }
        }

        private struct CachedMapKey
        {
            public int HashCode;
            public byte[] Utf8Bytes;
            public byte[] SortKey;
            public JsonEncodedText EncodedName;
        }

        private readonly struct CachedMapEntryComparer : IComparer<MapEntry>
        {
            private readonly CachedMapKey[] _slots;

            public CachedMapEntryComparer(CachedMapKey[] slots)
            {
                _slots = slots;
            }

            public int Compare(MapEntry left, MapEntry right)
            {
                int cmp = _slots[left.SlotIndex].SortKey.AsSpan().SequenceCompareTo(_slots[right.SlotIndex].SortKey);
                return cmp != 0 ? cmp : left.ElementIndex.CompareTo(right.ElementIndex);
            }
        }

        /// <summary>
        /// Bounded open-addressed cache mapping raw UTF-8 map key bytes to their culture-specific
        /// <see cref="SortKey"/> and pre-escaped <see cref="JsonEncodedText"/>, avoiding per-row
        /// UTF-16 decoding and ICU collation calls for repeated map keys.
        /// </summary>
        private sealed class Utf8MapKeyCache
        {
            private const int TableCapacity = 2048;
            private const int TableMask = TableCapacity - 1;
            private const int MaxEntries = 1024;
            private const int MaxCachedKeyBytes = 64;

            private readonly CachedMapKey[] _slots = new CachedMapKey[TableCapacity];
            private CompareInfo? _compareInfo;
            private int _count;

            public CachedMapKey[] Slots => _slots;

            public void EnsureCulture(CompareInfo compareInfo)
            {
                if (!ReferenceEquals(_compareInfo, compareInfo))
                {
                    if (_count > 0)
                    {
                        System.Array.Clear(_slots, 0, _slots.Length);
                        _count = 0;
                    }
                    _compareInfo = compareInfo;
                }
            }

            public bool TryGetOrAdd(ReadOnlySpan<byte> utf8Key, out int slotIndex)
            {
                if (utf8Key.Length > MaxCachedKeyBytes)
                {
                    slotIndex = -1;
                    return false;
                }

                int hash = ComputeHash(utf8Key);
                int idx = hash & TableMask;
                while (true)
                {
                    ref CachedMapKey entry = ref _slots[idx];
                    if (entry.HashCode == 0)
                    {
                        if (_count >= MaxEntries)
                        {
                            slotIndex = -1;
                            return false;
                        }

                        byte[] keyCopy = utf8Key.ToArray();
                        string decoded = Encoding.UTF8.GetString(keyCopy, 0, keyCopy.Length);
                        entry.HashCode = hash;
                        entry.Utf8Bytes = keyCopy;
                        entry.SortKey = _compareInfo!.GetSortKey(decoded, CompareOptions.None).KeyData;
                        entry.EncodedName = JsonEncodedText.Encode(decoded, s_jsonOptions.Encoder);
                        _count++;
                        slotIndex = idx;
                        return true;
                    }

                    if (entry.HashCode == hash && entry.Utf8Bytes.AsSpan().SequenceEqual(utf8Key))
                    {
                        slotIndex = idx;
                        return true;
                    }

                    idx = (idx + 1) & TableMask;
                }
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            private static int ComputeHash(ReadOnlySpan<byte> bytes)
            {
                uint hash = 2166136261u;
                for (int i = 0; i < bytes.Length; i++)
                {
                    hash = (hash ^ bytes[i]) * 16777619u;
                }
                int signed = (int)hash;
                return signed == 0 ? 1 : signed;
            }
        }

        /// <summary>
        /// Writes serialized UTF-8 JSON directly into a reusable <see cref="ArrowBuffer.Builder{Byte}"/>
        /// and copies once into a pooled 64-byte-aligned Arrow buffer on batch completion.
        /// </summary>
        private sealed class ArrowUtf8BufferWriter : IBufferWriter<byte>
        {
            private readonly ArrowBuffer.Builder<byte> _builder = new ArrowBuffer.Builder<byte>();

            public int WrittenCount => _builder.Length;

            public int Capacity => _builder.Capacity;

            public void Reset(int initialCapacity)
            {
                _builder.Clear();
                if (_builder.Capacity < initialCapacity)
                {
                    _builder.Reserve(initialCapacity);
                }
            }

            public void Advance(int count)
            {
                _builder.Resize(_builder.Length + count);
            }

            public Memory<byte> GetMemory(int sizeHint = 0)
            {
                EnsureCapacity(sizeHint);
                return _builder.Memory.Slice(_builder.Length);
            }

            public Span<byte> GetSpan(int sizeHint = 0)
            {
                EnsureCapacity(sizeHint);
                return _builder.Span.Slice(_builder.Length);
            }

            public ArrowBuffer BuildPooledBuffer()
            {
                int written = _builder.Length;
                if (written == 0)
                {
                    return ArrowBuffer.Empty;
                }

                int padded = checked((written + 63) & ~63);
                if (padded > written)
                {
                    if (_builder.Capacity < padded)
                    {
                        _builder.Reserve(padded - written);
                    }
                    _builder.Span.Slice(written, padded - written).Clear();
                    _builder.Resize(padded);
                }

                ArrowBuffer result = _builder.Build(s_memoryAllocator);
                _builder.Clear();
                return result;
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            private void EnsureCapacity(int sizeHint)
            {
                int needed = sizeHint > 0 ? sizeHint : 256;
                if (_builder.Capacity - _builder.Length < needed)
                {
                    _builder.Reserve(needed);
                }
            }
        }

        private sealed class PooledMemoryAllocator : MemoryAllocator
        {
            protected override IMemoryOwner<byte> AllocateInternal(int length, out int bytesAllocated)
            {
                if (length == 0)
                {
                    bytesAllocated = 0;
                    return EmptyMemoryOwner.Instance;
                }

                byte[] rented = ArrayPool<byte>.Shared.Rent(length);
                bytesAllocated = length;
                return new PooledMemoryOwner(rented, length);
            }
        }

        private sealed class EmptyMemoryOwner : IMemoryOwner<byte>
        {
            public static readonly EmptyMemoryOwner Instance = new EmptyMemoryOwner();
            public Memory<byte> Memory => Memory<byte>.Empty;
            public void Dispose() { }
        }

        private sealed class PooledMemoryOwner : IMemoryOwner<byte>
        {
            private byte[]? _array;
            private readonly int _length;

            public PooledMemoryOwner(byte[] array, int length)
            {
                _array = array;
                _length = length;
            }

            public Memory<byte> Memory
            {
                get
                {
                    byte[]? array = _array;
                    if (array == null)
                        throw new ObjectDisposedException(nameof(PooledMemoryOwner));
                    return new Memory<byte>(array, 0, _length);
                }
            }

            public void Dispose()
            {
                byte[]? array = Interlocked.Exchange(ref _array, null);
                if (array != null)
                {
                    ArrayPool<byte>.Shared.Return(array);
                }
            }
        }
    }
}
