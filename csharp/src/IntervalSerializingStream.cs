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
using System.Runtime.CompilerServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using AdbcDrivers.Databricks.StatementExecution;

namespace AdbcDrivers.Databricks
{
    /// <summary>
    /// Wraps an <see cref="IArrowArrayStream"/> and converts native Arrow interval and duration
    /// columns to canonical UTF-8 string columns, matching the string representation that the
    /// Thrift protocol returns:
    ///
    /// <list type="bullet">
    ///   <item>
    ///     <description>
    ///       <see cref="ArrowTypeId.Interval"/> with <see cref="IntervalUnit.YearMonth"/>
    ///       (<c>YearMonthIntervalArray</c>) → "Y-M" string,
    ///       e.g. 30 months → "2-6" (2 years, 6 months).
    ///     </description>
    ///   </item>
    ///   <item>
    ///     <description>
    ///       <see cref="ArrowTypeId.Duration"/> (<c>DurationArray</c>) → "D HH:MM:SS.nnnnnnnnn"
    ///       string, e.g. 3 days + 12 h + 30 min + 15 s → "3 12:30:15.000000000".
    ///       The conversion respects the <see cref="DurationType.Unit"/> of the column.
    ///     </description>
    ///   </item>
    /// </list>
    ///
    /// <para><strong>Why both schema and data must be converted:</strong>
    /// Unlike the JDBC driver, which returns <c>java.lang.Object</c> from <c>getObject()</c>
    /// and can freely convert a native interval value to a string without touching the declared
    /// type, <see cref="IArrowArrayStream"/> is a strongly-typed Arrow contract: the
    /// <see cref="Schema"/> and the arrays inside each <see cref="RecordBatch"/> must agree on
    /// the column type. This stream therefore changes both — the schema it exposes is already
    /// <see cref="StringType"/> (coming from the manifest via
    /// <c>TryGetSchemaFromManifest</c>), and the data arrays are converted to
    /// <see cref="StringArray"/> at read time.
    /// </para>
    ///
    /// <para><strong>Column detection:</strong>
    /// Interval columns are identified by the <c>Spark:DataType:SqlName</c> field metadata
    /// (<see cref="ColumnMetadataHelper.ArrowMetadataKey"/>) that
    /// <c>TryGetSchemaFromManifest</c> embeds when building the manifest schema.
    /// For SEA results the server may not include this key in the Arrow IPC field metadata
    /// (unlike Thrift, where the server always embeds it); by computing it from the manifest
    /// upfront we make detection consistent across all three result paths — inline, CloudFetch,
    /// and empty. The actual Arrow subtype (year-month vs. day-time) is resolved at read time
    /// by inspecting the incoming array type, not the metadata string.
    /// </para>
    /// </summary>
    internal sealed class IntervalSerializingStream : IArrowArrayStream
    {
        // Max UTF-8 length for "-178956969-11" is 13 bytes; reserve 16 for headroom.
        private const int MaxYearMonthBytes = 16;
        // Max UTF-8 length for "-106751991167300 04:00:54.000000000" (long.MinValue seconds) is 35 bytes; reserve 36.
        private const int MaxDurationBytes = 36;
        private const int EstimatedYearMonthBytesPerRow = 8;
        private const int EstimatedDurationBytesPerRow = 24;

        // Bound retained scratch builder capacity so large outlier batches are not pinned across the stream lifetime.
        private const int MaxRetainedOffsetCapacity = 65_536;
        private const int MaxRetainedByteCapacity = 512 * 1024;
        private const int MaxRetainedBitmapCapacity = 8_192;

        // 200-byte ASCII lookup table for pairs "00".."99".
        private static ReadOnlySpan<byte> TwoDigitTable =>
            "00010203040506070809101112131415161718192021222324252627282930313233343536373839404142434445464748495051525354555657585960616263646566676869707172737475767778798081828384858687888990919293949596979899"u8;

        private static ReadOnlySpan<byte> NineZeros => "000000000"u8;
        private static ReadOnlySpan<byte> SixZeros => "000000"u8;

        private readonly IArrowArrayStream _inner;
        private readonly Schema _schema;
        private readonly bool[]? _isIntervalColumn;

        // Reusable ArrowBuffer builders (each Build() copies into an independent MemoryAllocator buffer).
        private ArrowBuffer.Builder<int>? _offsetBuilder;
        private ArrowBuffer.Builder<byte>? _dataBuilder;
        private ArrowBuffer.Builder<byte>? _bitmapBuilder;
        private bool _disposed;

        public IntervalSerializingStream(IArrowArrayStream inner)
        {
            _inner = inner ?? throw new ArgumentNullException(nameof(inner));
            _schema = inner.Schema;
            _isIntervalColumn = DetectIntervalColumns(_schema);
        }

        public Schema Schema => _schema;

        public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default)
        {
            if (_isIntervalColumn == null)
            {
                return _inner.ReadNextRecordBatchAsync(cancellationToken);
            }

            ValueTask<RecordBatch?> nextBatch = _inner.ReadNextRecordBatchAsync(cancellationToken);
            if (nextBatch.IsCompletedSuccessfully)
            {
                RecordBatch? batch = nextBatch.Result;
                return new ValueTask<RecordBatch?>(batch == null ? null : ConvertColumns(batch));
            }

            return ReadNextRecordBatchSlowAsync(nextBatch);
        }

        private async ValueTask<RecordBatch?> ReadNextRecordBatchSlowAsync(ValueTask<RecordBatch?> pendingBatch)
        {
            RecordBatch? batch = await pendingBatch.ConfigureAwait(false);
            return batch == null ? null : ConvertColumns(batch);
        }

        public void Dispose()
        {
            _disposed = true;
            _offsetBuilder = null;
            _dataBuilder = null;
            _bitmapBuilder = null;
            _inner.Dispose();
        }

        /// <summary>
        /// Detects interval columns by inspecting the <c>Spark:DataType:SqlName</c> metadata
        /// on each field. Returns <c>null</c> when no interval columns exist so passthrough queries
        /// allocate nothing.
        /// </summary>
        private static bool[]? DetectIntervalColumns(Schema schema)
        {
            int count = schema.FieldsList.Count;
            bool[]? isInterval = null;
            for (int i = 0; i < count; i++)
            {
                Field field = schema.FieldsList[i];
                if (field.Metadata != null &&
                    field.Metadata.TryGetValue(ColumnMetadataHelper.ArrowMetadataKey, out string? sqlName) &&
                    sqlName != null &&
                    sqlName.StartsWith("INTERVAL", StringComparison.OrdinalIgnoreCase))
                {
                    if (isInterval == null)
                    {
                        isInterval = new bool[count];
                    }
                    isInterval[i] = true;
                }
            }
            return isInterval;
        }

        private RecordBatch ConvertColumns(RecordBatch batch)
        {
            bool[] isInterval = _isIntervalColumn!;
            IArrowArray[] arrays = new IArrowArray[batch.ColumnCount];
            for (int i = 0; i < batch.ColumnCount; i++)
            {
                arrays[i] = i < isInterval.Length && isInterval[i]
                    ? SerializeIntervalToStringArray(batch.Column(i))
                    : batch.Column(i);
            }
            return new RecordBatch(_schema, arrays, batch.Length);
        }

        private StringArray SerializeIntervalToStringArray(IArrowArray array)
        {
            int length = array.Length;
            if (length == 0)
            {
                return BuildEmptyStringArray();
            }

            if (array is YearMonthIntervalArray ymArray)
            {
                return SerializeYearMonthArray(ymArray);
            }

            if (array is DurationArray durationArray)
            {
                return SerializeDurationArray(durationArray);
            }

            // The column was detected as INTERVAL via SqlName metadata but the
            // underlying array is neither YearMonthIntervalArray nor DurationArray.
            // This should not happen in practice — the SEA server always sends native
            // interval types for INTERVAL columns — but null-fill defensively.
            return BuildAllNullStringArray(length);
        }

        private StringArray SerializeYearMonthArray(YearMonthIntervalArray ymArray)
        {
            int length = ymArray.Length;
            bool hasNullBitmap = !ymArray.NullBitmapBuffer.IsEmpty && ymArray.NullCount != 0;
            if (hasNullBitmap && ymArray.NullCount == length)
            {
                return BuildAllNullStringArray(length);
            }

            ReadOnlySpan<Apache.Arrow.Scalars.YearMonthInterval> values = ymArray.Values;
            ArrowBuffer.Builder<int> offsetBuilder = RentOffsetBuilder(length + 1);
            ArrowBuffer.Builder<byte> dataBuilder = RentDataBuilder(EstimateByteCapacity(length, EstimatedYearMonthBytesPerRow));

            offsetBuilder.Resize(length + 1);
            Span<int> offsets = offsetBuilder.Span.Slice(0, length + 1);
            int initialDataLen = Math.Max(MaxYearMonthBytes, EstimateByteCapacity(length, EstimatedYearMonthBytesPerRow));
            dataBuilder.Resize(initialDataLen);
            Span<byte> dest = dataBuilder.Span.Slice(0, dataBuilder.Length);

            int pos = 0;
            int nullCount = 0;
            offsets[0] = 0;

            if (!hasNullBitmap)
            {
                for (int i = 0; i < length; i++)
                {
                    if (pos + MaxYearMonthBytes > dest.Length)
                    {
                        dest = GrowDataBuffer(dataBuilder, pos, MaxYearMonthBytes);
                    }
                    pos += WriteYearMonthUtf8(dest.Slice(pos), values[i].Months);
                    offsets[i + 1] = pos;
                }
            }
            else
            {
                ReadOnlySpan<byte> nullBitmap = ymArray.NullBitmapBuffer.Span;
                int srcOffset = ymArray.Offset;
                for (int i = 0; i < length; i++)
                {
                    int bitIndex = srcOffset + i;
                    if ((nullBitmap[bitIndex >> 3] & (1 << (bitIndex & 7))) == 0)
                    {
                        nullCount++;
                        offsets[i + 1] = pos;
                        continue;
                    }

                    if (pos + MaxYearMonthBytes > dest.Length)
                    {
                        dest = GrowDataBuffer(dataBuilder, pos, MaxYearMonthBytes);
                    }
                    pos += WriteYearMonthUtf8(dest.Slice(pos), values[i].Months);
                    offsets[i + 1] = pos;
                }
            }

            return FinishStringArray(
                length,
                pos,
                nullCount,
                hasNullBitmap ? ymArray.NullBitmapBuffer.Span : ReadOnlySpan<byte>.Empty,
                ymArray.Offset,
                offsetBuilder,
                dataBuilder);
        }

        private StringArray SerializeDurationArray(DurationArray durationArray)
        {
            int length = durationArray.Length;
            bool hasNullBitmap = !durationArray.NullBitmapBuffer.IsEmpty && durationArray.NullCount != 0;
            if (hasNullBitmap && durationArray.NullCount == length)
            {
                return BuildAllNullStringArray(length);
            }

            TimeUnit unit = ((DurationType)durationArray.Data.DataType).Unit;
            ReadOnlySpan<long> values = durationArray.Values;
            ArrowBuffer.Builder<int> offsetBuilder = RentOffsetBuilder(length + 1);
            ArrowBuffer.Builder<byte> dataBuilder = RentDataBuilder(EstimateByteCapacity(length, EstimatedDurationBytesPerRow));

            offsetBuilder.Resize(length + 1);
            Span<int> offsets = offsetBuilder.Span.Slice(0, length + 1);
            int initialDataLen = Math.Max(MaxDurationBytes, EstimateByteCapacity(length, EstimatedDurationBytesPerRow));
            dataBuilder.Resize(initialDataLen);
            Span<byte> dest = dataBuilder.Span.Slice(0, dataBuilder.Length);

            int pos = 0;
            int nullCount = 0;
            offsets[0] = 0;

            if (!hasNullBitmap)
            {
                switch (unit)
                {
                    case TimeUnit.Second:
                        for (int i = 0; i < length; i++)
                        {
                            if (pos + MaxDurationBytes > dest.Length)
                            {
                                dest = GrowDataBuffer(dataBuilder, pos, MaxDurationBytes);
                            }
                            pos += WriteDurationSecondsUtf8(dest.Slice(pos), values[i]);
                            offsets[i + 1] = pos;
                        }
                        break;
                    case TimeUnit.Millisecond:
                        for (int i = 0; i < length; i++)
                        {
                            if (pos + MaxDurationBytes > dest.Length)
                            {
                                dest = GrowDataBuffer(dataBuilder, pos, MaxDurationBytes);
                            }
                            pos += WriteDurationMillisecondsUtf8(dest.Slice(pos), values[i]);
                            offsets[i + 1] = pos;
                        }
                        break;
                    case TimeUnit.Nanosecond:
                        for (int i = 0; i < length; i++)
                        {
                            if (pos + MaxDurationBytes > dest.Length)
                            {
                                dest = GrowDataBuffer(dataBuilder, pos, MaxDurationBytes);
                            }
                            pos += WriteDurationNanosecondsUtf8(dest.Slice(pos), values[i]);
                            offsets[i + 1] = pos;
                        }
                        break;
                    default: // Microsecond (Databricks SEA default) and unknown units
                        for (int i = 0; i < length; i++)
                        {
                            if (pos + MaxDurationBytes > dest.Length)
                            {
                                dest = GrowDataBuffer(dataBuilder, pos, MaxDurationBytes);
                            }
                            pos += WriteDurationMicrosecondsUtf8(dest.Slice(pos), values[i]);
                            offsets[i + 1] = pos;
                        }
                        break;
                }
            }
            else
            {
                ReadOnlySpan<byte> nullBitmap = durationArray.NullBitmapBuffer.Span;
                int srcOffset = durationArray.Offset;
                switch (unit)
                {
                    case TimeUnit.Second:
                        for (int i = 0; i < length; i++)
                        {
                            int bitIndex = srcOffset + i;
                            if ((nullBitmap[bitIndex >> 3] & (1 << (bitIndex & 7))) == 0)
                            {
                                nullCount++;
                                offsets[i + 1] = pos;
                                continue;
                            }
                            if (pos + MaxDurationBytes > dest.Length)
                            {
                                dest = GrowDataBuffer(dataBuilder, pos, MaxDurationBytes);
                            }
                            pos += WriteDurationSecondsUtf8(dest.Slice(pos), values[i]);
                            offsets[i + 1] = pos;
                        }
                        break;
                    case TimeUnit.Millisecond:
                        for (int i = 0; i < length; i++)
                        {
                            int bitIndex = srcOffset + i;
                            if ((nullBitmap[bitIndex >> 3] & (1 << (bitIndex & 7))) == 0)
                            {
                                nullCount++;
                                offsets[i + 1] = pos;
                                continue;
                            }
                            if (pos + MaxDurationBytes > dest.Length)
                            {
                                dest = GrowDataBuffer(dataBuilder, pos, MaxDurationBytes);
                            }
                            pos += WriteDurationMillisecondsUtf8(dest.Slice(pos), values[i]);
                            offsets[i + 1] = pos;
                        }
                        break;
                    case TimeUnit.Nanosecond:
                        for (int i = 0; i < length; i++)
                        {
                            int bitIndex = srcOffset + i;
                            if ((nullBitmap[bitIndex >> 3] & (1 << (bitIndex & 7))) == 0)
                            {
                                nullCount++;
                                offsets[i + 1] = pos;
                                continue;
                            }
                            if (pos + MaxDurationBytes > dest.Length)
                            {
                                dest = GrowDataBuffer(dataBuilder, pos, MaxDurationBytes);
                            }
                            pos += WriteDurationNanosecondsUtf8(dest.Slice(pos), values[i]);
                            offsets[i + 1] = pos;
                        }
                        break;
                    default: // Microsecond (Databricks SEA default) and unknown units
                        for (int i = 0; i < length; i++)
                        {
                            int bitIndex = srcOffset + i;
                            if ((nullBitmap[bitIndex >> 3] & (1 << (bitIndex & 7))) == 0)
                            {
                                nullCount++;
                                offsets[i + 1] = pos;
                                continue;
                            }
                            if (pos + MaxDurationBytes > dest.Length)
                            {
                                dest = GrowDataBuffer(dataBuilder, pos, MaxDurationBytes);
                            }
                            pos += WriteDurationMicrosecondsUtf8(dest.Slice(pos), values[i]);
                            offsets[i + 1] = pos;
                        }
                        break;
                }
            }

            return FinishStringArray(
                length,
                pos,
                nullCount,
                hasNullBitmap ? durationArray.NullBitmapBuffer.Span : ReadOnlySpan<byte>.Empty,
                durationArray.Offset,
                offsetBuilder,
                dataBuilder);
        }

        private StringArray FinishStringArray(
            int length,
            int dataBytesWritten,
            int nullCount,
            ReadOnlySpan<byte> sourceNullBitmap,
            int sourceOffset,
            ArrowBuffer.Builder<int> offsetBuilder,
            ArrowBuffer.Builder<byte> dataBuilder)
        {
            ArrowBuffer valueOffsetsBuffer = offsetBuilder.Build();
            ReturnOffsetBuilder(offsetBuilder);

            ArrowBuffer dataBuffer;
            if (dataBytesWritten == 0)
            {
                dataBuffer = ArrowBuffer.Empty;
            }
            else
            {
                dataBuilder.Resize(dataBytesWritten);
                dataBuffer = dataBuilder.Build();
            }
            ReturnDataBuilder(dataBuilder);

            ArrowBuffer nullBitmapBuffer = nullCount == 0
                ? ArrowBuffer.Empty
                : BuildNullBitmap(sourceNullBitmap, sourceOffset, length);

            return new StringArray(length, valueOffsetsBuffer, dataBuffer, nullBitmapBuffer, nullCount);
        }

        private ArrowBuffer BuildNullBitmap(ReadOnlySpan<byte> source, int sourceOffset, int length)
        {
            int byteCount = BitUtility.ByteCount(length);
            ArrowBuffer.Builder<byte> bitmapBuilder = RentBitmapBuilder(byteCount);
            bitmapBuilder.Resize(byteCount);
            Span<byte> dst = bitmapBuilder.Span.Slice(0, byteCount);

            int startByte = sourceOffset >> 3;
            int bitShift = sourceOffset & 7;
            if (bitShift == 0)
            {
                source.Slice(startByte, byteCount).CopyTo(dst);
            }
            else
            {
                int invShift = 8 - bitShift;
                int srcLen = source.Length;
                for (int b = 0; b < byteCount; b++)
                {
                    int srcIdx = startByte + b;
                    byte low = (byte)(source[srcIdx] >> bitShift);
                    byte high = (srcIdx + 1 < srcLen) ? (byte)(source[srcIdx + 1] << invShift) : (byte)0;
                    dst[b] = (byte)(low | high);
                }
            }

            int remBits = length & 7;
            if (remBits != 0)
            {
                dst[byteCount - 1] &= (byte)((1 << remBits) - 1);
            }

            ArrowBuffer result = bitmapBuilder.Build();
            ReturnBitmapBuilder(bitmapBuilder);
            return result;
        }

        private StringArray BuildEmptyStringArray()
        {
            ArrowBuffer.Builder<int> offsetBuilder = RentOffsetBuilder(1);
            offsetBuilder.Resize(1);
            offsetBuilder.Span[0] = 0;
            ArrowBuffer offsets = offsetBuilder.Build();
            ReturnOffsetBuilder(offsetBuilder);
            return new StringArray(0, offsets, ArrowBuffer.Empty, ArrowBuffer.Empty, 0);
        }

        private StringArray BuildAllNullStringArray(int length)
        {
            ArrowBuffer.Builder<int> offsetBuilder = RentOffsetBuilder(length + 1);
            offsetBuilder.Resize(length + 1);
            offsetBuilder.Span.Slice(0, length + 1).Clear();
            ArrowBuffer offsets = offsetBuilder.Build();
            ReturnOffsetBuilder(offsetBuilder);

            int byteCount = BitUtility.ByteCount(length);
            ArrowBuffer.Builder<byte> bitmapBuilder = RentBitmapBuilder(byteCount);
            bitmapBuilder.Resize(byteCount);
            bitmapBuilder.Span.Slice(0, byteCount).Clear();
            ArrowBuffer nullBitmap = bitmapBuilder.Build();
            ReturnBitmapBuilder(bitmapBuilder);

            return new StringArray(length, offsets, ArrowBuffer.Empty, nullBitmap, length);
        }

        private static int EstimateByteCapacity(int length, int bytesPerRow)
        {
            long estimated = (long)length * bytesPerRow;
            if (estimated < 64)
            {
                return 64;
            }
            return estimated > (int.MaxValue / 2) ? (int.MaxValue / 2) : (int)estimated;
        }

        private static Span<byte> GrowDataBuffer(ArrowBuffer.Builder<byte> builder, int currentPos, int requiredExtra)
        {
            long minRequired = (long)currentPos + requiredExtra;
            if (minRequired > int.MaxValue)
            {
                throw new OverflowException("Serialized interval string column exceeds the 2 GiB Arrow StringArray offset limit.");
            }

            long doubled = (long)builder.Length * 2;
            int newLength = (int)Math.Min(int.MaxValue, Math.Max(minRequired, doubled));
            builder.Resize(newLength);
            return builder.Span.Slice(0, builder.Length);
        }

        private ArrowBuffer.Builder<int> RentOffsetBuilder(int initialCapacity)
        {
            ArrowBuffer.Builder<int>? builder = _offsetBuilder;
            _offsetBuilder = null;
            if (builder == null)
            {
                return new ArrowBuffer.Builder<int>(initialCapacity);
            }
            builder.Clear();
            return builder;
        }

        private void ReturnOffsetBuilder(ArrowBuffer.Builder<int> builder)
        {
            if (!_disposed && builder.Capacity <= MaxRetainedOffsetCapacity)
            {
                builder.Clear();
                _offsetBuilder = builder;
            }
        }

        private ArrowBuffer.Builder<byte> RentDataBuilder(int initialCapacity)
        {
            ArrowBuffer.Builder<byte>? builder = _dataBuilder;
            _dataBuilder = null;
            if (builder == null)
            {
                return new ArrowBuffer.Builder<byte>(initialCapacity);
            }
            builder.Clear();
            return builder;
        }

        private void ReturnDataBuilder(ArrowBuffer.Builder<byte> builder)
        {
            if (!_disposed && builder.Capacity <= MaxRetainedByteCapacity)
            {
                builder.Clear();
                _dataBuilder = builder;
            }
        }

        private ArrowBuffer.Builder<byte> RentBitmapBuilder(int initialCapacity)
        {
            ArrowBuffer.Builder<byte>? builder = _bitmapBuilder;
            _bitmapBuilder = null;
            if (builder == null)
            {
                return new ArrowBuffer.Builder<byte>(initialCapacity);
            }
            builder.Clear();
            return builder;
        }

        private void ReturnBitmapBuilder(ArrowBuffer.Builder<byte> builder)
        {
            if (!_disposed && builder.Capacity <= MaxRetainedBitmapCapacity)
            {
                builder.Clear();
                _bitmapBuilder = builder;
            }
        }

        // --- UTF-8 Formatting helpers ---

        /// <summary>
        /// Writes a year-month interval (total months) as ASCII "Y-M" directly into
        /// <paramref name="dest"/> (which must have at least <see cref="MaxYearMonthBytes"/> bytes).
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static int WriteYearMonthUtf8(Span<byte> dest, int totalMonths)
        {
            int pos = 0;
            uint abs;
            if (totalMonths < 0)
            {
                dest[pos++] = (byte)'-';
                abs = unchecked((uint)(0 - totalMonths));
            }
            else
            {
                abs = (uint)totalMonths;
            }

            uint years = abs / 12u;
            uint months = abs - (years * 12u);

            pos += WriteUInt32Ascii(dest.Slice(pos), years);
            dest[pos++] = (byte)'-';
            if (months < 10u)
            {
                dest[pos++] = (byte)('0' + months);
            }
            else
            {
                dest[pos++] = (byte)'1';
                dest[pos++] = (byte)('0' + (months - 10u));
            }

            return pos;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static int WriteDurationSecondsUtf8(Span<byte> dest, long rawValue)
        {
            int pos = WriteDurationSignAndDays(dest, rawValue, out ulong abs);
            ulong days = abs / 86_400UL;
            int remainderSeconds = (int)(abs - (days * 86_400UL));

            pos += WriteUInt64Ascii(dest.Slice(pos), days);
            Span<byte> suffix = dest.Slice(pos, 19);
            WriteHmsDot(suffix, remainderSeconds);
            NineZeros.CopyTo(suffix.Slice(10));
            return pos + 19;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static int WriteDurationMillisecondsUtf8(Span<byte> dest, long rawValue)
        {
            int pos = WriteDurationSignAndDays(dest, rawValue, out ulong abs);
            ulong wholeSeconds = abs / 1_000UL;
            int subMs = (int)(abs - (wholeSeconds * 1_000UL));
            ulong days = wholeSeconds / 86_400UL;
            int remainderSeconds = (int)(wholeSeconds - (days * 86_400UL));

            pos += WriteUInt64Ascii(dest.Slice(pos), days);
            Span<byte> suffix = dest.Slice(pos, 19);
            WriteHmsDot(suffix, remainderSeconds);

            int d0 = subMs / 100;
            int lo = (subMs - (d0 * 100)) * 2;
            ReadOnlySpan<byte> table = TwoDigitTable;
            suffix[10] = (byte)('0' + d0);
            suffix[11] = table[lo];
            suffix[12] = table[lo + 1];
            SixZeros.CopyTo(suffix.Slice(13));
            return pos + 19;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static int WriteDurationMicrosecondsUtf8(Span<byte> dest, long rawValue)
        {
            int pos = WriteDurationSignAndDays(dest, rawValue, out ulong abs);
            ulong wholeSeconds = abs / 1_000_000UL;
            int subUs = (int)(abs - (wholeSeconds * 1_000_000UL));
            ulong days = wholeSeconds / 86_400UL;
            int remainderSeconds = (int)(wholeSeconds - (days * 86_400UL));

            pos += WriteUInt64Ascii(dest.Slice(pos), days);
            Span<byte> suffix = dest.Slice(pos, 19);
            WriteHmsDot(suffix, remainderSeconds);

            int hi = subUs / 10_000;
            int rem = subUs - (hi * 10_000);
            int mid = rem / 100;
            int lo = rem - (mid * 100);
            int i0 = hi * 2;
            int i1 = mid * 2;
            int i2 = lo * 2;
            ReadOnlySpan<byte> table = TwoDigitTable;
            suffix[10] = table[i0];
            suffix[11] = table[i0 + 1];
            suffix[12] = table[i1];
            suffix[13] = table[i1 + 1];
            suffix[14] = table[i2];
            suffix[15] = table[i2 + 1];
            suffix[16] = (byte)'0';
            suffix[17] = (byte)'0';
            suffix[18] = (byte)'0';
            return pos + 19;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static int WriteDurationNanosecondsUtf8(Span<byte> dest, long rawValue)
        {
            int pos = WriteDurationSignAndDays(dest, rawValue, out ulong abs);
            ulong wholeSeconds = abs / 1_000_000_000UL;
            int subNs = (int)(abs - (wholeSeconds * 1_000_000_000UL));
            ulong days = wholeSeconds / 86_400UL;
            int remainderSeconds = (int)(wholeSeconds - (days * 86_400UL));

            pos += WriteUInt64Ascii(dest.Slice(pos), days);
            Span<byte> suffix = dest.Slice(pos, 19);
            WriteHmsDot(suffix, remainderSeconds);

            int top = subNs / 1_000_000;
            int low6 = subNs - (top * 1_000_000);
            int d0 = top / 100;
            int iTop = (top - (d0 * 100)) * 2;
            int hi = low6 / 10_000;
            int rem = low6 - (hi * 10_000);
            int mid = rem / 100;
            int lo = rem - (mid * 100);
            int i0 = hi * 2;
            int i1 = mid * 2;
            int i2 = lo * 2;
            ReadOnlySpan<byte> table = TwoDigitTable;
            suffix[10] = (byte)('0' + d0);
            suffix[11] = table[iTop];
            suffix[12] = table[iTop + 1];
            suffix[13] = table[i0];
            suffix[14] = table[i0 + 1];
            suffix[15] = table[i1];
            suffix[16] = table[i1 + 1];
            suffix[17] = table[i2];
            suffix[18] = table[i2 + 1];
            return pos + 19;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static int WriteDurationSignAndDays(Span<byte> dest, long rawValue, out ulong abs)
        {
            // Derive (wholeSeconds, subNanos) directly in the source unit to avoid intermediate
            // nanosecond overflow. Preserve the long.MinValue clamp to long.MaxValue.
            if (rawValue < 0)
            {
                dest[0] = (byte)'-';
                abs = rawValue == long.MinValue ? (ulong)long.MaxValue : (ulong)(-rawValue);
                return 1;
            }

            abs = (ulong)rawValue;
            return 0;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static void WriteHmsDot(Span<byte> suffix, int remainderSeconds)
        {
            int hours = remainderSeconds / 3600;
            int rem = remainderSeconds - (hours * 3600);
            int minutes = rem / 60;
            int seconds = rem - (minutes * 60);

            int hi = hours * 2;
            int mi = minutes * 2;
            int si = seconds * 2;
            ReadOnlySpan<byte> table = TwoDigitTable;

            suffix[0] = (byte)' ';
            suffix[1] = table[hi];
            suffix[2] = table[hi + 1];
            suffix[3] = (byte)':';
            suffix[4] = table[mi];
            suffix[5] = table[mi + 1];
            suffix[6] = (byte)':';
            suffix[7] = table[si];
            suffix[8] = table[si + 1];
            suffix[9] = (byte)'.';
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static int WriteUInt32Ascii(Span<byte> dest, uint value)
        {
            if (value < 10u)
            {
                dest[0] = (byte)('0' + value);
                return 1;
            }
            if (value < 100u)
            {
                int idx = (int)value * 2;
                ReadOnlySpan<byte> table = TwoDigitTable;
                dest[0] = table[idx];
                dest[1] = table[idx + 1];
                return 2;
            }
            if (value < 1000u)
            {
                uint d0 = value / 100u;
                int idx = (int)(value - (d0 * 100u)) * 2;
                ReadOnlySpan<byte> table = TwoDigitTable;
                dest[0] = (byte)('0' + d0);
                dest[1] = table[idx];
                dest[2] = table[idx + 1];
                return 3;
            }

            return WriteUInt32AsciiSlow(dest, value);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static int WriteUInt32AsciiSlow(Span<byte> dest, uint value)
        {
            Span<byte> tmp = stackalloc byte[10];
            int pos = 10;
            ReadOnlySpan<byte> digits = TwoDigitTable;
            while (value >= 100u)
            {
                uint q = value / 100u;
                int rem = (int)(value - (q * 100u));
                value = q;
                int idx = rem * 2;
                pos -= 2;
                tmp[pos] = digits[idx];
                tmp[pos + 1] = digits[idx + 1];
            }
            if (value >= 10u)
            {
                int idx = (int)value * 2;
                pos -= 2;
                tmp[pos] = digits[idx];
                tmp[pos + 1] = digits[idx + 1];
            }
            else
            {
                tmp[--pos] = (byte)('0' + value);
            }

            int len = 10 - pos;
            tmp.Slice(pos, len).CopyTo(dest);
            return len;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static int WriteUInt64Ascii(Span<byte> dest, ulong value)
        {
            if (value < 10UL)
            {
                dest[0] = (byte)('0' + value);
                return 1;
            }
            if (value < 100UL)
            {
                int idx = (int)value * 2;
                ReadOnlySpan<byte> table = TwoDigitTable;
                dest[0] = table[idx];
                dest[1] = table[idx + 1];
                return 2;
            }
            if (value < 1000UL)
            {
                ulong d0 = value / 100UL;
                int idx = (int)(value - (d0 * 100UL)) * 2;
                ReadOnlySpan<byte> table = TwoDigitTable;
                dest[0] = (byte)('0' + d0);
                dest[1] = table[idx];
                dest[2] = table[idx + 1];
                return 3;
            }

            return WriteUInt64AsciiSlow(dest, value);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static int WriteUInt64AsciiSlow(Span<byte> dest, ulong value)
        {
            Span<byte> tmp = stackalloc byte[20];
            int pos = 20;
            ReadOnlySpan<byte> digits = TwoDigitTable;
            while (value >= 100UL)
            {
                ulong q = value / 100UL;
                int rem = (int)(value - (q * 100UL));
                value = q;
                int idx = rem * 2;
                pos -= 2;
                tmp[pos] = digits[idx];
                tmp[pos + 1] = digits[idx + 1];
            }
            if (value >= 10UL)
            {
                int idx = (int)value * 2;
                pos -= 2;
                tmp[pos] = digits[idx];
                tmp[pos + 1] = digits[idx + 1];
            }
            else
            {
                tmp[--pos] = (byte)('0' + value);
            }

            int len = 20 - pos;
            tmp.Slice(pos, len).CopyTo(dest);
            return len;
        }

        // --- String formatting helpers (shared with ComplexTypeSerializingStream and unit tests) ---

        /// <summary>
        /// Formats a year-month interval (total months) as "Y-M", matching the Thrift output.
        /// Example: 30 months → "2-6"
        /// </summary>
        internal static string FormatYearMonth(int totalMonths)
        {
#if NET8_0_OR_GREATER
            Span<byte> buffer = stackalloc byte[MaxYearMonthBytes];
            int written = WriteYearMonthUtf8(buffer, totalMonths);
            return Encoding.ASCII.GetString(buffer.Slice(0, written));
#else
            byte[] buffer = new byte[MaxYearMonthBytes];
            int written = WriteYearMonthUtf8(buffer, totalMonths);
            return Encoding.ASCII.GetString(buffer, 0, written);
#endif
        }

        /// <summary>
        /// Formats a duration value as "D HH:MM:SS.nnnnnnnnn", matching the Thrift output.
        /// Example: 3 days + 12 h + 30 min + 15 s 500 ms → "3 12:30:15.500000000"
        /// The <paramref name="unit"/> determines how to interpret <paramref name="rawValue"/>.
        /// </summary>
        internal static string FormatDuration(long rawValue, TimeUnit unit)
        {
#if NET8_0_OR_GREATER
            Span<byte> buffer = stackalloc byte[MaxDurationBytes];
            int written = WriteDurationUtf8(buffer, rawValue, unit);
            return Encoding.ASCII.GetString(buffer.Slice(0, written));
#else
            byte[] buffer = new byte[MaxDurationBytes];
            int written = WriteDurationUtf8(buffer, rawValue, unit);
            return Encoding.ASCII.GetString(buffer, 0, written);
#endif
        }

        internal static int WriteDurationUtf8(Span<byte> dest, long rawValue, TimeUnit unit)
        {
            switch (unit)
            {
                case TimeUnit.Second:
                    return WriteDurationSecondsUtf8(dest, rawValue);
                case TimeUnit.Millisecond:
                    return WriteDurationMillisecondsUtf8(dest, rawValue);
                case TimeUnit.Nanosecond:
                    return WriteDurationNanosecondsUtf8(dest, rawValue);
                default: // Microsecond (Databricks SEA default) and unknown units
                    return WriteDurationMicrosecondsUtf8(dest, rawValue);
            }
        }
    }
}
