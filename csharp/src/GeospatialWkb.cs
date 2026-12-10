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
using System.Buffers;
using System.Buffers.Binary;
using System.Buffers.Text;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text;

namespace AdbcDrivers.Databricks
{
    /// <summary>
    /// Decodes the OGC/ISO WKB emitted by Reyden and renders WKT.
    /// The SRID is intentionally not read from WKB: Reyden carries it in the sibling
    /// <c>srid</c> Arrow field.
    /// </summary>
    internal static class GeospatialWkb
    {
        internal const uint EwkbZFlag = 0x80000000;
        internal const uint EwkbMFlag = 0x40000000;
        internal const uint EwkbSridFlag = 0x20000000;
        private const uint EwkbBboxFlag = 0x10000000;

        /// <summary>
        /// Reusable pooled byte buffer for writing WKB, EWKB, or UTF-8 WKT/EWKT without
        /// per-row heap allocations.
        /// </summary>
        internal struct PooledByteWriter : IDisposable
        {
            private byte[]? _buffer;
            private int _length;

            internal PooledByteWriter(int initialCapacity)
            {
                _buffer = ArrayPool<byte>.Shared.Rent(initialCapacity);
                _length = 0;
            }

            internal int Length => _length;

            internal ReadOnlySpan<byte> WrittenSpan =>
                _buffer == null ? ReadOnlySpan<byte>.Empty : new ReadOnlySpan<byte>(_buffer, 0, _length);

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            internal void Reset() => _length = 0;

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            internal Span<byte> GetSpan(int sizeHint)
            {
                EnsureCapacity(sizeHint);
                return new Span<byte>(_buffer!, _length, _buffer!.Length - _length);
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            internal void Advance(int count) => _length += count;

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            internal void WriteByte(byte value)
            {
                if (_buffer == null || _length >= _buffer.Length)
                    Grow(1);
                _buffer![_length++] = value;
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            internal void Write(ReadOnlySpan<byte> bytes)
            {
                if (bytes.Length == 0)
                    return;
                EnsureCapacity(bytes.Length);
                bytes.CopyTo(new Span<byte>(_buffer!, _length, bytes.Length));
                _length += bytes.Length;
            }

            internal void WriteRepeated(byte value, int count)
            {
                if (count <= 0)
                    return;
                EnsureCapacity(count);
                new Span<byte>(_buffer!, _length, count).Fill(value);
                _length += count;
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            internal void WriteUInt32LittleEndian(uint value)
            {
                EnsureCapacity(sizeof(uint));
                BinaryPrimitives.WriteUInt32LittleEndian(new Span<byte>(_buffer!, _length, sizeof(uint)), value);
                _length += sizeof(uint);
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            internal void WriteDoubleLittleEndian(double value)
            {
                EnsureCapacity(sizeof(double));
                BinaryPrimitives.WriteInt64LittleEndian(
                    new Span<byte>(_buffer!, _length, sizeof(double)),
                    BitConverter.DoubleToInt64Bits(value));
                _length += sizeof(double);
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            internal void PatchUInt32LittleEndian(int position, uint value)
            {
                BinaryPrimitives.WriteUInt32LittleEndian(new Span<byte>(_buffer!, position, sizeof(uint)), value);
            }

            internal byte[] ToArray()
            {
                if (_length == 0)
                    return System.Array.Empty<byte>();
                byte[] result = new byte[_length];
                Buffer.BlockCopy(_buffer!, 0, result, 0, _length);
                return result;
            }

            internal string ToUtf8String()
            {
                if (_length == 0)
                    return string.Empty;
                return Encoding.UTF8.GetString(_buffer!, 0, _length);
            }

            public void Dispose()
            {
                byte[]? buffer = _buffer;
                if (buffer != null)
                {
                    _buffer = null;
                    _length = 0;
                    ArrayPool<byte>.Shared.Return(buffer);
                }
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            private void EnsureCapacity(int additional)
            {
                if (_buffer == null || _buffer.Length - _length < additional)
                    Grow(additional);
            }

            [MethodImpl(MethodImplOptions.NoInlining)]
            private void Grow(int additional)
            {
                int required = checked(_length + additional);
                int currentLength = _buffer?.Length ?? 0;
                int newCapacity = currentLength == 0 ? 256 : currentLength;
                while (newCapacity < required)
                {
                    newCapacity = newCapacity <= int.MaxValue / 2 ? newCapacity * 2 : required;
                }
                byte[] next = ArrayPool<byte>.Shared.Rent(newCapacity);
                if (_buffer != null)
                {
                    if (_length > 0)
                        Buffer.BlockCopy(_buffer, 0, next, 0, _length);
                    ArrayPool<byte>.Shared.Return(_buffer);
                }
                _buffer = next;
            }
        }

        internal static string ToWkt(ReadOnlySpan<byte> wkb)
        {
            PooledByteWriter writer = new PooledByteWriter(Math.Max(64, wkb.Length * 2));
            try
            {
                WriteWktUtf8(wkb, ref writer);
                return writer.ToUtf8String();
            }
            finally
            {
                writer.Dispose();
            }
        }

        internal static void WriteEwktUtf8(ReadOnlySpan<byte> wkb, int srid, ref PooledByteWriter output)
        {
            if (srid != 0)
            {
                output.Write("SRID="u8);
                Span<byte> sridSpan = output.GetSpan(12);
                if (!Utf8Formatter.TryFormat(srid, sridSpan, out int written))
                    throw new InvalidOperationException("Failed to format SRID.");
                output.Advance(written);
                output.WriteByte((byte)';');
            }

            WriteWktUtf8(wkb, ref output);
        }

        internal static void WriteWktUtf8(ReadOnlySpan<byte> wkb, ref PooledByteWriter output)
        {
            new WkbWktWriter(wkb).Write(ref output);
        }

        /// <summary>
        /// Parses server-rendered WKT / EWKT and emits the same strict, little-endian
        /// OGC/ISO WKB representation used by Reyden. The SRID is returned separately
        /// because the Arrow representation stores it in a sibling field, not in WKB.
        /// </summary>
        internal static byte[] ToWkb(string ewkt, int defaultSrid, out int srid)
        {
            if (string.IsNullOrEmpty(ewkt))
                throw new FormatException("Empty WKT / EWKT value");

            int maxBytes = Encoding.UTF8.GetMaxByteCount(ewkt.Length);
            byte[]? rented = null;
#if NET8_0_OR_GREATER
            Span<byte> utf8Buffer = maxBytes <= 512
                ? stackalloc byte[maxBytes]
                : (rented = ArrayPool<byte>.Shared.Rent(maxBytes));

            PooledByteWriter output = new PooledByteWriter(64);
            try
            {
                int byteCount = Encoding.UTF8.GetBytes(ewkt.AsSpan(), utf8Buffer);
                WriteWkbFromEwkt(utf8Buffer.Slice(0, byteCount), defaultSrid, embedEwkb: false, out srid, ref output);
                return output.ToArray();
            }
            finally
            {
                output.Dispose();
                if (rented != null)
                    ArrayPool<byte>.Shared.Return(rented);
            }
#else
            rented = ArrayPool<byte>.Shared.Rent(maxBytes);
            PooledByteWriter output = new PooledByteWriter(64);
            try
            {
                int byteCount = Encoding.UTF8.GetBytes(ewkt, 0, ewkt.Length, rented, 0);
                WriteWkbFromEwkt(new ReadOnlySpan<byte>(rented, 0, byteCount), defaultSrid, embedEwkb: false, out srid, ref output);
                return output.ToArray();
            }
            finally
            {
                output.Dispose();
                ArrayPool<byte>.Shared.Return(rented);
            }
#endif
        }

        internal static void WriteWkbFromEwkt(
            ReadOnlySpan<byte> utf8Ewkt,
            int defaultSrid,
            bool embedEwkb,
            out int srid,
            ref PooledByteWriter output)
        {
            int start = 0;
            SkipWhitespace(utf8Ewkt, ref start);
            if (start >= utf8Ewkt.Length)
                throw new FormatException("Empty WKT / EWKT value");

            srid = defaultSrid;
            int p = start;
            if (utf8Ewkt.Length - p >= 4
                && (utf8Ewkt[p] | 0x20) == (byte)'s'
                && (utf8Ewkt[p + 1] | 0x20) == (byte)'r'
                && (utf8Ewkt[p + 2] | 0x20) == (byte)'i'
                && (utf8Ewkt[p + 3] | 0x20) == (byte)'d')
            {
                p += 4;
                SkipWhitespace(utf8Ewkt, ref p);
                if (p < utf8Ewkt.Length && utf8Ewkt[p] == (byte)'=')
                {
                    p++;
                    SkipWhitespace(utf8Ewkt, ref p);
                    int sridStart = p;
                    if (p < utf8Ewkt.Length && (utf8Ewkt[p] == (byte)'+' || utf8Ewkt[p] == (byte)'-'))
                        p++;
                    int digitsStart = p;
                    while (p < utf8Ewkt.Length && (uint)(utf8Ewkt[p] - (byte)'0') <= 9u)
                        p++;
                    if (p > digitsStart)
                    {
                        int sridEnd = p;
                        SkipWhitespace(utf8Ewkt, ref p);
                        if (p < utf8Ewkt.Length && utf8Ewkt[p] == (byte)';')
                        {
                            p++;
                            SkipWhitespace(utf8Ewkt, ref p);
                            if (p < utf8Ewkt.Length)
                            {
                                ReadOnlySpan<byte> sridSlice = utf8Ewkt.Slice(sridStart, sridEnd - sridStart);
                                ReadOnlySpan<byte> parseSlice = sridSlice[0] == (byte)'+'
                                    ? sridSlice.Slice(1)
                                    : sridSlice;
                                if (!Utf8Parser.TryParse(parseSlice, out int parsedSrid, out int consumed)
                                    || consumed != parseSlice.Length)
                                {
                                    throw new FormatException(
                                        $"Invalid EWKT SRID '{GeospatialWktReader.DecodeUtf8(sridSlice)}'");
                                }
                                srid = parsedSrid;
                                start = p;
                            }
                        }
                    }
                }
            }

            GeospatialWktReader.Read(utf8Ewkt.Slice(start), ref output, embedEwkb, srid);
        }

        /// <summary>
        /// Converts ISO/OGC WKB dimensional type offsets to EWKB flags at every
        /// geometry header and embeds the row's sibling SRID in the outer header.
        /// </summary>
        internal static byte[] ToEwkb(ReadOnlySpan<byte> wkb, int srid)
        {
            byte[] output = new byte[checked(wkb.Length + sizeof(uint))];
            WriteEwkb(wkb, srid, output);
            return output;
        }

        internal static void WriteEwkb(ReadOnlySpan<byte> wkb, int srid, Span<byte> output)
        {
            new WkbToEwkbRewriter(wkb, output).Rewrite(srid);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static void SkipWhitespace(ReadOnlySpan<byte> utf8, ref int offset)
        {
            while (offset < utf8.Length)
            {
                byte b = utf8[offset];
                if (b == (byte)' ' || (b >= (byte)'\t' && b <= (byte)'\r'))
                {
                    offset++;
                }
                else if (b >= 0x80 && GeospatialWktReader.IsUnicodeWhitespace(utf8, offset, out int charBytes))
                {
                    offset += charBytes;
                }
                else
                {
                    break;
                }
            }
        }

        private readonly struct WkbType
        {
            internal WkbType(uint baseType, int dimensions, uint ewkbFlags)
            {
                BaseType = baseType;
                Dimensions = dimensions;
                EwkbFlags = ewkbFlags;
            }

            internal uint BaseType { get; }

            internal int Dimensions { get; }

            internal uint EwkbFlags { get; }
        }

        // Render directly from the validated WKB structure into UTF-8 bytes.
        // This retains explicit dimensions on empty members without allocating a geometry object tree.
        private ref struct WkbWktWriter
        {
            private readonly ReadOnlySpan<byte> _input;
            private int _offset;

            internal WkbWktWriter(ReadOnlySpan<byte> input)
            {
                _input = input;
                _offset = 0;
            }

            internal void Write(ref PooledByteWriter output)
            {
                WriteGeometry(tagged: true, ref output);
                if (_offset != _input.Length)
                {
                    throw new FormatException(
                        $"Malformed WKB: {_input.Length - _offset} trailing bytes");
                }
            }

            private uint WriteGeometry(bool tagged, ref PooledByteWriter output)
            {
                if (_input.Length - _offset < 5)
                    throw new FormatException("Malformed WKB: geometry header is truncated");

                byte byteOrder = _input[_offset++];
                if (byteOrder > 1)
                    throw new FormatException($"Malformed WKB: invalid byte order {byteOrder}");
                bool littleEndian = byteOrder == 1;
                uint rawType = ReadUInt32(littleEndian);
                WkbType isoType = DecodeIsoWkbType(
                    rawType & ~(EwkbZFlag | EwkbMFlag | EwkbSridFlag));
                uint flags = isoType.EwkbFlags | (rawType & (EwkbZFlag | EwkbMFlag));
                bool hasZ = (flags & EwkbZFlag) != 0;
                bool hasM = (flags & EwkbMFlag) != 0;
                WkbType type = new WkbType(isoType.BaseType, 2 + (hasZ ? 1 : 0) + (hasM ? 1 : 0), flags);
                if ((rawType & EwkbSridFlag) != 0)
                    ReadUInt32(littleEndian);

                switch (type.BaseType)
                {
                    case 1: // POINT
                        {
                            double x = ReadDouble(littleEndian);
                            double y = ReadDouble(littleEndian);
                            double z = hasZ ? ReadDouble(littleEndian) : 0;
                            double m = hasM ? ReadDouble(littleEndian) : 0;
                            bool empty = double.IsNaN(x) && double.IsNaN(y);
                            WriteTag(type, tagged, empty, ref output);
                            if (empty)
                            {
                                output.Write("EMPTY"u8);
                            }
                            else
                            {
                                output.WriteByte((byte)'(');
                                WriteCoordinate(x, y, z, m, hasZ, hasM, ref output);
                                output.WriteByte((byte)')');
                            }
                            break;
                        }
                    case 2: // LINESTRING
                        {
                            uint points = ReadUInt32(littleEndian);
                            if (points == 1)
                            {
                                throw new FormatException(
                                    "Malformed WKB: linestring must contain zero or at least two points");
                            }
                            WriteTag(type, tagged, points == 0, ref output);
                            WriteSequenceBody(points, littleEndian, hasZ, hasM, ref output);
                            break;
                        }
                    case 3: // POLYGON
                        {
                            uint rings = ReadUInt32(littleEndian);
                            WriteTag(type, tagged, rings == 0, ref output);
                            if (rings == 0)
                            {
                                output.Write("EMPTY"u8);
                                break;
                            }
                            output.WriteByte((byte)'(');
                            for (uint ring = 0; ring < rings; ring++)
                            {
                                if (ring != 0)
                                    output.WriteByte((byte)',');
                                uint points = ReadUInt32(littleEndian);
                                if (points < 4)
                                {
                                    throw new FormatException(
                                        "Malformed WKB: polygon ring must contain at least four points");
                                }
                                WriteSequenceBody(
                                    points,
                                    littleEndian,
                                    hasZ,
                                    hasM,
                                    ref output,
                                    requireClosed: true);
                            }
                            output.WriteByte((byte)')');
                            break;
                        }
                    case 4: // MULTIPOINT
                    case 5: // MULTILINESTRING
                    case 6: // MULTIPOLYGON
                    case 7: // GEOMETRYCOLLECTION
                        {
                            uint children = ReadUInt32(littleEndian);
                            WriteTag(type, tagged, children == 0, ref output);
                            if (children == 0)
                            {
                                output.Write("EMPTY"u8);
                                break;
                            }
                            output.WriteByte((byte)'(');
                            for (uint child = 0; child < children; child++)
                            {
                                if (child != 0)
                                    output.WriteByte((byte)',');
                                uint childType = WriteGeometry(tagged: type.BaseType == 7, ref output);
                                if (type.BaseType != 7 && childType != type.BaseType - 3)
                                {
                                    throw new FormatException(
                                        $"Malformed WKB: geometry type {type.BaseType} "
                                        + $"contains child type {childType}");
                                }
                            }
                            output.WriteByte((byte)')');
                            break;
                        }
                    default:
                        throw new FormatException("Unsupported WKB geometry type");
                }

                return type.BaseType;
            }

            private static void WriteTag(WkbType type, bool tagged, bool empty, ref PooledByteWriter output)
            {
                if (!tagged)
                    return;

                output.Write(TypeNameUtf8(type.BaseType));
                bool hasZ = (type.EwkbFlags & EwkbZFlag) != 0;
                bool hasM = (type.EwkbFlags & EwkbMFlag) != 0;
                if (hasZ)
                    output.Write(hasM ? " ZM"u8 : " Z"u8);
                else if (hasM)
                    output.Write(" M"u8);
                if (hasZ || hasM || empty)
                    output.WriteByte((byte)' ');
            }

            private void WriteSequenceBody(
                uint points,
                bool littleEndian,
                bool hasZ,
                bool hasM,
                ref PooledByteWriter output,
                bool requireClosed = false)
            {
                if (points == 0)
                {
                    output.Write("EMPTY"u8);
                    return;
                }
                output.WriteByte((byte)'(');
                double firstX = 0;
                double firstY = 0;
                double lastX = 0;
                double lastY = 0;
                for (uint i = 0; i < points; i++)
                {
                    if (i != 0)
                        output.WriteByte((byte)',');
                    double x = ReadDouble(littleEndian);
                    double y = ReadDouble(littleEndian);
                    double z = hasZ ? ReadDouble(littleEndian) : 0;
                    double m = hasM ? ReadDouble(littleEndian) : 0;
                    if (i == 0)
                    {
                        firstX = x;
                        firstY = y;
                    }
                    lastX = x;
                    lastY = y;
                    WriteCoordinate(x, y, z, m, hasZ, hasM, ref output);
                }
                output.WriteByte((byte)')');
                if (requireClosed && (firstX != lastX || firstY != lastY))
                    throw new FormatException("Malformed WKB: polygon ring is not closed");
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            private static void WriteCoordinate(
                double x,
                double y,
                double z,
                double m,
                bool hasZ,
                bool hasM,
                ref PooledByteWriter output)
            {
                WriteOrdinate(x, ref output);
                output.WriteByte((byte)' ');
                WriteOrdinate(y, ref output);
                if (hasZ)
                {
                    output.WriteByte((byte)' ');
                    WriteOrdinate(z, ref output);
                }
                if (hasM)
                {
                    output.WriteByte((byte)' ');
                    WriteOrdinate(m, ref output);
                }
            }

            private static void WriteOrdinate(double value, ref PooledByteWriter output)
            {
                if (double.IsNaN(value))
                {
                    output.Write("NaN"u8);
                    return;
                }
                if (double.IsInfinity(value))
                {
                    output.Write(value < 0 ? "-Inf"u8 : "Inf"u8);
                    return;
                }

                Span<byte> formatted = stackalloc byte[32];
                int len;
#if NET8_0_OR_GREATER
                // .NET Core 3.0+ guarantees round-trip formatting for "R" directly to UTF-8.
                if (!value.TryFormat(formatted, out len, "R", CultureInfo.InvariantCulture))
                    throw new InvalidOperationException("Formatted double exceeded 32-byte buffer.");
#else
                string text = value.ToString("R", CultureInfo.InvariantCulture);
                // Older .NET Framework runtimes occasionally need G17 to round-trip
                // a double even when the R format is requested.
                if (!double.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out double parsed)
                    || parsed != value)
                {
                    text = value.ToString("G17", CultureInfo.InvariantCulture);
                }
                len = text.Length;
                for (int i = 0; i < len; i++)
                    formatted[i] = (byte)text[i];
#endif

                ReadOnlySpan<byte> span = formatted.Slice(0, len);
                int exponentIndex = span.IndexOf((byte)'E');
                if (exponentIndex < 0)
                {
                    output.Write(span);
                    return;
                }

                // Expand scientific notation without rounding or imposing a fixed
                // decimal precision, including for subnormal coordinates.
                ReadOnlySpan<byte> expSlice = span.Slice(exponentIndex + 1);
                if (expSlice.Length > 0 && expSlice[0] == (byte)'+')
                    expSlice = expSlice.Slice(1);
                if (!Utf8Parser.TryParse(expSlice, out int exponent, out int expConsumed)
                    || expConsumed != expSlice.Length)
                {
                    throw new FormatException("Malformed scientific exponent");
                }

                int start = span[0] == (byte)'-' ? 1 : 0;
                ReadOnlySpan<byte> mantissa = span.Slice(start, exponentIndex - start);
                int decimalIndex = mantissa.IndexOf((byte)'.');
                int decimalPosition = (decimalIndex < 0 ? mantissa.Length : decimalIndex) + exponent;

                // Collect mantissa digits without the decimal point into a tiny stack buffer.
                Span<byte> digits = stackalloc byte[32];
                int digitCount = 0;
                for (int i = 0; i < mantissa.Length; i++)
                {
                    byte b = mantissa[i];
                    if (b != (byte)'.')
                        digits[digitCount++] = b;
                }
                ReadOnlySpan<byte> digitSpan = digits.Slice(0, digitCount);

                if (start != 0)
                    output.WriteByte((byte)'-');
                if (decimalPosition <= 0)
                {
                    output.Write("0."u8);
                    output.WriteRepeated((byte)'0', -decimalPosition);
                    output.Write(digitSpan);
                }
                else if (decimalPosition >= digitCount)
                {
                    output.Write(digitSpan);
                    output.WriteRepeated((byte)'0', decimalPosition - digitCount);
                }
                else
                {
                    output.Write(digitSpan.Slice(0, decimalPosition));
                    output.WriteByte((byte)'.');
                    output.Write(digitSpan.Slice(decimalPosition));
                }
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            private uint ReadUInt32(bool littleEndian)
            {
                if (_input.Length - _offset < sizeof(uint))
                    throw new FormatException("Malformed WKB: truncated uint32");
                uint value = GeospatialWkb.ReadUInt32(
                    _input.Slice(_offset, sizeof(uint)), littleEndian);
                _offset += sizeof(uint);
                return value;
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            private double ReadDouble(bool littleEndian)
            {
                if (_input.Length - _offset < sizeof(double))
                    throw new FormatException("Malformed WKB: truncated coordinate");
                ulong bits = GeospatialWkb.ReadUInt64(
                    _input.Slice(_offset, sizeof(double)),
                    littleEndian);
                _offset += sizeof(double);
                return BitConverter.Int64BitsToDouble(unchecked((long)bits));
            }

            private static ReadOnlySpan<byte> TypeNameUtf8(uint baseType)
            {
                switch (baseType)
                {
                    case 1: return "POINT"u8;
                    case 2: return "LINESTRING"u8;
                    case 3: return "POLYGON"u8;
                    case 4: return "MULTIPOINT"u8;
                    case 5: return "MULTILINESTRING"u8;
                    case 6: return "MULTIPOLYGON"u8;
                    case 7: return "GEOMETRYCOLLECTION"u8;
                    default: throw new FormatException("Unsupported WKB geometry type");
                }
            }
        }

        private ref struct WkbToEwkbRewriter
        {
            private readonly ReadOnlySpan<byte> _input;
            private readonly Span<byte> _output;
            private int _offset;
            private int _outputOffset;

            internal WkbToEwkbRewriter(ReadOnlySpan<byte> input, Span<byte> output)
            {
                _input = input;
                _output = output;
                _offset = 0;
                _outputOffset = 0;
            }

            internal void Rewrite(int srid)
            {
                RewriteGeometry(includeSrid: true, srid);
                if (_offset != _input.Length)
                {
                    throw new FormatException(
                        $"Malformed WKB: {_input.Length - _offset} trailing bytes");
                }
                if (_outputOffset != _output.Length)
                    throw new InvalidOperationException("Internal EWKB output length mismatch");
            }

            private uint RewriteGeometry(bool includeSrid, int srid)
            {
                if (_input.Length - _offset < 5)
                    throw new FormatException("Malformed WKB: geometry header is truncated");

                byte byteOrder = _input[_offset++];
                bool littleEndian;
                switch (byteOrder)
                {
                    case 0:
                        littleEndian = false;
                        break;
                    case 1:
                        littleEndian = true;
                        break;
                    default:
                        throw new FormatException(
                            $"Malformed WKB: invalid byte order {byteOrder}");
                }

                WkbType type = DecodeIsoWkbType(ReadUInt32(littleEndian));
                _output[_outputOffset++] = byteOrder;
                uint outputType = type.BaseType | type.EwkbFlags;
                if (includeSrid)
                    outputType |= EwkbSridFlag;
                AppendUInt32(outputType, littleEndian);
                if (includeSrid)
                    AppendUInt32(unchecked((uint)srid), littleEndian);

                switch (type.BaseType)
                {
                    case 1: // POINT
                        CopyBytes((ulong)type.Dimensions * sizeof(double));
                        break;
                    case 2: // LINESTRING
                        CopyCoordinateSequence(littleEndian, type.Dimensions);
                        break;
                    case 3: // POLYGON
                        {
                            uint rings = CopyUInt32(littleEndian);
                            for (uint ring = 0; ring < rings; ring++)
                                CopyCoordinateSequence(littleEndian, type.Dimensions);
                            break;
                        }
                    case 4: // MULTIPOINT
                    case 5: // MULTILINESTRING
                    case 6: // MULTIPOLYGON
                    case 7: // GEOMETRYCOLLECTION
                        {
                            uint children = CopyUInt32(littleEndian);
                            for (uint child = 0; child < children; child++)
                            {
                                uint childType = RewriteGeometry(includeSrid: false, srid: 0);
                                if (type.BaseType != 7 && childType != type.BaseType - 3)
                                {
                                    throw new FormatException(
                                        $"Malformed WKB: geometry type {type.BaseType} "
                                        + $"contains child type {childType}");
                                }
                            }
                            break;
                        }
                    default:
                        throw new InvalidOperationException(
                            "Decoded an unsupported WKB geometry type");
                }

                return type.BaseType;
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            private uint ReadUInt32(bool littleEndian)
            {
                if (_input.Length - _offset < sizeof(uint))
                    throw new FormatException("Malformed WKB: truncated uint32");
                uint value = GeospatialWkb.ReadUInt32(
                    _input.Slice(_offset, sizeof(uint)),
                    littleEndian);
                _offset += sizeof(uint);
                return value;
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            private void AppendUInt32(uint value, bool littleEndian)
            {
                WriteUInt32(_output.Slice(_outputOffset, sizeof(uint)), value, littleEndian);
                _outputOffset += sizeof(uint);
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            private uint CopyUInt32(bool littleEndian)
            {
                uint value = ReadUInt32(littleEndian);
                AppendUInt32(value, littleEndian);
                return value;
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            private void CopyCoordinateSequence(bool littleEndian, int dimensions)
            {
                uint points = CopyUInt32(littleEndian);
                CopyBytes((ulong)points * (ulong)dimensions * sizeof(double));
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            private void CopyBytes(ulong count)
            {
                int remaining = _input.Length - _offset;
                if (count > (ulong)remaining)
                    throw new FormatException("Malformed WKB: payload is truncated");

                int byteCount = (int)count;
                _input.Slice(_offset, byteCount).CopyTo(
                    _output.Slice(_outputOffset, byteCount));
                _offset += byteCount;
                _outputOffset += byteCount;
            }
        }

        private static WkbType DecodeIsoWkbType(uint rawType)
        {
            if ((rawType & (EwkbZFlag | EwkbMFlag | EwkbSridFlag | EwkbBboxFlag)) != 0)
            {
                throw new FormatException(
                    $"Malformed WKB: expected ISO/OGC type code, got EWKB flags in 0x{rawType:x8}");
            }

            uint baseType;
            int dimensions;
            uint flags;
            if (rawType >= 3000 && rawType < 4000)
            {
                baseType = rawType - 3000;
                dimensions = 4;
                flags = EwkbZFlag | EwkbMFlag;
            }
            else if (rawType >= 2000 && rawType < 3000)
            {
                baseType = rawType - 2000;
                dimensions = 3;
                flags = EwkbMFlag;
            }
            else if (rawType >= 1000 && rawType < 2000)
            {
                baseType = rawType - 1000;
                dimensions = 3;
                flags = EwkbZFlag;
            }
            else
            {
                baseType = rawType;
                dimensions = 2;
                flags = 0;
            }

            if (baseType < 1 || baseType > 7)
            {
                throw new FormatException(
                    $"Malformed WKB: unsupported geometry type {rawType}");
            }
            return new WkbType(baseType, dimensions, flags);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static uint ReadUInt32(ReadOnlySpan<byte> value, bool littleEndian) =>
            littleEndian
                ? BinaryPrimitives.ReadUInt32LittleEndian(value)
                : BinaryPrimitives.ReadUInt32BigEndian(value);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static ulong ReadUInt64(ReadOnlySpan<byte> value, bool littleEndian) =>
            littleEndian
                ? BinaryPrimitives.ReadUInt64LittleEndian(value)
                : BinaryPrimitives.ReadUInt64BigEndian(value);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static void WriteUInt32(Span<byte> output, uint value, bool littleEndian)
        {
            if (littleEndian)
                BinaryPrimitives.WriteUInt32LittleEndian(output, value);
            else
                BinaryPrimitives.WriteUInt32BigEndian(output, value);
        }
    }
}
