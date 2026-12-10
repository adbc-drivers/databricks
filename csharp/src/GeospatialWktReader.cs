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
using System.Buffers.Text;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text;

namespace AdbcDrivers.Databricks
{
    /// <summary>
    /// Reads the seven OGC WKT geometry types directly into little-endian ISO WKB or EWKB.
    /// Each geometry retains its Z/M marker, including empty collection members.
    /// SRIDs are handled by the caller when emitting ISO WKB, or embedded in the outer header
    /// when emitting EWKB.
    /// </summary>
    internal static class GeospatialWktReader
    {
        private const int MaxDepth = 128;

        internal static byte[] Read(string wkt)
        {
            if (wkt == null)
                throw new ArgumentNullException(nameof(wkt));

            int maxBytes = Encoding.UTF8.GetMaxByteCount(wkt.Length);
            byte[]? rented = null;
#if NET8_0_OR_GREATER
            Span<byte> utf8Buffer = maxBytes <= 512
                ? stackalloc byte[maxBytes]
                : (rented = ArrayPool<byte>.Shared.Rent(maxBytes));

            GeospatialWkb.PooledByteWriter output = new GeospatialWkb.PooledByteWriter(64);
            try
            {
                int byteCount = Encoding.UTF8.GetBytes(wkt.AsSpan(), utf8Buffer);
                Read(utf8Buffer.Slice(0, byteCount), ref output, embedEwkb: false, srid: 0);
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
            GeospatialWkb.PooledByteWriter output = new GeospatialWkb.PooledByteWriter(64);
            try
            {
                int byteCount = Encoding.UTF8.GetBytes(wkt, 0, wkt.Length, rented, 0);
                Read(new ReadOnlySpan<byte>(rented, 0, byteCount), ref output, embedEwkb: false, srid: 0);
                return output.ToArray();
            }
            finally
            {
                output.Dispose();
                ArrayPool<byte>.Shared.Return(rented);
            }
#endif
        }

        internal static void Read(
            ReadOnlySpan<byte> utf8Wkt,
            ref GeospatialWkb.PooledByteWriter output,
            bool embedEwkb,
            int srid)
        {
            Utf8WktParser parser = new Utf8WktParser(utf8Wkt, embedEwkb, srid);
            parser.ReadGeometry(inheritedDimension: 0, depth: 0, ref output);
            parser.SkipWhitespace();
            if (!parser.IsAtEnd)
                throw parser.Error("unexpected trailing content");
        }

        private ref struct Utf8WktParser
        {
            private readonly ReadOnlySpan<byte> _input;
            private readonly bool _embedEwkb;
            private readonly int _srid;
            private int _offset;

            internal Utf8WktParser(ReadOnlySpan<byte> input, bool embedEwkb, int srid)
            {
                _input = input;
                _embedEwkb = embedEwkb;
                _srid = srid;
                _offset = 0;
            }

            internal bool IsAtEnd => _offset == _input.Length;

            internal void ReadGeometry(
                uint inheritedDimension,
                int depth,
                ref GeospatialWkb.PooledByteWriter output)
            {
                if (depth >= MaxDepth)
                    throw Error("geometry collection nesting is too deep");

                ReadOnlySpan<byte> name = ReadWord();
                uint type = MatchGeometryType(name);
                if (type == 0)
                    throw Error($"unsupported geometry type '{DecodeUtf8(name).ToUpperInvariant()}'");

                uint dimension = TryReadDimension(inheritedDimension);
                WriteHeader(type, dimension, includeSrid: _embedEwkb && depth == 0, ref output);
                ReadBody(type, dimension, depth, ref output);
            }

            private void WriteHeader(
                uint type,
                uint dimension,
                bool includeSrid,
                ref GeospatialWkb.PooledByteWriter output)
            {
                output.WriteByte(1);
                if (!_embedEwkb)
                {
                    output.WriteUInt32LittleEndian(type + dimension);
                    return;
                }

                uint ewkbFlags = dimension switch
                {
                    1000u => GeospatialWkb.EwkbZFlag,
                    2000u => GeospatialWkb.EwkbMFlag,
                    3000u => GeospatialWkb.EwkbZFlag | GeospatialWkb.EwkbMFlag,
                    _ => 0u,
                };
                uint code = type | ewkbFlags | (includeSrid ? GeospatialWkb.EwkbSridFlag : 0u);
                output.WriteUInt32LittleEndian(code);
                if (includeSrid)
                    output.WriteUInt32LittleEndian(unchecked((uint)_srid));
            }

            private void ReadBody(
                uint type,
                uint dimension,
                int depth,
                ref GeospatialWkb.PooledByteWriter output)
            {
                if (type == 1)
                {
                    ReadPoint(dimension, allowUnwrapped: false, ref output);
                    return;
                }

                if (TryReadEmpty())
                {
                    output.WriteUInt32LittleEndian(0u);
                    return;
                }

                if (type == 2)
                {
                    ReadSequence(dimension, ring: false, ref output);
                    return;
                }

                Require((byte)'(');
                int countPosition = output.Length;
                output.WriteUInt32LittleEndian(0u);
                uint count = 0;
                do
                {
                    if (type == 3)
                    {
                        ReadSequence(dimension, ring: true, ref output);
                    }
                    else if (type == 7)
                    {
                        // An explicit child marker takes precedence over the collection
                        // marker, so mixed-dimensional collections do not lose ordinates.
                        ReadGeometry(dimension, depth + 1, ref output);
                    }
                    else
                    {
                        uint childType = type - 3;
                        WriteHeader(childType, dimension, includeSrid: false, ref output);
                        if (childType == 1)
                            ReadPoint(dimension, allowUnwrapped: true, ref output);
                        else
                            ReadBody(childType, dimension, depth + 1, ref output);
                    }
                    count++;
                }
                while (TryRead((byte)','));
                Require((byte)')');
                output.PatchUInt32LittleEndian(countPosition, count);
            }

            private void ReadPoint(
                uint dimension,
                bool allowUnwrapped,
                ref GeospatialWkb.PooledByteWriter output)
            {
                if (TryReadEmpty())
                {
                    int dims = Dimensions(dimension);
                    for (int i = 0; i < dims; i++)
                        output.WriteDoubleLittleEndian(double.NaN);
                    return;
                }

                // Both MULTIPOINT(1 2,3 4) and MULTIPOINT((1 2),(3 4)) are WKT.
                bool wrapped = TryRead((byte)'(');
                if (!wrapped && !allowUnwrapped)
                    throw Error("expected '(' or EMPTY for point");
                ReadCoordinate(dimension, out _, out _, ref output);
                if (wrapped)
                    Require((byte)')');
            }

            private void ReadSequence(
                uint dimension,
                bool ring,
                ref GeospatialWkb.PooledByteWriter output)
            {
                Require((byte)'(');
                int countPosition = output.Length;
                output.WriteUInt32LittleEndian(0u);
                uint count = 0;
                double firstX = 0;
                double firstY = 0;
                double lastX;
                double lastY;
                do
                {
                    ReadCoordinate(dimension, out lastX, out lastY, ref output);
                    if (count == 0)
                    {
                        firstX = lastX;
                        firstY = lastY;
                    }
                    count++;
                }
                while (TryRead((byte)','));
                Require((byte)')');

                if (count < (ring ? 4u : 2u))
                    throw Error(ring ? "polygon ring requires at least four points" : "linestring requires at least two points");
                if (ring && (firstX != lastX || firstY != lastY))
                    throw Error("polygon ring is not closed");
                output.PatchUInt32LittleEndian(countPosition, count);
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            private void ReadCoordinate(
                uint dimension,
                out double x,
                out double y,
                ref GeospatialWkb.PooledByteWriter output)
            {
                x = ReadNumber();
                y = ReadNumber();
                output.WriteDoubleLittleEndian(x);
                output.WriteDoubleLittleEndian(y);
                int dims = Dimensions(dimension);
                for (int i = 2; i < dims; i++)
                    output.WriteDoubleLittleEndian(ReadNumber());
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            private static int Dimensions(uint dimension)
            {
                return dimension == 0 ? 2 : dimension == 3000 ? 4 : 3;
            }

            private double ReadNumber()
            {
                SkipWhitespace();
                int start = _offset;
                while (_offset < _input.Length)
                {
                    byte b = _input[_offset];
                    if (b == (byte)' '
                        || b == (byte)','
                        || b == (byte)'('
                        || b == (byte)')'
                        || (b >= (byte)'\t' && b <= (byte)'\r'))
                    {
                        break;
                    }
                    if (b >= 0x80 && IsUnicodeWhitespace(_input, _offset, out _))
                        break;
                    _offset++;
                }

                ReadOnlySpan<byte> token = _input.Slice(start, _offset - start);
                if (token.Length == 0)
                    throw Error("invalid coordinate ''");

                byte first = token[0];
                bool startsNumeric =
                    (uint)(first - (byte)'0') <= 9u
                    || first == (byte)'.'
                    || ((first == (byte)'-' || first == (byte)'+')
                        && token.Length > 1
                        && ((uint)(token[1] - (byte)'0') <= 9u || token[1] == (byte)'.'));

                if (!startsNumeric)
                {
                    if (EqualsAsciiIgnoreCase(token, "NaN"u8))
                        return double.NaN;
                    if (EqualsAsciiIgnoreCase(token, "Inf"u8)
                        || EqualsAsciiIgnoreCase(token, "+Inf"u8)
                        || EqualsAsciiIgnoreCase(token, "Infinity"u8)
                        || EqualsAsciiIgnoreCase(token, "+Infinity"u8))
                    {
                        return double.PositiveInfinity;
                    }
                    if (EqualsAsciiIgnoreCase(token, "-Inf"u8)
                        || EqualsAsciiIgnoreCase(token, "-Infinity"u8))
                    {
                        return double.NegativeInfinity;
                    }
                    throw Error($"invalid coordinate '{DecodeUtf8(token)}'");
                }

#if NET8_0_OR_GREATER
                if (!double.TryParse(token, NumberStyles.Float, CultureInfo.InvariantCulture, out double value)
                    || double.IsInfinity(value))
                {
                    throw Error($"invalid coordinate '{DecodeUtf8(token)}'");
                }
                return value;
#else
                if (token.Length <= 30
                    && Utf8Parser.TryParse(token, out double parsed, out int consumed)
                    && consumed == token.Length
                    && !double.IsInfinity(parsed)
                    && !double.IsNaN(parsed))
                {
                    return parsed;
                }
                string tokenStr = DecodeUtf8(token);
                if (!double.TryParse(tokenStr, NumberStyles.Float, CultureInfo.InvariantCulture, out double fallback)
                    || double.IsInfinity(fallback))
                {
                    throw Error($"invalid coordinate '{tokenStr}'");
                }
                return fallback;
#endif
            }

            private ReadOnlySpan<byte> ReadWord()
            {
                SkipWhitespace();
                int start = _offset;
                while (_offset < _input.Length && IsAsciiLetter(_input[_offset]))
                    _offset++;
                return _input.Slice(start, _offset - start);
            }

            private uint TryReadDimension(uint inheritedDimension)
            {
                int saved = _offset;
                ReadOnlySpan<byte> word = ReadWord();
                if (word.Length == 1)
                {
                    byte lower = (byte)(word[0] | 0x20);
                    if (lower == (byte)'z')
                        return 1000u;
                    if (lower == (byte)'m')
                        return 2000u;
                }
                else if (word.Length == 2
                    && (word[0] | 0x20) == (byte)'z'
                    && (word[1] | 0x20) == (byte)'m')
                {
                    return 3000u;
                }

                _offset = saved;
                return inheritedDimension;
            }

            private bool TryReadEmpty()
            {
                int saved = _offset;
                ReadOnlySpan<byte> word = ReadWord();
                if (EqualsAsciiIgnoreCase(word, "EMPTY"u8))
                    return true;
                _offset = saved;
                return false;
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            private bool TryRead(byte value)
            {
                SkipWhitespace();
                if (_offset == _input.Length || _input[_offset] != value)
                    return false;
                _offset++;
                return true;
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            private void Require(byte value)
            {
                if (!TryRead(value))
                    throw Error($"expected '{(char)value}'");
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            internal void SkipWhitespace()
            {
                while (_offset < _input.Length)
                {
                    byte b = _input[_offset];
                    if (b == (byte)' ' || (b >= (byte)'\t' && b <= (byte)'\r'))
                    {
                        _offset++;
                    }
                    else if (b >= 0x80 && IsUnicodeWhitespace(_input, _offset, out int charBytes))
                    {
                        _offset += charBytes;
                    }
                    else
                    {
                        break;
                    }
                }
            }

            internal FormatException Error(string message)
            {
                return new FormatException($"Invalid WKT at character {_offset}: {message}");
            }

            private static uint MatchGeometryType(ReadOnlySpan<byte> word)
            {
                switch (word.Length)
                {
                    case 5:
                        return EqualsAsciiIgnoreCase(word, "POINT"u8) ? 1u : 0u;
                    case 7:
                        return EqualsAsciiIgnoreCase(word, "POLYGON"u8) ? 3u : 0u;
                    case 10:
                        if (EqualsAsciiIgnoreCase(word, "LINESTRING"u8)) return 2u;
                        if (EqualsAsciiIgnoreCase(word, "MULTIPOINT"u8)) return 4u;
                        return 0u;
                    case 12:
                        return EqualsAsciiIgnoreCase(word, "MULTIPOLYGON"u8) ? 6u : 0u;
                    case 15:
                        return EqualsAsciiIgnoreCase(word, "MULTILINESTRING"u8) ? 5u : 0u;
                    case 18:
                        return EqualsAsciiIgnoreCase(word, "GEOMETRYCOLLECTION"u8) ? 7u : 0u;
                    default:
                        return 0u;
                }
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            private static bool IsAsciiLetter(byte b) =>
                (uint)((b | 0x20) - (byte)'a') <= ('z' - 'a');

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            private static bool EqualsAsciiIgnoreCase(ReadOnlySpan<byte> value, ReadOnlySpan<byte> expectedAscii)
            {
                if (value.Length != expectedAscii.Length)
                    return false;
                for (int i = 0; i < value.Length; i++)
                {
                    byte actual = value[i];
                    byte expected = expectedAscii[i];
                    if (actual != expected)
                    {
                        uint lowerExpected = (uint)(expected | 0x20) - (byte)'a';
                        if (lowerExpected > ('z' - 'a') || (actual | 0x20) != (expected | 0x20))
                            return false;
                    }
                }
                return true;
            }
        }

        internal static bool IsUnicodeWhitespace(ReadOnlySpan<byte> utf8, int index, out int byteLength)
        {
            byteLength = 0;
            byte b0 = utf8[index];
            if ((b0 & 0xE0) == 0xC0 && index + 1 < utf8.Length)
            {
                byte b1 = utf8[index + 1];
                if ((b1 & 0xC0) == 0x80)
                {
                    char ch = (char)(((b0 & 0x1F) << 6) | (b1 & 0x3F));
                    if (char.IsWhiteSpace(ch))
                    {
                        byteLength = 2;
                        return true;
                    }
                }
            }
            else if ((b0 & 0xF0) == 0xE0 && index + 2 < utf8.Length)
            {
                byte b1 = utf8[index + 1];
                byte b2 = utf8[index + 2];
                if ((b1 & 0xC0) == 0x80 && (b2 & 0xC0) == 0x80)
                {
                    char ch = (char)(((b0 & 0x0F) << 12) | ((b1 & 0x3F) << 6) | (b2 & 0x3F));
                    if (char.IsWhiteSpace(ch))
                    {
                        byteLength = 3;
                        return true;
                    }
                }
            }
            return false;
        }

        internal static string DecodeUtf8(ReadOnlySpan<byte> bytes)
        {
#if NET8_0_OR_GREATER
            return Encoding.UTF8.GetString(bytes);
#else
            return Encoding.UTF8.GetString(bytes.ToArray());
#endif
        }
    }
}
