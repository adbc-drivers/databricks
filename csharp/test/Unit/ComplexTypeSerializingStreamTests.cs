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
using System.Globalization;
using System.IO;
using System.Linq;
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
using Apache.Arrow.Scalars;
using Apache.Arrow.Types;
using Xunit;

namespace AdbcDrivers.Databricks.Tests.Unit
{
    /// <summary>
    /// Unit tests for <see cref="ComplexTypeSerializingStream"/> that verify JSON values and
    /// contract-specific text formats. These run without a warehouse and are the local
    /// oracle for the values the E2E ComplexTypesValueTests assert against.
    ///
    /// Contract being verified:
    ///   - DECIMAL  → bare JSON number (full precision), not a quoted string
    ///   - DOUBLE   → bare JSON number that round-trips to the same double value
    ///   - DATE     → quoted "yyyy-MM-dd"
    ///   - TIMESTAMP/INTERVAL → exact form documented by the asserts below
    ///   - MAP keys → quoted and sorted (valid JSON)
    /// </summary>
    public class ComplexTypeSerializingStreamTests
    {
        [Fact]
        public async Task Array_Double_IntegralIsBareNumber()
        {
            // System.Text.Json renders integral doubles without a fractional part (1.0 -> 1).
            // We accept that: it's valid JSON and round-trips to the same value.
            ListArray.Builder b = new ListArray.Builder(DoubleType.Default);
            DoubleArray.Builder vb = (DoubleArray.Builder)b.ValueBuilder;
            b.Append();
            vb.Append(1.0);
            vb.Append(2.0);
            vb.Append(3.0);
            Assert.Equal("[1,2,3]", await Serialize("ARRAY<DOUBLE>", b.Build()));
        }

        [Fact]
        public async Task Array_Double_FractionalValuesRoundTrip()
        {
            ListArray.Builder b = new ListArray.Builder(DoubleType.Default);
            DoubleArray.Builder vb = (DoubleArray.Builder)b.ValueBuilder;
            b.Append();
            vb.Append(1.1);
            vb.Append(2.5);
            // .NET Framework may render 1.1 as 1.1000000000000001. Verify bare
            // JSON numbers and exact double values without pinning runtime formatting.
            using JsonDocument json = JsonDocument.Parse(await Serialize("ARRAY<DOUBLE>", b.Build()));
            Assert.Equal(JsonValueKind.Array, json.RootElement.ValueKind);
            Assert.Equal(2, json.RootElement.GetArrayLength());
            Assert.Equal(1.1, json.RootElement[0].GetDouble());
            Assert.Equal(2.5, json.RootElement[1].GetDouble());
        }

        [Fact]
        public async Task Array_Decimal_IsBareNumber()
        {
            ListArray.Builder b = new ListArray.Builder(new Decimal128Type(38, 0));
            Decimal128Array.Builder vb = (Decimal128Array.Builder)b.ValueBuilder;
            b.Append();
            vb.Append("1");
            vb.Append("2");
            vb.Append("3");
            Assert.Equal("[1,2,3]", await Serialize("ARRAY<DECIMAL(38,0)>", b.Build()));
        }

        [Fact]
        public async Task Array_Date_IsQuoted()
        {
            ListArray.Builder b = new ListArray.Builder(Date32Type.Default);
            Date32Array.Builder vb = (Date32Array.Builder)b.ValueBuilder;
            b.Append();
            vb.Append(new DateTime(2024, 1, 1, 0, 0, 0, DateTimeKind.Unspecified));
            vb.Append(new DateTime(2024, 2, 2, 0, 0, 0, DateTimeKind.Unspecified));
            vb.Append(new DateTime(2024, 3, 3, 0, 0, 0, DateTimeKind.Unspecified));
            Assert.Equal("[\"2024-01-01\",\"2024-02-02\",\"2024-03-03\"]",
                await Serialize("ARRAY<DATE>", b.Build()));
        }

        [Fact]
        public async Task Array_Timestamp_Format()
        {
            ListArray.Builder b = new ListArray.Builder(new TimestampType(TimeUnit.Microsecond, "UTC"));
            TimestampArray.Builder vb = (TimestampArray.Builder)b.ValueBuilder;
            b.Append();
            vb.Append(new DateTimeOffset(2024, 1, 1, 7, 0, 0, TimeSpan.Zero));
            // Documents the exact serialized form (DateTimeOffset via System.Text.Json).
            Assert.Equal("[\"2024-01-01T07:00:00+00:00\"]",
                await Serialize("ARRAY<TIMESTAMP>", b.Build()));
        }

        [Fact]
        public async Task Array_YearMonthInterval_Format()
        {
            ListArray.Builder b = new ListArray.Builder(new IntervalType(IntervalUnit.YearMonth));
            YearMonthIntervalArray.Builder vb = (YearMonthIntervalArray.Builder)b.ValueBuilder;
            b.Append();
            vb.Append(new YearMonthInterval(1487)); // 123 years 11 months
            // Quoted "Y-M" string (valid JSON), matching IntervalSerializingStream's format.
            Assert.Equal("[\"123-11\"]", await Serialize("ARRAY<INTERVAL YEAR TO MONTH>", b.Build()));
        }

        [Fact]
        public async Task Array_DayTimeDuration_Format()
        {
            // INTERVAL DAY TO SECOND arrives as DurationArray; serialized via the same
            // "D HH:MM:SS.nnnnnnnnn" format IntervalSerializingStream uses for top-level columns.
            ListArray.Builder b = new ListArray.Builder(DurationType.Microsecond);
            DurationArray.Builder vb = (DurationArray.Builder)b.ValueBuilder;
            b.Append();
            vb.Append(304_215_000_000L); // 3 d 12 h 30 m 15 s
            Assert.Equal("[\"3 12:30:15.000000000\"]",
                await Serialize("ARRAY<INTERVAL DAY TO SECOND>", b.Build()));
        }

        [Fact]
        public async Task Map_StringValueWithQuotes_IsEscapedJson()
        {
            // A MAP value containing double quotes must be escaped as \" (relaxed encoder),
            // not the HTML-safe " — and must round-trip. This is the PECO-3032 core case.
            MapArray.Builder mb = new MapArray.Builder(new MapType(StringType.Default, StringType.Default));
            StringArray.Builder kb = (StringArray.Builder)mb.KeyBuilder;
            StringArray.Builder vb = (StringArray.Builder)mb.ValueBuilder;
            mb.Append();
            kb.Append("key1");
            vb.Append("val \"quote\"");
            Assert.Equal("{\"key1\":\"val \\\"quote\\\"\"}", await Serialize("MAP<STRING,STRING>", mb.Build()));
        }

        [Fact]
        public async Task NestedValues_MatchObjectSerializationIncludingNullsAndSlices()
        {
            IArrowArray[] children =
            {
                new BooleanArray.Builder().Append(true).AppendNull().Append(false).Build(),
                new Int8Array.Builder().Append(sbyte.MinValue).AppendNull().Append(sbyte.MaxValue).Build(),
                new Int16Array.Builder().Append(short.MinValue).AppendNull().Append(short.MaxValue).Build(),
                new Int32Array.Builder().Append(int.MinValue).AppendNull().Append(int.MaxValue).Build(),
                new Int64Array.Builder().Append(long.MinValue).AppendNull().Append(long.MaxValue).Build(),
                new UInt8Array.Builder().Append(byte.MinValue).AppendNull().Append(byte.MaxValue).Build(),
                new UInt16Array.Builder().Append(ushort.MinValue).AppendNull().Append(ushort.MaxValue).Build(),
                new UInt32Array.Builder().Append(uint.MinValue).AppendNull().Append(uint.MaxValue).Build(),
                new UInt64Array.Builder().Append(ulong.MinValue).AppendNull().Append(ulong.MaxValue).Build(),
                new FloatArray.Builder().Append(-0.0f).AppendNull().Append(float.Epsilon).Build(),
                new DoubleArray.Builder().Append(-double.MaxValue).AppendNull().Append(-0.0).Build(),
                new StringArray.Builder().Append("\"\\\b\f\n\r\t\0<&>雪😀\u2028\ud800").AppendNull().Append("").Build(),
                new BinaryArray.Builder().Append(new byte[] { 0, 255, 1 }).AppendNull().Append(System.Array.Empty<byte>()).Build(),
                new Decimal128Array.Builder(new Decimal128Type(38, 6)).Append("12345678901234567890123456789012.340000").AppendNull().Append("-0.000001").Build(),
                new Decimal256Array.Builder(new Decimal256Type(76, 3)).Append("123456789012345678901234567890123456789012345678901234567890.120").AppendNull().Append("0.000").Build(),
                new Date32Array.Builder().Append(new DateTime(1960, 1, 2)).AppendNull().Append(new DateTime(2024, 2, 29)).Build(),
                new TimestampArray.Builder(new TimestampType(TimeUnit.Microsecond, "UTC")).Append(new DateTimeOffset(1960, 1, 2, 3, 4, 5, TimeSpan.Zero)).AppendNull().Append(DateTimeOffset.FromUnixTimeSeconds(0)).Build(),
                new YearMonthIntervalArray.Builder().Append(new YearMonthInterval(-25)).AppendNull().Append(new YearMonthInterval(0)).Build(),
                new DurationArray.Builder(DurationType.Microsecond).Append(-123456789L).AppendNull().Append(0).Build(),
                new NullArray(3),
            };
            StructType type = new StructType(children.Select((child, index) => new Field("field\"雪" + index, child.Data.DataType, true)).ToArray());
            using StructArray structures = new StructArray(type, 3, children, ArrowBuffer.Empty);
            await AssertMatchesReference(structures, "STRUCT<values>");
            using IArrowArray sliced = ArrowArrayFactory.Slice(structures, 1, 2);
            await AssertMatchesReference(sliced, "STRUCT<values>");
            using ListArray lists = new ListArray(new ListType(type), 4,
                new ArrowBuffer.Builder<int>().AppendRange(new[] { 0, 2, 2, 3, 3 }).Build(), structures,
                new ArrowBuffer.BitmapBuilder().Append(true).Append(true).Append(true).Append(false).Build(), 1);
            await AssertMatchesReference(lists, "ARRAY<STRUCT<values>>");
            using IArrowArray slicedLists = ArrowArrayFactory.Slice(lists, 1, 3);
            await AssertMatchesReference(slicedLists, "ARRAY<STRUCT<values>>");
        }

        [Theory]
        [InlineData("en-US")]
        [InlineData("tr-TR")]
        [InlineData("sv-SE")]
        public async Task Maps_PreserveCultureOrderingFirstKeyAndLastDuplicateValue(string culture)
        {
            CultureInfo original = CultureInfo.CurrentCulture;
            try
            {
                CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo(culture);
                MapArray.Builder builder = new MapArray.Builder(new MapType(StringType.Default, StringType.Default));
                StringArray.Builder keys = (StringArray.Builder)builder.KeyBuilder;
                StringArray.Builder values = (StringArray.Builder)builder.ValueBuilder;
                builder.Append();
                string[] keyValues = { "z", "ä", "a", "I", "ı", "i", "İ", "a\u00ad", "a", "\"雪", "null" };
                for (int index = 0; index < keyValues.Length; index++)
                {
                    keys.Append(keyValues[index]);
                    if (index == 2) values.AppendNull(); else values.Append("value" + index);
                }
                builder.Append();
                builder.AppendNull();
                using MapArray maps = builder.Build();
                await AssertMatchesReference(maps, "MAP<STRING,STRING>");
                using IArrowArray sliced = ArrowArrayFactory.Slice(maps, 1, 2);
                await AssertMatchesReference(sliced, "MAP<STRING,STRING>");
            }
            finally
            {
                CultureInfo.CurrentCulture = original;
            }
        }

        [Fact]
        public async Task Maps_NumericAndNullKeysAndLargeUnsortedMapsMatchReference()
        {
            MapArray.Builder builder = new MapArray.Builder(new MapType(Int32Type.Default, StringType.Default));
            Int32Array.Builder keys = (Int32Array.Builder)builder.KeyBuilder;
            StringArray.Builder values = (StringArray.Builder)builder.ValueBuilder;
            builder.Append();
            for (int index = 4095; index >= 0; index--)
            {
                keys.Append(index);
                values.Append("value\"" + index);
            }
            keys.AppendNull();
            values.AppendNull();
            keys.Append(12);
            values.Append("last");
            using MapArray maps = builder.Build();
            await AssertMatchesReference(maps, "MAP<INT,STRING>");
        }

        [Fact]
        public async Task Structs_PreserveDuplicateFieldNamesAndNestedMapDetection()
        {
            StructType entryType = new StructType(new[]
            {
                new Field("key", StringType.Default, true),
                new Field("value", Int32Type.Default, true),
            });
            using StructArray entries = new StructArray(entryType, 2, new IArrowArray[]
            {
                new StringArray.Builder().Append("b").Append("a").Build(),
                new Int32Array.Builder().Append(1).AppendNull().Build(),
            }, ArrowBuffer.Empty);
            using ListArray listMap = new ListArray(new ListType(entryType), 1,
                new ArrowBuffer.Builder<int>().Append(0).Append(2).Build(), entries, ArrowBuffer.Empty);
            StructType type = new StructType(new[]
            {
                new Field("same", Int32Type.Default, true),
                new Field("map", listMap.Data.DataType, true),
                new Field("same", StringType.Default, true),
            });
            using StructArray structures = new StructArray(type, 1, new IArrowArray[]
            {
                new Int32Array.Builder().Append(1).Build(), listMap,
                new StringArray.Builder().Append("last").Build(),
            }, ArrowBuffer.Empty);
            await AssertMatchesReference(structures, "STRUCT<values>");
        }

        [Theory]
        [InlineData(double.NaN)]
        [InlineData(double.PositiveInfinity)]
        [InlineData(double.NegativeInfinity)]
        public async Task NonFiniteNumbers_AreStillRejected(double value)
        {
            ListArray.Builder builder = new ListArray.Builder(DoubleType.Default);
            builder.Append();
            ((DoubleArray.Builder)builder.ValueBuilder).Append(value);
            await Assert.ThrowsAsync<ArgumentException>(() => Serialize("ARRAY<DOUBLE>", builder.Build()));
        }

        [Theory]
        [InlineData("ARRAY", false)]
        [InlineData("ARRAY", true)]
        [InlineData("STRUCT", false)]
        [InlineData("STRUCT", true)]
        [InlineData("MAP", false)]
        [InlineData("MAP", true)]
        public async Task NestedComplexValues_KeepTheSerializerDepthLimit(string sqlType, bool nullLeaf)
        {
            Int32Array.Builder values = new Int32Array.Builder();
            if (nullLeaf) values.AppendNull();
            else values.Append(1);
            IArrowArray array = values.Build();
            for (int depth = 0; depth < 63; depth++)
                array = NestValue(array, sqlType);
            await AssertMatchesReference(array, sqlType + "<nested>");
            using IArrowArray tooDeep = NestValue(array, sqlType);
            Assert.Throws<JsonException>(() => JsonSerializer.Serialize(ReferenceValue(tooDeep, 0)));
            await Assert.ThrowsAsync<JsonException>(() => Serialize(sqlType + "<nested>", tooDeep));
        }

        [Fact]
        public async Task MultipleBatches_BindWritersToEachBatchAndPreserveScalarColumns()
        {
            StructType type = new StructType(new[] { new Field("value", Int32Type.Default, true) });
            Schema schema = new Schema(new[]
            {
                new Field("complex", type, true, new Dictionary<string, string> { ["Spark:DataType:SqlName"] = "STRUCT<value:INT>" }),
                new Field("scalar", Int32Type.Default, true),
            }, null);
            using Int32Array scalar = new Int32Array.Builder().Append(42).AppendNull().Build();
            RecordBatch[] batches = Enumerable.Range(0, 2).Select(batch => new RecordBatch(schema, new IArrowArray[]
            {
                new StructArray(type, 2, new[] { new Int32Array.Builder().Append(batch).Append(99).Build() },
                    new ArrowBuffer.BitmapBuilder().Append(true).Append(false).Build(), 1), scalar,
            }, 2)).ToArray();
            using StubArrowArrayStream inner = new StubArrowArrayStream(schema, batches);
            using ComplexTypeSerializingStream stream = new ComplexTypeSerializingStream(inner);
            for (int batch = 0; batch < 2; batch++)
            {
                using RecordBatch? result = await stream.ReadNextRecordBatchAsync();
                Assert.Equal("{\"value\":" + batch + "}", ((StringArray)result!.Column(0)).GetString(0));
                Assert.True(result.Column(0).IsNull(1));
                Assert.Same(scalar, result.Column(1));
            }
            Assert.Null(await stream.ReadNextRecordBatchAsync());
        }

        [Fact]
        public async Task InvalidUtf8Bytes_InStringsStructsListsAndMapKeys_MatchReference()
        {
            byte[][] rawSamples =
            {
                Encoding.UTF8.GetBytes("ascii"),
                Encoding.UTF8.GetBytes("valid雪😀"),
                new byte[] { 0x61, 0xFF, 0x62 },       // stray 0xFF
                new byte[] { 0xED, 0xA0, 0x80 },       // UTF-8 encoded lone high surrogate U+D800
                new byte[] { 0xC0, 0xAF },             // overlong '/'
                new byte[] { 0xE2, 0x82 },             // truncated 3-byte
                new byte[] { 0xF0, 0x9F, 0x98 },       // truncated 4-byte
                new byte[] { 0xEF, 0xBF, 0xBD },       // valid U+FFFD
                Encoding.UTF8.GetBytes(new string('x', 70)).Concat(new byte[] { 0xFF }).ToArray(), // >64 bytes + invalid UTF-8
            };

            using StringArray rawStrings = BuildRawStringArray(rawSamples);

            // As ARRAY<STRING>
            ArrowBuffer.Builder<int> listOffsets = new ArrowBuffer.Builder<int>();
            listOffsets.Append(0);
            listOffsets.Append(rawSamples.Length);
            using ListArray list = new ListArray(new ListType(StringType.Default), 1, listOffsets.Build(), rawStrings, ArrowBuffer.Empty);
            await AssertMatchesReference(list, "ARRAY<STRING>");

            // As STRUCT<s:STRING>
            StructType st = new StructType(new[] { new Field("s", StringType.Default, true) });
            using StructArray structs = new StructArray(st, rawSamples.Length, new IArrowArray[] { rawStrings }, ArrowBuffer.Empty);
            await AssertMatchesReference(structs, "STRUCT<s:STRING>");

            // As MAP<STRING,STRING> (single-entry long invalid key + multi-entry mixed invalid keys)
            StructType entryType = new StructType(new[]
            {
                new Field("key", StringType.Default, true),
                new Field("value", StringType.Default, true),
            });
            using StructArray mapEntries = new StructArray(entryType, rawSamples.Length, new IArrowArray[] { rawStrings, rawStrings }, ArrowBuffer.Empty);
            ArrowBuffer.Builder<int> mapOffsets = new ArrowBuffer.Builder<int>();
            mapOffsets.Append(0);
            mapOffsets.Append(rawSamples.Length - 1);
            mapOffsets.Append(rawSamples.Length);
            using MapArray maps = new MapArray(new MapType(StringType.Default, StringType.Default), 2, mapOffsets.Build(), mapEntries, ArrowBuffer.Empty);
            await AssertMatchesReference(maps, "MAP<STRING,STRING>");
        }

        [Fact]
        public void Utf8FallbackValidator_MatchesRfc3629ValidityRules()
        {
            (byte[] Sample, bool Expected)[] cases =
            {
                (System.Array.Empty<byte>(), true),
                (Encoding.UTF8.GetBytes("plain ascii 0123456789"), true),
                (Encoding.UTF8.GetBytes("日本語😀雪"), true),
                (new byte[] { 0xC2, 0x80 }, true),              // U+0080 valid 2-byte lower bound
                (new byte[] { 0xC1, 0xBF }, false),             // overlong 2-byte
                (new byte[] { 0xDF, 0xBF }, true),              // U+07FF valid 2-byte upper bound
                (new byte[] { 0xDF }, false),                   // truncated 2-byte
                (new byte[] { 0xE0, 0xA0, 0x80 }, true),        // U+0800 valid 3-byte
                (new byte[] { 0xE0, 0x9F, 0xBF }, false),       // overlong 3-byte
                (new byte[] { 0xED, 0x9F, 0xBF }, true),        // U+D7FF valid
                (new byte[] { 0xED, 0xA0, 0x80 }, false),       // U+D800 surrogate invalid
                (new byte[] { 0xED, 0xBF, 0xBF }, false),       // U+DFFF surrogate invalid
                (new byte[] { 0xEE, 0x80, 0x80 }, true),        // U+E000 valid
                (new byte[] { 0xF0, 0x90, 0x80, 0x80 }, true),  // U+10000 valid 4-byte
                (new byte[] { 0xF0, 0x8F, 0xBF, 0xBF }, false), // overlong 4-byte
                (new byte[] { 0xF4, 0x8F, 0xBF, 0xBF }, true),  // U+10FFFF valid upper bound
                (new byte[] { 0xF4, 0x90, 0x80, 0x80 }, false), // U+110000 out of range
                (new byte[] { 0xF5, 0x80, 0x80, 0x80 }, false), // > 0xF4 invalid
                (new byte[] { 0x80 }, false),                   // stray continuation
                (new byte[] { 0xF0, 0x90, 0x80 }, false),       // truncated 4-byte
            };

            foreach ((byte[] sample, bool expected) in cases)
            {
#if NET8_0_OR_GREATER
                Assert.Equal(System.Text.Unicode.Utf8.IsValid(sample), expected);
#endif
                Assert.Equal(expected, ComplexTypeSerializingStream.IsValidUtf8Fallback(sample));
            }
        }

        [Fact]
        public async Task Maps_InvalidateKeyCacheWhenCultureChangesAcrossBatches()
        {
            CultureInfo original = CultureInfo.CurrentCulture;
            try
            {
                MapType mapType = new MapType(StringType.Default, Int32Type.Default);
                Schema schema = new Schema(new[]
                {
                    new Field("m", mapType, true, new Dictionary<string, string> { ["Spark:DataType:SqlName"] = "MAP<STRING,INT>" })
                }, null);

                RecordBatch MakeBatch()
                {
                    MapArray.Builder b = new MapArray.Builder(mapType);
                    StringArray.Builder kb = (StringArray.Builder)b.KeyBuilder;
                    Int32Array.Builder vb = (Int32Array.Builder)b.ValueBuilder;
                    b.Append();
                    // In en-US: a < ä < z; in sv-SE: a < z < ä; in tr-TR: I/ı/i/İ order differs.
                    string[] keys = { "z", "ä", "a", "I", "ı", "i", "İ" };
                    for (int i = 0; i < keys.Length; i++)
                    {
                        kb.Append(keys[i]);
                        vb.Append(i);
                    }
                    return new RecordBatch(schema, new IArrowArray[] { b.Build() }, 1);
                }

                string[] cultures = { "en-US", "sv-SE", "tr-TR", "de-DE", "ja-JP", "cs-CZ", "hu-HU", "" };
                RecordBatch[] batches = cultures.Select(_ => MakeBatch()).ToArray();
                using StubArrowArrayStream inner = new StubArrowArrayStream(schema, batches);
                using ComplexTypeSerializingStream stream = new ComplexTypeSerializingStream(inner);
                JsonSerializerOptions options = new JsonSerializerOptions { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };

                for (int i = 0; i < cultures.Length; i++)
                {
                    CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo(cultures[i]);
                    byte[] expected = JsonSerializer.SerializeToUtf8Bytes(ReferenceValue(batches[i].Column(0), 0), options);
                    using RecordBatch? actualBatch = await stream.ReadNextRecordBatchAsync();
                    StringArray actual = Assert.IsType<StringArray>(actualBatch!.Column(0));
                    Assert.Equal(expected, actual.GetBytes(0).ToArray());
                }
                Assert.Null(await stream.ReadNextRecordBatchAsync());
            }
            finally
            {
                CultureInfo.CurrentCulture = original;
            }
        }

        [Theory]
        [InlineData("en-US")]
        [InlineData("sv-SE")]
        [InlineData("tr-TR")]
        public async Task Maps_Int32AndInt64Keys_IncludingNegativesNullsAndOverflowMatchReference(string culture)
        {
            CultureInfo original = CultureInfo.CurrentCulture;
            try
            {
                CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo(culture);

                // INT32 keys: negatives (sv-SE uses Unicode minus U+2212), single-entry, empty, duplicates, null, and >1024 overflow
                MapArray.Builder b32 = new MapArray.Builder(new MapType(Int32Type.Default, Int32Type.Default));
                Int32Array.Builder k32 = (Int32Array.Builder)b32.KeyBuilder;
                Int32Array.Builder v32 = (Int32Array.Builder)b32.ValueBuilder;
                b32.Append(); // empty
                b32.Append(); k32.Append(-42); v32.Append(1); // single negative
                b32.Append(); k32.AppendNull(); v32.Append(2); // single null
                b32.Append();
                foreach (int key in new[] { 10, -5, int.MinValue, int.MaxValue, 0, -5, 2 })
                {
                    k32.Append(key);
                    v32.Append(key == -5 ? 99 : key);
                }
                k32.AppendNull(); v32.Append(7);
                b32.Append();
                for (int i = 1100; i >= 0; i--)
                {
                    k32.Append(i - 550);
                    v32.Append(i);
                }
                using MapArray m32 = b32.Build();
                await AssertMatchesReference(m32, "MAP<INT,INT>");

                // INT64 keys: negatives, Min/Max, single-entry, duplicates, null, and >1024 overflow
                MapArray.Builder b64 = new MapArray.Builder(new MapType(Int64Type.Default, StringType.Default));
                Int64Array.Builder k64 = (Int64Array.Builder)b64.KeyBuilder;
                StringArray.Builder v64 = (StringArray.Builder)b64.ValueBuilder;
                b64.Append(); k64.Append(long.MinValue); v64.Append("min");
                b64.Append();
                foreach (long key in new[] { long.MaxValue, -1L, long.MinValue, 0L, -1L, 100L })
                {
                    k64.Append(key);
                    v64.Append("v" + key);
                }
                k64.AppendNull(); v64.AppendNull();
                b64.Append();
                for (long i = 1100; i >= 0; i--)
                {
                    k64.Append(i - 550);
                    v64.Append("x" + i);
                }
                using MapArray m64 = b64.Build();
                await AssertMatchesReference(m64, "MAP<BIGINT,STRING>");
            }
            finally
            {
                CultureInfo.CurrentCulture = original;
            }
        }

        [Fact]
        public async Task Maps_StringKeyCacheOverflowLongKeysAndEmbeddedNulMatchReference()
        {
            MapArray.Builder builder = new MapArray.Builder(new MapType(StringType.Default, Int32Type.Default));
            StringArray.Builder keys = (StringArray.Builder)builder.KeyBuilder;
            Int32Array.Builder values = (Int32Array.Builder)builder.ValueBuilder;

            // Row 0: already non-decreasing cached keys with adjacent duplicates (including culture-equal soft hyphen)
            builder.Append();
            keys.Append("a"); values.Append(1);
            keys.Append("a­"); values.Append(2);
            keys.Append("b"); values.Append(3);
            keys.Append("b"); values.Append(4);
            keys.Append("c"); values.Append(5);

            // Row 1: >16 cached keys in unsorted order with duplicate and culture-equal keys
            // (placed before cache overflow so every key hits Utf8MapKeyCache and exercises Span/Array.Sort + tie-break)
            builder.Append();
            for (int i = 24; i >= 0; i--)
            {
                keys.Append("cached_" + i.ToString("D2", CultureInfo.InvariantCulture));
                values.Append(i * 10);
            }
            keys.Append("cached_05­"); values.Append(501);
            keys.Append("cached_05"); values.Append(502);
            keys.Append("cached_12­"); values.Append(1201);
            keys.Append("cached_20"); values.Append(2001);
            keys.Append("cached_20­"); values.Append(2002);

            // Row 2: cached keys with identical 32-bit FNV-1a hash (0x63797476) to verify byte-equality check
            builder.Append();
            keys.Append("VARCHAR(458)"); values.Append(11);
            keys.Append("CHAR(25942)"); values.Append(22);

            // Row 3: >1024 distinct string keys (fills cache to capacity 1024 and exercises fallback)
            builder.Append();
            for (int i = 1150; i >= 0; i--)
            {
                keys.Append("key_" + i);
                values.Append(i);
            }

            // Row 4: keys > 64 bytes (bypasses cache) + empty string + embedded NUL + duplicate
            builder.Append();
            string longKeyA = new string('a', 70) + "1";
            string longKeyB = new string('b', 70) + "2";
            keys.Append(longKeyB); values.Append(1);
            keys.Append(longKeyA); values.Append(2);
            keys.Append(""); values.Append(3);
            keys.Append("a\0b"); values.Append(4);
            keys.Append("ab"); values.Append(5);
            keys.Append(longKeyA); values.Append(6);

            // Row 5: single-entry null key after cache is full
            builder.Append();
            keys.AppendNull(); values.Append(7);

            // Row 6: single-entry >64 byte key
            builder.Append();
            keys.Append(longKeyB); values.Append(8);

            using MapArray maps = builder.Build();
            await AssertMatchesReference(maps, "MAP<STRING,INT>");
        }

        [Theory]
        [InlineData("en-US")]
        [InlineData("th-TH")]
        public async Task Date32_GregorianAndNonGregorianCalendarsMatchReference(string culture)
        {
            CultureInfo original = CultureInfo.CurrentCulture;
            try
            {
                CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo(culture);
                Date32Array dates = new Date32Array.Builder()
                    .Append(new DateTime(1960, 1, 2))
                    .AppendNull()
                    .Append(new DateTime(2024, 2, 29))
                    .Append(new DateTime(1, 1, 1))
                    .Build();

                StructType st = new StructType(new[] { new Field("dt", Date32Type.Default, true) });
                using StructArray structs = new StructArray(st, 4, new IArrowArray[] { dates }, ArrowBuffer.Empty);
                await AssertMatchesReference(structs, "STRUCT<dt:DATE>");

                ArrowBuffer.Builder<int> offsets = new ArrowBuffer.Builder<int>();
                offsets.Append(0);
                offsets.Append(4);
                using ListArray list = new ListArray(new ListType(Date32Type.Default), 1, offsets.Build(), dates, ArrowBuffer.Empty);
                await AssertMatchesReference(list, "ARRAY<DATE>");
            }
            finally
            {
                CultureInfo.CurrentCulture = original;
            }
        }

        [Fact]
        public async Task Date32_OverriddenDateTimeFormatCalendar_MatchesReferenceAndExceptions()
        {
            CultureInfo original = CultureInfo.CurrentCulture;
            try
            {
                // ko-KR with overridden DateTimeFormat.Calendar = KoreanCalendar (culture.Calendar stays GregorianCalendar)
                CultureInfo korean = (CultureInfo)CultureInfo.GetCultureInfo("ko-KR").Clone();
                korean.DateTimeFormat.Calendar = new KoreanCalendar();
                CultureInfo.CurrentCulture = korean;

                Date32Array koreanDates = new Date32Array.Builder()
                    .Append(new DateTime(1, 1, 1))
                    .AppendNull()
                    .Append(new DateTime(1989, 1, 7))
                    .Append(new DateTime(2024, 2, 29))
                    .Build();
                StructType st = new StructType(new[] { new Field("d", Date32Type.Default, true) });
                using StructArray koreanStructs = new StructArray(st, 4, new IArrowArray[] { koreanDates }, ArrowBuffer.Empty);
                await AssertMatchesReference(koreanStructs, "STRUCT<d:DATE>");

                ArrowBuffer.Builder<int> listOffsets = new ArrowBuffer.Builder<int>();
                listOffsets.Append(0);
                listOffsets.Append(4);
                using ListArray koreanList = new ListArray(new ListType(Date32Type.Default), 1, listOffsets.Build(), koreanDates, ArrowBuffer.Empty);
                await AssertMatchesReference(koreanList, "ARRAY<DATE>");

                // ja-JP with overridden DateTimeFormat.Calendar = JapaneseCalendar
                CultureInfo japanese = (CultureInfo)CultureInfo.GetCultureInfo("ja-JP").Clone();
                japanese.DateTimeFormat.Calendar = new JapaneseCalendar();
                CultureInfo.CurrentCulture = japanese;

                Date32Array inRangeJapanese = new Date32Array.Builder()
                    .Append(new DateTime(1989, 1, 7))
                    .Append(new DateTime(2024, 2, 29))
                    .Build();
                using StructArray jpStructs = new StructArray(st, 2, new IArrowArray[] { inRangeJapanese }, ArrowBuffer.Empty);
                await AssertMatchesReference(jpStructs, "STRUCT<d:DATE>");

                // Out-of-range date for JapaneseCalendar must throw ArgumentOutOfRangeException just like ReferenceValue.
                Date32Array outOfRangeJapanese = new Date32Array.Builder()
                    .Append(new DateTime(1, 1, 1))
                    .Build();
                using StructArray jpOutOfRange = new StructArray(st, 1, new IArrowArray[] { outOfRangeJapanese }, ArrowBuffer.Empty);
                Assert.Throws<ArgumentOutOfRangeException>(() => ReferenceValue(jpOutOfRange, 0));
                await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => Serialize("STRUCT<d:DATE>", jpOutOfRange));
            }
            finally
            {
                CultureInfo.CurrentCulture = original;
            }
        }

        [Fact]
        public async Task DirectBuffers_UseExactSizeNativeAllocatorReleaseScratchAtEofAndRoundTripIpc()
        {
            StructType st = new StructType(new[]
            {
                new Field("i", Int32Type.Default, true),
                new Field("s", StringType.Default, true),
            });
            ListType lt = new ListType(Int64Type.Default);
            Schema schema = new Schema(new[]
            {
                new Field("col_struct", st, true, new Dictionary<string, string> { ["Spark:DataType:SqlName"] = "STRUCT<i:INT,s:STRING>" }),
                new Field("col_list", lt, true, new Dictionary<string, string> { ["Spark:DataType:SqlName"] = "ARRAY<BIGINT>" }),
            }, null);

            // Batch 0: empty (0 rows)
            RecordBatch emptyBatch = new RecordBatch(schema, new IArrowArray[]
            {
                new StructArray(st, 0, new IArrowArray[] { new Int32Array.Builder().Build(), new StringArray.Builder().Build() }, ArrowBuffer.Empty),
                new ListArray.Builder(Int64Type.Default).Build(),
            }, 0);

            // Batch 1: all nulls (3 rows)
            ArrowBuffer allNullBitmap = new ArrowBuffer.BitmapBuilder().Append(false).Append(false).Append(false).Build();
            ListArray.Builder nullListB = new ListArray.Builder(Int64Type.Default);
            nullListB.AppendNull(); nullListB.AppendNull(); nullListB.AppendNull();
            RecordBatch allNullBatch = new RecordBatch(schema, new IArrowArray[]
            {
                new StructArray(st, 3, new IArrowArray[]
                {
                    new Int32Array.Builder().Append(1).Append(2).Append(3).Build(),
                    new StringArray.Builder().Append("a").Append("b").Append("c").Build(),
                }, allNullBitmap, 3),
                nullListB.Build(),
            }, 3);

            // Batch 2 & 3: distinct non-null data retained simultaneously (tests builder reuse isolation)
            // Use 200 rows so JSON payload (~6 KB) exercises multi-kilobyte exact-size buffer padding.
            RecordBatch MakeDataBatch(int seed, int rowCount)
            {
                Int32Array.Builder ib = new Int32Array.Builder();
                StringArray.Builder sb = new StringArray.Builder();
                ListArray.Builder lb = new ListArray.Builder(Int64Type.Default);
                Int64Array.Builder vb = (Int64Array.Builder)lb.ValueBuilder;
                for (int r = 0; r < rowCount; r++)
                {
                    ib.Append(seed + r);
                    sb.Append("row_" + (seed + r));
                    lb.Append();
                    if (r == 1) vb.AppendNull(); else vb.Append(seed + r);
                    vb.Append(seed + r + 1L);
                }
                return new RecordBatch(schema, new IArrowArray[]
                {
                    new StructArray(st, rowCount, new IArrowArray[] { ib.Build(), sb.Build() }, ArrowBuffer.Empty),
                    lb.Build(),
                }, rowCount);
            }

            RecordBatch dataBatch1 = MakeDataBatch(100, 200);
            RecordBatch dataBatch2 = MakeDataBatch(500, 200);

            using StubArrowArrayStream inner = new StubArrowArrayStream(schema, new[] { emptyBatch, allNullBatch, dataBatch1, dataBatch2 });
            using ComplexTypeSerializingStream stream = new ComplexTypeSerializingStream(inner);

            // Read all batches BEFORE disposing any of them to verify scratch builders do not alias.
            List<RecordBatch> retained = new List<RecordBatch>();
            while (true)
            {
                RecordBatch? b = await stream.ReadNextRecordBatchAsync();
                if (b == null) break;
                retained.Add(b);
            }

            try
            {
                Assert.Equal(4, retained.Count);
                Assert.Equal(0, retained[0].Length);
                Assert.Equal(0, retained[0].Column(0).Length);

                // Verify scratch builders and map key cache were released on EOF before Dispose().
                Assert.False(stream.HasRetainedScratchState);

                Assert.Equal(3, retained[1].Length);
                Assert.Equal(3, retained[1].Column(0).NullCount);
                Assert.Equal(3, retained[1].Column(1).NullCount);
                for (int r = 0; r < 3; r++)
                {
                    Assert.True(retained[1].Column(0).IsNull(r));
                    Assert.True(retained[1].Column(1).IsNull(r));
                }

                // Verify batch 2 was NOT overwritten when batch 3 was serialized.
                Assert.Equal("{\"i\":100,\"s\":\"row_100\"}", ((StringArray)retained[2].Column(0)).GetString(0));
                Assert.Equal("[100,101]", ((StringArray)retained[2].Column(1)).GetString(0));
                Assert.Equal("[null,102]", ((StringArray)retained[2].Column(1)).GetString(1));

                Assert.Equal("{\"i\":500,\"s\":\"row_500\"}", ((StringArray)retained[3].Column(0)).GetString(0));
                Assert.Equal("[500,501]", ((StringArray)retained[3].Column(1)).GetString(0));

                // Verify output Arrow buffers are exact 64-byte-padded native memory (not managed ArrayPool arrays).
                StringArray col0 = (StringArray)retained[2].Column(0);
                int dataEnd = col0.ValueOffsets[col0.Length];
                int expectedDataLen = (dataEnd + 63) & ~63;
                int expectedOffsetsLen = (((col0.Length + 1) * sizeof(int)) + 63) & ~63;
                Assert.Equal(expectedDataLen, col0.ValueBuffer.Length);
                Assert.Equal(expectedOffsetsLen, col0.ValueOffsetsBuffer.Length);
                Assert.False(MemoryMarshal.TryGetArray(col0.ValueBuffer.Memory, out _));
                Assert.False(MemoryMarshal.TryGetArray(col0.ValueOffsetsBuffer.Memory, out _));

                StringArray allNullCol = (StringArray)retained[1].Column(0);
                Assert.Equal(64, allNullCol.NullBitmapBuffer.Length);
                Assert.False(MemoryMarshal.TryGetArray(allNullCol.NullBitmapBuffer.Memory, out _));

                // Verify zeroed 64-byte padding tail.
                ReadOnlySpan<byte> tail = col0.ValueBuffer.Span.Slice(dataEnd);
                for (int i = 0; i < tail.Length; i++)
                {
                    Assert.Equal(0, tail[i]);
                }

                // Verify Arrow IPC round-trip.
                using MemoryStream ms = new MemoryStream();
                using (ArrowStreamWriter ipcWriter = new ArrowStreamWriter(ms, stream.Schema, leaveOpen: true))
                {
                    await ipcWriter.WriteStartAsync();
                    foreach (RecordBatch rb in retained)
                    {
                        await ipcWriter.WriteRecordBatchAsync(rb);
                    }
                    await ipcWriter.WriteEndAsync();
                }

                ms.Position = 0;
                using ArrowStreamReader ipcReader = new ArrowStreamReader(ms);
                int readBatches = 0;
                while (true)
                {
                    using RecordBatch? roundTripped = await ipcReader.ReadNextRecordBatchAsync();
                    if (roundTripped == null) break;
                    readBatches++;
                }
                Assert.Equal(4, readBatches);
            }
            finally
            {
                foreach (RecordBatch rb in retained)
                {
                    rb.Dispose();
                }
            }
        }

        [Fact]
        public async Task OversizedBatch_DropsRetainedUtf8ScratchBeforeEof()
        {
            StructType st = new StructType(new[] { new Field("payload", StringType.Default, true) });
            Schema schema = new Schema(new[]
            {
                new Field("s", st, true, new Dictionary<string, string> { ["Spark:DataType:SqlName"] = "STRUCT<payload:STRING>" })
            }, null);

            // Batch 0 exceeds MaxRetainedBufferBytes (1 MiB) so _utf8Writer must be released before EOF.
            string largePayload = new string('x', 128 * 1024);
            StringArray.Builder largeStrings = new StringArray.Builder();
            for (int i = 0; i < 10; i++)
                largeStrings.Append(largePayload);
            RecordBatch largeBatch = new RecordBatch(schema, new IArrowArray[]
            {
                new StructArray(st, 10, new IArrowArray[] { largeStrings.Build() }, ArrowBuffer.Empty)
            }, 10);

            // Batch 1 is small and stays below the 1 MiB retention cap.
            RecordBatch smallBatch = new RecordBatch(schema, new IArrowArray[]
            {
                new StructArray(st, 1, new IArrowArray[] { new StringArray.Builder().Append("ok").Build() }, ArrowBuffer.Empty)
            }, 1);

            using StubArrowArrayStream inner = new StubArrowArrayStream(schema, new[] { largeBatch, smallBatch });
            using ComplexTypeSerializingStream stream = new ComplexTypeSerializingStream(inner);

            using (RecordBatch? first = await stream.ReadNextRecordBatchAsync())
            {
                Assert.NotNull(first);
                Assert.False(stream.HasRetainedUtf8Writer);
            }

            using (RecordBatch? second = await stream.ReadNextRecordBatchAsync())
            {
                Assert.NotNull(second);
                Assert.Equal("{\"payload\":\"ok\"}", ((StringArray)second!.Column(0)).GetString(0));
                Assert.True(stream.HasRetainedUtf8Writer);
            }

            Assert.Null(await stream.ReadNextRecordBatchAsync());
            Assert.False(stream.HasRetainedScratchState);
        }

        [Fact]
        public async Task MapKeyCache_EnforcesKeyLengthAndEntryCountBounds()
        {
            MapType mapType = new MapType(StringType.Default, Int32Type.Default);
            Schema schema = new Schema(new[]
            {
                new Field("m", mapType, true, new Dictionary<string, string> { ["Spark:DataType:SqlName"] = "MAP<STRING,INT>" })
            }, null);

            // Batch 0: one <=64-byte key (cached) and one >64-byte key (must not be cached).
            MapArray.Builder b0 = new MapArray.Builder(mapType);
            StringArray.Builder k0 = (StringArray.Builder)b0.KeyBuilder;
            Int32Array.Builder v0 = (Int32Array.Builder)b0.ValueBuilder;
            b0.Append(); k0.Append("short"); v0.Append(1);
            b0.Append(); k0.Append(new string('a', 65)); v0.Append(2);
            RecordBatch batch0 = new RecordBatch(schema, new IArrowArray[] { b0.Build() }, 2);

            // Batch 1: >2048 distinct keys (>TableCapacity) must cap cache at 1024 without hanging.
            MapArray.Builder b1 = new MapArray.Builder(mapType);
            StringArray.Builder k1 = (StringArray.Builder)b1.KeyBuilder;
            Int32Array.Builder v1 = (Int32Array.Builder)b1.ValueBuilder;
            b1.Append();
            for (int i = 0; i < 2100; i++)
            {
                k1.Append("k_" + i);
                v1.Append(i);
            }
            RecordBatch batch1 = new RecordBatch(schema, new IArrowArray[] { b1.Build() }, 1);

            using StubArrowArrayStream inner = new StubArrowArrayStream(schema, new[] { batch0, batch1 });
            using ComplexTypeSerializingStream stream = new ComplexTypeSerializingStream(inner);

            using (RecordBatch? first = await stream.ReadNextRecordBatchAsync())
            {
                Assert.NotNull(first);
                Assert.Equal(1, stream.MapKeyCacheCount);
            }

            Task<RecordBatch?> readSecond = Task.Run(async () => await stream.ReadNextRecordBatchAsync());
            Task completed = await Task.WhenAny(readSecond, Task.Delay(TimeSpan.FromSeconds(5)));
            Assert.Same(readSecond, completed);
            using (RecordBatch? second = await readSecond)
            {
                Assert.NotNull(second);
                Assert.Equal(1024, stream.MapKeyCacheCount);
            }

            Assert.Null(await stream.ReadNextRecordBatchAsync());
            Assert.Equal(0, stream.MapKeyCacheCount);
        }

        [Theory]
        [InlineData("INT", false)]
        [InlineData("INT", true)]
        [InlineData("BIGINT", false)]
        [InlineData("BIGINT", true)]
        [InlineData("DOUBLE", false)]
        [InlineData("DOUBLE", true)]
        [InlineData("STRING", false)]
        [InlineData("STRING", true)]
        public async Task SpecializedLists_NonNullAndNullableMatchReference(string elementType, bool includeNulls)
        {
            IArrowArray list = elementType switch
            {
                "INT" => BuildPrimitiveList(Int32Type.Default, (Int32Array.Builder b) =>
                {
                    b.Append(1);
                    if (includeNulls) b.AppendNull();
                    b.Append(-5);
                }),
                "BIGINT" => BuildPrimitiveList(Int64Type.Default, (Int64Array.Builder b) =>
                {
                    b.Append(long.MinValue);
                    if (includeNulls) b.AppendNull();
                    b.Append(long.MaxValue);
                }),
                "DOUBLE" => BuildPrimitiveList(DoubleType.Default, (DoubleArray.Builder b) =>
                {
                    b.Append(0.0);
                    if (includeNulls) b.AppendNull();
                    b.Append(-1.5);
                    b.Append(3.25);
                }),
                "STRING" => BuildPrimitiveList(StringType.Default, (StringArray.Builder b) =>
                {
                    b.Append("hello");
                    if (includeNulls) b.AppendNull();
                    b.Append("quote\"雪");
                }),
                _ => throw new ArgumentOutOfRangeException(nameof(elementType)),
            };

            using (list)
            {
                await AssertMatchesReference(list, $"ARRAY<{elementType}>");
            }
        }

        private static ListArray BuildPrimitiveList<TBuilder>(IArrowType valueType, Action<TBuilder> appendElements)
            where TBuilder : class
        {
            ListArray.Builder builder = new ListArray.Builder(valueType);
            builder.Append();
            appendElements((TBuilder)(object)builder.ValueBuilder);
            builder.Append(); // empty list row
            return builder.Build();
        }

        private static StringArray BuildRawStringArray(byte[][] values)
        {
            ArrowBuffer.Builder<int> offsets = new ArrowBuffer.Builder<int>();
            ArrowBuffer.Builder<byte> data = new ArrowBuffer.Builder<byte>();
            int pos = 0;
            offsets.Append(0);
            foreach (byte[] v in values)
            {
                data.Append(v);
                pos += v.Length;
                offsets.Append(pos);
            }
            return new StringArray(values.Length, offsets.Build(), data.Build(), ArrowBuffer.Empty, 0, 0);
        }

        // ----- helpers -----------------------------------------------------

        private static async Task AssertMatchesReference(IArrowArray array, string sqlName)
        {
            JsonSerializerOptions options = new JsonSerializerOptions { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };
            Schema schema = new Schema(new[] { new Field("c", array.Data.DataType, true,
                new Dictionary<string, string> { ["Spark:DataType:SqlName"] = sqlName }) }, null);
            using StubArrowArrayStream inner = new StubArrowArrayStream(schema, new[] { new RecordBatch(schema, new[] { array }, array.Length) });
            using ComplexTypeSerializingStream stream = new ComplexTypeSerializingStream(inner);
            using RecordBatch? result = await stream.ReadNextRecordBatchAsync();
            StringArray actual = Assert.IsType<StringArray>(result!.Column(0));
            Assert.IsType<StringType>(stream.Schema.GetFieldByIndex(0).DataType);
            for (int row = 0; row < array.Length; row++)
            {
                Assert.Equal(array.IsNull(row), actual.IsNull(row));
                if (!array.IsNull(row))
                {
                    byte[] expected = JsonSerializer.SerializeToUtf8Bytes(ReferenceValue(array, row), options);
                    Assert.Equal(expected, actual.GetBytes(row).ToArray());
                }
            }
            Assert.Null(await stream.ReadNextRecordBatchAsync());
        }

        private static IArrowArray NestValue(IArrowArray value, string sqlType)
        {
            if (sqlType == "STRUCT")
                return new StructArray(new StructType(new[] { new Field("value", value.Data.DataType, true) }),
                    1, new[] { value }, ArrowBuffer.Empty);

            ArrowBuffer offsets = new ArrowBuffer.Builder<int>().Append(0).Append(1).Build();
            if (sqlType == "MAP")
            {
                StructType entryType = new StructType(new[]
                {
                    new Field("key", StringType.Default, false),
                    new Field("value", value.Data.DataType, true),
                });
                StructArray entries = new StructArray(entryType, 1, new IArrowArray[]
                {
                    new StringArray.Builder().Append("key").Build(), value,
                }, ArrowBuffer.Empty);
                return new MapArray(new MapType(StringType.Default, value.Data.DataType), 1,
                    offsets, entries, ArrowBuffer.Empty);
            }

            return new ListArray(new ListType(value.Data.DataType), 1, offsets, value, ArrowBuffer.Empty);
        }

        private static object? ReferenceValue(IArrowArray array, int index)
        {
            if (array.IsNull(index)) return null;
            if (array is ListArray list)
            {
                int start = list.ValueOffsets[index];
                int end = list.ValueOffsets[index + 1];
                if (list.Values is StructArray entries && ((StructType)entries.Data.DataType).Fields.Select(field => field.Name).SequenceEqual(new[] { "key", "value" }))
                {
                    SortedDictionary<string, object?> map = new SortedDictionary<string, object?>();
                    for (int element = start; element < end; element++)
                        map[ReferenceValue(entries.Fields[0], element)?.ToString() ?? "null"] = ReferenceValue(entries.Fields[1], element);
                    return map;
                }
                return Enumerable.Range(start, end - start).Select(element => ReferenceValue(list.Values, element)).ToList();
            }
            if (array is StructArray structure)
            {
                Dictionary<string, object?> fields = new Dictionary<string, object?>();
                StructType type = (StructType)structure.Data.DataType;
                for (int field = 0; field < type.Fields.Count; field++)
                    fields[type.Fields[field].Name] = ReferenceValue(structure.Fields[field], index);
                return fields;
            }
            return array switch
            {
                Decimal128Array values => JsonNode.Parse(values.GetString(index)!),
                Decimal256Array values => JsonNode.Parse(values.GetString(index)!),
                Date32Array values => values.GetDateTime(index)?.ToString("yyyy-MM-dd"),
                YearMonthIntervalArray values => IntervalSerializingStream.FormatYearMonth(values.GetValue(index)!.Value.Months),
                DurationArray values => IntervalSerializingStream.FormatDuration(values.GetValue(index)!.Value, ((DurationType)values.Data.DataType).Unit),
                _ => array.ValueAt(index, StructResultType.Object),
            };
        }

        private static async Task<string?> Serialize(string sqlName, IArrowArray nativeArray)
        {
            Schema manifestSchema = new Schema.Builder()
                .Field(new Field("c", StringType.Default, nullable: true,
                    new Dictionary<string, string> { ["Spark:DataType:SqlName"] = sqlName }))
                .Build();
            Schema nativeSchema = new Schema.Builder()
                .Field(new Field("c", nativeArray.Data.DataType, nullable: true))
                .Build();
            RecordBatch batch = new RecordBatch(nativeSchema, new[] { nativeArray }, nativeArray.Length);

            using IArrowArrayStream inner = new StubArrowArrayStream(manifestSchema, new[] { batch });
            using ComplexTypeSerializingStream stream = new ComplexTypeSerializingStream(inner);
            RecordBatch? result = await stream.ReadNextRecordBatchAsync(CancellationToken.None);
            Assert.NotNull(result);
            StringArray outArray = Assert.IsType<StringArray>(result!.Column(0));
            return outArray.GetString(0);
        }

        private sealed class StubArrowArrayStream : IArrowArrayStream
        {
            private readonly Queue<RecordBatch> _batches;

            public StubArrowArrayStream(Schema schema, IEnumerable<RecordBatch> batches)
            {
                Schema = schema;
                _batches = new Queue<RecordBatch>(batches);
            }

            public Schema Schema { get; }

            public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default) =>
                new ValueTask<RecordBatch?>(_batches.Count > 0 ? _batches.Dequeue() : null);

            public void Dispose() { }
        }
    }
}
