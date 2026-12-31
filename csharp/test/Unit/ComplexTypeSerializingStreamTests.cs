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
using Apache.Arrow.Memory;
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
                new BinaryArray.Builder().Append(new byte[] { 0, 255, 1 }.AsSpan()).AppendNull().Append(ReadOnlySpan<byte>.Empty).Build(),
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

        // Note: Apache.Arrow 23.0.0's NestedType constructor rejects 0-field StructType schemas.
        [Theory]
        [InlineData("ARRAY", "empty-list")]
        [InlineData("ARRAY", "empty-map")]
        [InlineData("STRUCT", "empty-list")]
        [InlineData("STRUCT", "empty-map")]
        [InlineData("MAP", "empty-list")]
        [InlineData("MAP", "empty-map")]
        public async Task NestedEmptyContainers_KeepTheSerializerDepthLimit(string parentType, string innerKind)
        {
            IArrowArray array = innerKind switch
            {
                "empty-list" => new ListArray(
                    new ListType(Int32Type.Default),
                    1,
                    new ArrowBuffer.Builder<int>().Append(0).Append(0).Build(),
                    new Int32Array.Builder().Build(),
                    ArrowBuffer.Empty),
                "empty-map" => new MapArray(
                    new MapType(StringType.Default, Int32Type.Default),
                    1,
                    new ArrowBuffer.Builder<int>().Append(0).Append(0).Build(),
                    new StructArray(
                        new StructType(new[]
                        {
                            new Field("key", StringType.Default, false),
                            new Field("value", Int32Type.Default, true),
                        }),
                        0,
                        new IArrowArray[] { new StringArray.Builder().Build(), new Int32Array.Builder().Build() },
                        ArrowBuffer.Empty),
                    ArrowBuffer.Empty),
                _ => throw new ArgumentOutOfRangeException(nameof(innerKind)),
            };

            for (int depth = 0; depth < 63; depth++)
                array = NestValue(array, parentType);
            await AssertMatchesReference(array, parentType + "<nested>");

            using IArrowArray tooDeep = NestValue(array, parentType);
            Assert.Throws<JsonException>(() => JsonSerializer.Serialize(ReferenceValue(tooDeep, 0)));
            await Assert.ThrowsAsync<JsonException>(() => Serialize(parentType + "<nested>", tooDeep));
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
        public async Task InvalidUtf8Bytes_InStringsStructsListsAndMaps_MatchReference()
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
            };

            using StringArray rawStrings = BuildRawStringArray(rawSamples);

            ArrowBuffer.Builder<int> listOffsets = new ArrowBuffer.Builder<int>();
            listOffsets.Append(0);
            listOffsets.Append(rawSamples.Length);
            using ListArray list = new ListArray(new ListType(StringType.Default), 1, listOffsets.Build(), rawStrings, ArrowBuffer.Empty);
            await AssertMatchesReference(list, "ARRAY<STRING>");

            StructType st = new StructType(new[] { new Field("s", StringType.Default, true) });
            using StructArray structs = new StructArray(st, rawSamples.Length, new IArrowArray[] { rawStrings }, ArrowBuffer.Empty);
            await AssertMatchesReference(structs, "STRUCT<s:STRING>");

            StructType entryType = new StructType(new[]
            {
                new Field("key", StringType.Default, false),
                new Field("value", StringType.Default, true),
            });
            using StringArray mapValues = BuildRawStringArray(Enumerable.Reverse(rawSamples).ToArray());
            using StructArray mapEntries = new StructArray(entryType, rawSamples.Length, new IArrowArray[] { rawStrings, mapValues }, ArrowBuffer.Empty);
            ArrowBuffer.Builder<int> mapOffsets = new ArrowBuffer.Builder<int>();
            mapOffsets.Append(0);
            mapOffsets.Append(rawSamples.Length);
            using MapArray map = new MapArray(new MapType(StringType.Default, StringType.Default), 1, mapOffsets.Build(), mapEntries, ArrowBuffer.Empty);
            await AssertMatchesReference(map, "MAP<STRING,STRING>");
        }

        [Fact]
        public async Task DirectUtf8StringCutoff_EnforcesBoundAndFallsBackCleanly()
        {
#if NET8_0_OR_GREATER
            Assert.True(ComplexTypeSerializingStream.CanWriteDirectUtf8(Encoding.UTF8.GetBytes("hello雪")));
            Assert.False(ComplexTypeSerializingStream.CanWriteDirectUtf8(new byte[] { 0xFF }));

            byte[] atDefaultLimit = new byte[ComplexTypeSerializingStream.DefaultMaxDirectUtf8Bytes];
            byte[] overDefaultLimit = new byte[ComplexTypeSerializingStream.DefaultMaxDirectUtf8Bytes + 1];
            Assert.True(ComplexTypeSerializingStream.CanWriteDirectUtf8(atDefaultLimit));
            Assert.False(ComplexTypeSerializingStream.CanWriteDirectUtf8(overDefaultLimit));

            // Small internal cutoff exercises both direct UTF-8 (<= 8 bytes) and string fallback (> 8 bytes).
            Assert.True(ComplexTypeSerializingStream.CanWriteDirectUtf8(Encoding.UTF8.GetBytes("12345678"), maxDirectUtf8Bytes: 8));
            Assert.False(ComplexTypeSerializingStream.CanWriteDirectUtf8(Encoding.UTF8.GetBytes("123456789"), maxDirectUtf8Bytes: 8));
#else
            Assert.False(ComplexTypeSerializingStream.CanWriteDirectUtf8(Encoding.UTF8.GetBytes("hello")));
#endif

            string[] values =
            {
                "short",
                "12345678",
                "\"escaped_over_cutoff_雪😀",
                new string('雪', 20),
            };
            StringArray.Builder strBuilder = new StringArray.Builder();
            foreach (string v in values) strBuilder.Append(v);
            StructType st = new StructType(new[] { new Field("s", StringType.Default, true) });
            using StructArray structs = new StructArray(st, values.Length, new IArrowArray[] { strBuilder.Build() }, ArrowBuffer.Empty);

            Schema schema = new Schema(new[]
            {
                new Field("c", st, true, new Dictionary<string, string> { ["Spark:DataType:SqlName"] = "STRUCT<s:STRING>" })
            }, null);
            using StubArrowArrayStream inner = new StubArrowArrayStream(schema, new[] { new RecordBatch(schema, new IArrowArray[] { structs }, values.Length) });
            using ComplexTypeSerializingStream stream = new ComplexTypeSerializingStream(inner, MemoryAllocator.Default.Value, maxDirectUtf8Bytes: 8);
            using RecordBatch? result = await stream.ReadNextRecordBatchAsync();

            StringArray actual = Assert.IsType<StringArray>(result!.Column(0));
            JsonSerializerOptions options = new JsonSerializerOptions { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };
            for (int r = 0; r < values.Length; r++)
            {
                byte[] expected = JsonSerializer.SerializeToUtf8Bytes(ReferenceValue(structs, r), options);
                Assert.Equal(expected, actual.GetBytes(r).ToArray());
            }
            Assert.Null(await stream.ReadNextRecordBatchAsync());
        }

        [Fact]
        public void ArrowUtf8BufferWriter_DecouplesTemporaryRowReservationsNearLimit()
        {
            // Committed 48 bytes + UTF-16 sizeHint (3 * 10 + 2 = 32 -> 80 > 64) spills into a temporary
            // ArrayPool buffer, then commits only the 12 actual ASCII JSON bytes (48 + 12 = 60 <= 64).
            ComplexTypeSerializingStream.ArrowUtf8BufferWriter writer =
                new ComplexTypeSerializingStream.ArrowUtf8BufferWriter(directReserveLimit: 64, maxBufferBytes: 64);

            Span<byte> prefix = writer.GetSpan(48);
            prefix.Slice(0, 48).Fill((byte)'a');
            writer.Advance(48);
            Assert.Equal(48, writer.WrittenCount);
            Assert.Equal(0, writer.SpillCount);

            using (Utf8JsonWriter jsonWriter = new Utf8JsonWriter(writer, new JsonWriterOptions { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping }))
            {
                jsonWriter.WriteStringValue("0123456789");
                jsonWriter.Flush();
            }

            Assert.True(writer.SpillCount > 0);
            Assert.Equal(60, writer.WrittenCount);

            // Large worst-case sizeHint (4096) with small actual advance (4) must not expand committed builder to 4096.
            Span<byte> bigHint = writer.GetSpan(4096);
            bigHint.Slice(0, 4).Fill((byte)'z');
            writer.Advance(4);
            Assert.Equal(64, writer.WrittenCount);
            Assert.True(writer.Capacity < 4096);

            using (ArrowBuffer built = writer.BuildBuffer(MemoryAllocator.Default.Value))
            {
                Assert.Equal(64, built.Length);
                Assert.Equal(new string('a', 48) + "\"0123456789\"zzzz", Encoding.UTF8.GetString(built.Span.Slice(0, 64).ToArray()));
            }

            // Exceeding maxBufferBytes on actual emitted bytes must throw OverflowException and release spill.
            Span<byte> overflowSpan = writer.GetSpan(16);
            overflowSpan.Slice(0, 1).Fill((byte)'b');
            Assert.Throws<OverflowException>(() => writer.Advance(1));

            // Uncommitted spill buffer after a simulated mid-row error must clean up via ReleaseSpillBuffer/Clear.
            _ = writer.GetSpan(32);
            writer.Clear();
            Assert.Equal(0, writer.WrittenCount);
        }

        [Fact]
        public async Task DirectBuffers_UseExactSizeNativeAllocatorAndRoundTripIpc()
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

            RecordBatch emptyBatch = new RecordBatch(schema, new IArrowArray[]
            {
                new StructArray(st, 0, new IArrowArray[] { new Int32Array.Builder().Build(), new StringArray.Builder().Build() }, ArrowBuffer.Empty),
                new ListArray.Builder(Int64Type.Default).Build(),
            }, 0);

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

            // Use 203 rows (non-multiple of 8) with distinct top-level null patterns across consecutive
            // batches to verify validity scratch reuse, unused bitmap high bits, and full IPC fidelity.
            RecordBatch MakeMixedNullBatch(int seed, int rowCount, Func<int, bool> structNull, Func<int, bool> listNull)
            {
                Int32Array.Builder ib = new Int32Array.Builder();
                StringArray.Builder sb = new StringArray.Builder();
                ArrowBuffer.BitmapBuilder structBits = new ArrowBuffer.BitmapBuilder(rowCount);
                int structNullCount = 0;

                ListArray.Builder lb = new ListArray.Builder(Int64Type.Default);
                Int64Array.Builder vb = (Int64Array.Builder)lb.ValueBuilder;

                for (int r = 0; r < rowCount; r++)
                {
                    bool sNull = structNull(r);
                    structBits.Append(!sNull);
                    if (sNull) structNullCount++;
                    ib.Append(seed + r);
                    sb.Append("row_" + (seed + r));

                    if (listNull(r))
                    {
                        lb.AppendNull();
                    }
                    else
                    {
                        lb.Append();
                        if (r == 1) vb.AppendNull(); else vb.Append(seed + r);
                        vb.Append(seed + r + 1L);
                    }
                }
                return new RecordBatch(schema, new IArrowArray[]
                {
                    new StructArray(st, rowCount, new IArrowArray[] { ib.Build(), sb.Build() }, structBits.Build(), structNullCount),
                    lb.Build(),
                }, rowCount);
            }

            RecordBatch dataBatch1 = MakeMixedNullBatch(100, 203, r => r == 0 || r == 5 || r == 202, r => r == 2 || r == 199);
            RecordBatch dataBatch2 = MakeMixedNullBatch(500, 203, r => r == 1 || r == 7 || r == 100, r => r == 0 || r == 3 || r == 202);

            using StubArrowArrayStream inner = new StubArrowArrayStream(schema, new[] { emptyBatch, allNullBatch, dataBatch1, dataBatch2 });
            using ComplexTypeSerializingStream stream = new ComplexTypeSerializingStream(inner);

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
                Assert.False(stream.HasRetainedScratchState);

                StringArray allNullCol = Assert.IsType<StringArray>(retained[1].Column(0));
                Assert.Equal(3, allNullCol.NullCount);
                Assert.Equal(0, allNullCol.ValueBuffer.Length);
                Assert.Equal(64, allNullCol.ValueOffsetsBuffer.Length);
                Assert.Equal(64, allNullCol.NullBitmapBuffer.Length);
                Assert.False(MemoryMarshal.TryGetArray(allNullCol.ValueOffsetsBuffer.Memory, out _));
                Assert.False(MemoryMarshal.TryGetArray(allNullCol.NullBitmapBuffer.Memory, out _));
                AssertZeroedPaddingTail(allNullCol.ValueOffsetsBuffer, (3 + 1) * sizeof(int));
                AssertZeroedPaddingTail(allNullCol.NullBitmapBuffer, (3 + 7) >> 3);
                for (int r = 0; r < 3; r++)
                {
                    Assert.True(allNullCol.IsNull(r));
                    Assert.True(retained[1].Column(1).IsNull(r));
                }

                // Spot-check batch isolation and distinct null bitmaps across consecutive batches.
                StringArray b1s = Assert.IsType<StringArray>(retained[2].Column(0));
                StringArray b1l = Assert.IsType<StringArray>(retained[2].Column(1));
                StringArray b2s = Assert.IsType<StringArray>(retained[3].Column(0));
                StringArray b2l = Assert.IsType<StringArray>(retained[3].Column(1));

                Assert.True(b1s.IsNull(0));
                Assert.Equal("{\"i\":101,\"s\":\"row_101\"}", b1s.GetString(1));
                Assert.True(b1s.IsNull(202));
                Assert.Equal("[100,101]", b1l.GetString(0));
                Assert.Equal("[null,102]", b1l.GetString(1));
                Assert.True(b1l.IsNull(2));

                Assert.Equal("{\"i\":500,\"s\":\"row_500\"}", b2s.GetString(0));
                Assert.True(b2s.IsNull(1));
                Assert.Equal("{\"i\":702,\"s\":\"row_702\"}", b2s.GetString(202));
                Assert.True(b2l.IsNull(0));
                Assert.Equal("[null,502]", b2l.GetString(1));
                Assert.True(b2l.IsNull(202));

                foreach (StringArray col in new[] { b1s, b1l, b2s, b2l })
                {
                    int dataEnd = col.ValueOffsets[col.Length];
                    int offsetByteLen = (col.Length + 1) * sizeof(int);
                    int bitmapByteLen = (col.Length + 7) >> 3;
                    Assert.Equal((dataEnd + 63) & ~63, col.ValueBuffer.Length);
                    Assert.Equal((offsetByteLen + 63) & ~63, col.ValueOffsetsBuffer.Length);
                    Assert.Equal((bitmapByteLen + 63) & ~63, col.NullBitmapBuffer.Length);
                    Assert.False(MemoryMarshal.TryGetArray(col.ValueBuffer.Memory, out _));
                    Assert.False(MemoryMarshal.TryGetArray(col.ValueOffsetsBuffer.Memory, out _));
                    Assert.False(MemoryMarshal.TryGetArray(col.NullBitmapBuffer.Memory, out _));
                    AssertZeroedPaddingTail(col.ValueBuffer, dataEnd);
                    AssertZeroedPaddingTail(col.ValueOffsetsBuffer, offsetByteLen);
                    AssertZeroedPaddingTail(col.NullBitmapBuffer, bitmapByteLen);
                    AssertUnusedBitmapHighBitsZero(col.NullBitmapBuffer, col.Length);
                }

                using MemoryStream ms = new MemoryStream();
                using (ArrowStreamWriter ipcWriter = new ArrowStreamWriter(ms, stream.Schema, leaveOpen: true))
                {
                    await ipcWriter.WriteStartAsync();
                    foreach (RecordBatch rb in retained)
                        await ipcWriter.WriteRecordBatchAsync(rb);
                    await ipcWriter.WriteEndAsync();
                }

                ms.Position = 0;
                using ArrowStreamReader ipcReader = new ArrowStreamReader(ms);
                int readBatches = 0;
                while (true)
                {
                    using RecordBatch? roundTripped = await ipcReader.ReadNextRecordBatchAsync();
                    if (roundTripped == null) break;
                    RecordBatch expected = retained[readBatches++];
                    Assert.Equal(expected.Length, roundTripped.Length);
                    Assert.Equal(expected.ColumnCount, roundTripped.ColumnCount);
                    for (int c = 0; c < expected.ColumnCount; c++)
                    {
                        StringArray expCol = Assert.IsType<StringArray>(expected.Column(c));
                        StringArray actCol = Assert.IsType<StringArray>(roundTripped.Column(c));
                        Assert.Equal(expCol.NullCount, actCol.NullCount);
                        for (int r = 0; r < expected.Length; r++)
                        {
                            Assert.Equal(expCol.IsNull(r), actCol.IsNull(r));
                            if (!expCol.IsNull(r))
                                Assert.Equal(expCol.GetString(r), actCol.GetString(r));
                        }
                    }
                }
                Assert.Equal(4, readBatches);
            }
            finally
            {
                foreach (RecordBatch rb in retained)
                    rb.Dispose();
            }
        }

        [Fact]
        public async Task ExceptionPaths_DisposePartiallyAllocatedNativeBuffers()
        {
            StructType smallStruct = new StructType(new[] { new Field("v", Int32Type.Default, true) });
            Schema buildFailSchema = new Schema(new[]
            {
                new Field("s", smallStruct, true, new Dictionary<string, string> { ["Spark:DataType:SqlName"] = "STRUCT<v:INT>" })
            }, null);

            RecordBatch MakeNullableStructBatch() => new RecordBatch(buildFailSchema, new IArrowArray[]
            {
                new StructArray(
                    smallStruct,
                    2,
                    new IArrowArray[] { new Int32Array.Builder().Append(1).AppendNull().Build() },
                    new ArrowBuffer.BitmapBuilder().Append(true).Append(false).Build(),
                    1)
            }, 2);

            foreach (int failOnCall in new[] { 2, 3 })
            {
                TrackingFailingAllocator allocator = new TrackingFailingAllocator(failOnCall);
                using StubArrowArrayStream inner = new StubArrowArrayStream(buildFailSchema, new[] { MakeNullableStructBatch() });
                using ComplexTypeSerializingStream stream = new ComplexTypeSerializingStream(inner, allocator);
                await Assert.ThrowsAsync<OutOfMemoryException>(() => stream.ReadNextRecordBatchAsync().AsTask());
                Assert.Equal(failOnCall, allocator.TotalAllocations);
                Assert.Equal(0, allocator.ActiveAllocations);
            }

            RecordBatch allNullStructBatch = new RecordBatch(buildFailSchema, new IArrowArray[]
            {
                new StructArray(
                    smallStruct,
                    2,
                    new IArrowArray[] { new Int32Array.Builder().AppendNull().AppendNull().Build() },
                    new ArrowBuffer.BitmapBuilder().Append(false).Append(false).Build(),
                    2)
            }, 2);
            {
                TrackingFailingAllocator allocator = new TrackingFailingAllocator(failOnCall: 2);
                using StubArrowArrayStream inner = new StubArrowArrayStream(buildFailSchema, new[] { allNullStructBatch });
                using ComplexTypeSerializingStream stream = new ComplexTypeSerializingStream(inner, allocator);
                await Assert.ThrowsAsync<OutOfMemoryException>(() => stream.ReadNextRecordBatchAsync().AsTask());
                Assert.Equal(2, allocator.TotalAllocations);
                Assert.Equal(0, allocator.ActiveAllocations);
            }

            ListType dblListType = new ListType(DoubleType.Default);
            Schema multiColSchema = new Schema(new[]
            {
                new Field("c0", smallStruct, true, new Dictionary<string, string> { ["Spark:DataType:SqlName"] = "STRUCT<v:INT>" }),
                new Field("scalar", Int32Type.Default, true),
                new Field("c2", dblListType, true, new Dictionary<string, string> { ["Spark:DataType:SqlName"] = "ARRAY<DOUBLE>" }),
            }, null);

            using Int32Array scalarCol = new Int32Array.Builder().Append(42).Build();
            ListArray.Builder nanList = new ListArray.Builder(DoubleType.Default);
            nanList.Append();
            ((DoubleArray.Builder)nanList.ValueBuilder).Append(double.NaN);
            RecordBatch multiColBatch = new RecordBatch(multiColSchema, new IArrowArray[]
            {
                new StructArray(smallStruct, 1, new IArrowArray[] { new Int32Array.Builder().Append(7).Build() }, ArrowBuffer.Empty),
                scalarCol,
                nanList.Build(),
            }, 1);

            {
                TrackingFailingAllocator allocator = new TrackingFailingAllocator();
                using StubArrowArrayStream inner = new StubArrowArrayStream(multiColSchema, new[] { multiColBatch });
                using ComplexTypeSerializingStream stream = new ComplexTypeSerializingStream(inner, allocator);
                await Assert.ThrowsAsync<ArgumentException>(() => stream.ReadNextRecordBatchAsync().AsTask());
                Assert.True(allocator.TotalAllocations >= 2);
                Assert.Equal(0, allocator.ActiveAllocations);
                Assert.Equal(42, scalarCol.GetValue(0));
            }
        }

        [Fact]
        public async Task OversizedBatch_DropsRetainedScratchOnCompletionAndMidBatchError()
        {
            StructType st = new StructType(new[]
            {
                new Field("payload", StringType.Default, true),
                new Field("score", DoubleType.Default, true),
            });
            Schema schema = new Schema(new[]
            {
                new Field("s", st, true, new Dictionary<string, string> { ["Spark:DataType:SqlName"] = "STRUCT<payload:STRING,score:DOUBLE>" })
            }, null);

            RecordBatch MakeLargeBatch(double lastScore)
            {
                string chunk = new string('x', 128 * 1024);
                StringArray.Builder payloads = new StringArray.Builder();
                DoubleArray.Builder scores = new DoubleArray.Builder();
                for (int i = 0; i < 9; i++)
                {
                    payloads.Append(chunk);
                    scores.Append(1.0);
                }
                payloads.Append("end");
                scores.Append(lastScore);
                return new RecordBatch(schema, new IArrowArray[]
                {
                    new StructArray(st, 10, new IArrowArray[] { payloads.Build(), scores.Build() }, ArrowBuffer.Empty)
                }, 10);
            }

            RecordBatch smallBatch = new RecordBatch(schema, new IArrowArray[]
            {
                new StructArray(st, 1, new IArrowArray[]
                {
                    new StringArray.Builder().Append("ok").Build(),
                    new DoubleArray.Builder().Append(2.5).Build(),
                }, ArrowBuffer.Empty)
            }, 1);

            using (StubArrowArrayStream inner = new StubArrowArrayStream(schema, new[] { MakeLargeBatch(1.0), smallBatch }))
            using (ComplexTypeSerializingStream stream = new ComplexTypeSerializingStream(inner))
            {
                using (RecordBatch? first = await stream.ReadNextRecordBatchAsync())
                {
                    Assert.NotNull(first);
                    Assert.False(stream.HasRetainedUtf8Writer);
                }
                using (RecordBatch? second = await stream.ReadNextRecordBatchAsync())
                {
                    Assert.NotNull(second);
                    Assert.Equal("{\"payload\":\"ok\",\"score\":2.5}", ((StringArray)second!.Column(0)).GetString(0));
                    Assert.True(stream.HasRetainedUtf8Writer);
                }
                Assert.Null(await stream.ReadNextRecordBatchAsync());
                Assert.False(stream.HasRetainedScratchState);
            }

            using (StubArrowArrayStream inner = new StubArrowArrayStream(schema, new[] { MakeLargeBatch(double.NaN) }))
            using (ComplexTypeSerializingStream stream = new ComplexTypeSerializingStream(inner))
            {
                await Assert.ThrowsAsync<ArgumentException>(() => stream.ReadNextRecordBatchAsync().AsTask());
                Assert.False(stream.HasRetainedUtf8Writer);
            }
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

        private static void AssertZeroedPaddingTail(ArrowBuffer buffer, int dataEnd)
        {
            ReadOnlySpan<byte> tail = buffer.Span.Slice(dataEnd);
            for (int i = 0; i < tail.Length; i++)
                Assert.Equal(0, tail[i]);
        }

        private static void AssertUnusedBitmapHighBitsZero(ArrowBuffer bitmapBuffer, int rowCount)
        {
            int rem = rowCount & 7;
            if (rem == 0)
                return;
            byte lastByte = bitmapBuffer.Span[rowCount >> 3];
            byte unusedMask = (byte)(0xFF << rem);
            Assert.Equal(0, lastByte & unusedMask);
        }

        private sealed class TrackingFailingAllocator : MemoryAllocator
        {
            private readonly MemoryAllocator _inner;
            private readonly int _failOnCall;
            private int _calls;
            private int _active;

            public TrackingFailingAllocator(int failOnCall = 0)
            {
                _inner = MemoryAllocator.Default.Value;
                _failOnCall = failOnCall;
            }

            public int TotalAllocations => _calls;

            public int ActiveAllocations => _active;

            protected override IMemoryOwner<byte> AllocateInternal(int length, out int bytesAllocated)
            {
                int call = Interlocked.Increment(ref _calls);
                if (_failOnCall > 0 && call == _failOnCall)
                    throw new OutOfMemoryException($"Simulated allocation failure on call {call}");

                IMemoryOwner<byte> innerOwner = _inner.Allocate(length);
                bytesAllocated = innerOwner.Memory.Length;
                Interlocked.Increment(ref _active);
                return new TrackedOwner(innerOwner, this);
            }

            private sealed class TrackedOwner : IMemoryOwner<byte>
            {
                private readonly IMemoryOwner<byte> _inner;
                private readonly TrackingFailingAllocator _parent;
                private int _disposed;

                public TrackedOwner(IMemoryOwner<byte> inner, TrackingFailingAllocator parent)
                {
                    _inner = inner;
                    _parent = parent;
                }

                public Memory<byte> Memory => _inner.Memory;

                public void Dispose()
                {
                    if (Interlocked.Exchange(ref _disposed, 1) == 0)
                    {
                        _inner.Dispose();
                        Interlocked.Decrement(ref _parent._active);
                    }
                }
            }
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
