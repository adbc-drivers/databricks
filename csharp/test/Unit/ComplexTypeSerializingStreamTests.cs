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
using System.Linq;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Apache.Arrow;
using Apache.Arrow.Adbc.Extensions;
using Apache.Arrow.Arrays;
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
        public async Task Array_TimestampWithoutTimezone_MatchesObjectSerialization()
        {
            ListArray.Builder b = new ListArray.Builder(new TimestampType(TimeUnit.Microsecond, (string?)null));
            TimestampArray.Builder vb = (TimestampArray.Builder)b.ValueBuilder;
            b.Append();
            vb.Append(new DateTimeOffset(2024, 1, 1, 7, 0, 0, TimeSpan.Zero));
            Assert.Equal("[\"2024-01-01T07:00:00+00:00\"]",
                await Serialize("ARRAY<TIMESTAMP_NTZ>", b.Build()));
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

        [Theory]
        [InlineData(false, "[\"AQID\",\"\",null]", "[{\"binary\":\"AQID\"},{\"binary\":\"\"},{\"binary\":null}]", "{\"a\":\"AQID\",\"b\":\"\",\"c\":null}")]
        [InlineData(true, "[\"AQI=\",null,\"/v8=\"]", "[{\"binary\":\"AQI=\"},{\"binary\":null},{\"binary\":\"/v8=\"}]", "{\"a\":\"AQI=\",\"b\":null,\"c\":\"/v8=\"}")]
        public async Task BinaryStorageTypes_WriteBase64InListsStructsAndMapValues(bool fixedSize, string listJson, string structJson, string mapJson)
        {
            IArrowArray values = fixedSize
                ? new FixedSizeBinaryArray(new ArrayData(new FixedSizeBinaryType(2), 4, 1, 0,
                    new[]
                    {
                        new ArrowBuffer.BitmapBuilder().Append(true).Append(true).Append(false).Append(true).Build(),
                        new ArrowBuffer(new byte[] { 9, 9, 1, 2, 0, 0, 254, 255 }),
                    }, System.Array.Empty<ArrayData>()))
                : new LargeBinaryArray.Builder().Append(new byte[] { 9 }).Append(new byte[] { 1, 2, 3 })
                    .Append(System.Array.Empty<byte>()).AppendNull().Build();
            IArrowArray sliced = ArrowArrayFactory.Slice(values, 1, 3);
            Assert.Equal(1, sliced.Offset);
            ArrowBuffer offsets = new ArrowBuffer.Builder<int>().Append(0).Append(3).Build();
            ListArray list = new ListArray(new ListType(sliced.Data.DataType), 1, offsets, sliced, ArrowBuffer.Empty);
            Assert.Equal(listJson, await Serialize("ARRAY<BINARY>", list));

            StructType type = new StructType(new[] { new Field("binary", sliced.Data.DataType, true) });
            StructArray structures = new StructArray(type, 3, new[] { sliced }, ArrowBuffer.Empty);
            ListArray structList = new ListArray(new ListType(type), 1, offsets, structures, ArrowBuffer.Empty);
            Assert.Equal(structJson, await Serialize("ARRAY<STRUCT<binary:BINARY>>", structList));

            StructType entryType = new StructType(new[]
            {
                new Field("key", StringType.Default, false),
                new Field("value", sliced.Data.DataType, true),
            });
            StructArray entries = new StructArray(entryType, 3, new IArrowArray[]
            {
                new StringArray.Builder().Append("a").Append("b").Append("c").Build(), sliced,
            }, ArrowBuffer.Empty);
            MapArray map = new MapArray(new MapType(StringType.Default, sliced.Data.DataType), 1, offsets, entries, ArrowBuffer.Empty);
            Assert.Equal(mapJson, await Serialize("MAP<STRING,BINARY>", map));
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
                new Decimal32Array.Builder(new Decimal32Type(9, 2)).Append("123.45").AppendNull().Append("-0.01").Build(),
                new Decimal64Array.Builder(new Decimal64Type(18, 2)).Append("1234567890123456.78").AppendNull().Append("-0.01").Build(),
                new Decimal128Array.Builder(new Decimal128Type(38, 6)).Append("12345678901234567890123456789012.340000").AppendNull().Append("-0.000001").Build(),
                new Decimal256Array.Builder(new Decimal256Type(76, 3)).Append("123456789012345678901234567890123456789012345678901234567890.120").AppendNull().Append("0.000").Build(),
                new Date32Array.Builder().Append(new DateTime(1960, 1, 2)).AppendNull().Append(new DateTime(2024, 2, 29)).Build(),
                new Date64Array.Builder().Append(new DateTime(1960, 1, 2)).AppendNull().Append(new DateTime(2024, 2, 29)).Build(),
                new TimestampArray.Builder(new TimestampType(TimeUnit.Microsecond, "UTC")).Append(new DateTimeOffset(1960, 1, 2, 3, 4, 5, TimeSpan.Zero)).AppendNull().Append(DateTimeOffset.FromUnixTimeSeconds(0)).Build(),
                new TimestampArray.Builder(new TimestampType(TimeUnit.Second, (string?)null)).Append(new DateTimeOffset(1960, 1, 2, 3, 4, 5, TimeSpan.Zero)).AppendNull().Append(DateTimeOffset.FromUnixTimeSeconds(0)).Build(),
                new TimestampArray.Builder(new TimestampType(TimeUnit.Millisecond, "UTC")).Append(new DateTimeOffset(1960, 1, 2, 3, 4, 5, TimeSpan.Zero)).AppendNull().Append(DateTimeOffset.FromUnixTimeSeconds(0)).Build(),
                new TimestampArray.Builder(new TimestampType(TimeUnit.Microsecond, (string?)null)).Append(new DateTimeOffset(1960, 1, 2, 3, 4, 5, TimeSpan.Zero)).AppendNull().Append(DateTimeOffset.FromUnixTimeSeconds(0)).Build(),
                new TimestampArray.Builder(new TimestampType(TimeUnit.Nanosecond, "UTC")).Append(new DateTimeOffset(1960, 1, 2, 3, 4, 5, TimeSpan.Zero)).AppendNull().Append(DateTimeOffset.FromUnixTimeSeconds(0)).Build(),
#if NET6_0_OR_GREATER
                // Whole-second and midnight values have no fractional digits in JsonSerializer's output.
                new Time32Array.Builder(TimeUnit.Millisecond).Append(new TimeOnly(1, 2, 3)).AppendNull().Append(new TimeOnly(23, 59, 59, 999)).Build(),
                new Time64Array.Builder(TimeUnit.Nanosecond).Append(TimeOnly.MinValue).AppendNull().Append(new TimeOnly(23, 59, 59, 999).Add(TimeSpan.FromTicks(9990))).Build(),
#endif
                // The same times as raw values, so .NET Framework runs them too. There, Time32 and
                // Time64 have no direct writer and ValueAt returns them as TimeSpan.
                // 01:02:03 and 23:59:59.999 in milliseconds; 00:00:00 and 23:59:59.999999 in nanoseconds.
                new Time32Array.Builder(TimeUnit.Millisecond).Append(3_723_000).AppendNull().Append(86_399_999).Build(),
                new Time64Array.Builder(TimeUnit.Nanosecond).Append(0L).AppendNull().Append(86_399_999_999_000L).Build(),
                new LargeStringArray.Builder().Append("large string 雪").AppendNull().Append("").Build(),
                // No LargeBinary or FixedSizeBinary: the reflection serializer writes null for them.
                // BinaryStorageTypes_WriteBase64InListsStructsAndMapValues checks their base64 output.
                new DictionaryArray(new DictionaryType(Int8Type.Default, StringType.Default, false),
                    new Int8Array.Builder().Append(1).AppendNull().Append(0).Build(),
                    new StringArray.Builder().Append("zero").Append("one").Build()),
#if NET6_0_OR_GREATER
                new HalfFloatArray.Builder().Append((Half)0.33325f).AppendNull().Append((Half)(-0.0f)).Build(),
#endif
                new DayTimeIntervalArray.Builder().Append(new DayTimeInterval(3, 1234)).AppendNull().Append(new DayTimeInterval(-1, -5)).Build(),
                new MonthDayNanosecondIntervalArray.Builder().Append(new MonthDayNanosecondInterval(2, 3, 456)).AppendNull().Append(new MonthDayNanosecondInterval(-1, 0, -1)).Build(),
                new SparseUnionArray(
                    new UnionType(new[]
                    {
                        new Field("string", StringType.Default, true),
                        new Field("int", Int32Type.Default, true),
                    }, new[] { 0, 1 }, UnionMode.Sparse),
                    3,
                    new IArrowArray[]
                    {
                        new StringArray.Builder().Append("x").Append("y").Append("z").Build(),
                        new Int32Array.Builder().Append(1).Append(2).Append(3).Build(),
                    },
                    new ArrowBuffer.Builder<byte>().AppendRange(new byte[] { 0, 1, 0 }).Build(),
                    0,
                    0),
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
        public async Task DirectArrowWriters_MatchReflectionAcrossCultures(string culture)
        {
            CultureInfo original = CultureInfo.CurrentCulture;
            try
            {
                CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo(culture);
                IArrowArray[] arrays =
                {
                    new Date64Array.Builder().Append(new DateTime(1960, 1, 2)).AppendNull().Append(new DateTime(2024, 2, 29)).Build(),
                    new Decimal32Array.Builder(new Decimal32Type(9, 2)).Append("123.45").AppendNull().Append("-0.01").Build(),
                    new Decimal64Array.Builder(new Decimal64Type(18, 2)).Append("1234567890123456.78").AppendNull().Append("-0.01").Build(),
#if NET6_0_OR_GREATER
                    new Time32Array.Builder(TimeUnit.Millisecond).Append(new TimeOnly(1, 2, 3, 456)).AppendNull().Append(new TimeOnly(23, 59, 59, 999))
                        .Append(new TimeOnly(1, 2, 3)).Append(TimeOnly.MinValue).Build(),
                    new Time64Array.Builder(TimeUnit.Nanosecond).Append(new TimeOnly(1, 2, 3, 456).Add(TimeSpan.FromTicks(7890))).AppendNull().Append(new TimeOnly(23, 59, 59, 999).Add(TimeSpan.FromTicks(9990)))
                        .Append(new TimeOnly(1, 2, 3)).Append(TimeOnly.MinValue).Build(),
#endif
                    // Raw-value copies of the rows above, which .NET Framework runs too:
                    // 01:02:03.456, 23:59:59.999, 01:02:03 and 00:00:00 in milliseconds, then
                    // 01:02:03.456789, 23:59:59.999999, 01:02:03 and 00:00:00 in nanoseconds.
                    new Time32Array.Builder(TimeUnit.Millisecond).Append(3_723_456).AppendNull().Append(86_399_999)
                        .Append(3_723_000).Append(0).Build(),
                    new Time64Array.Builder(TimeUnit.Nanosecond).Append(3_723_456_789_000L).AppendNull().Append(86_399_999_999_000L)
                        .Append(3_723_000_000_000L).Append(0L).Build(),
                    new LargeStringArray.Builder().Append("large string 雪").AppendNull().Append("").Build(),
                    // No LargeBinary or FixedSizeBinary: the reflection serializer writes null for them.
                    // BinaryStorageTypes_WriteBase64InListsStructsAndMapValues checks their base64 output.
#if NET6_0_OR_GREATER
                    new HalfFloatArray.Builder().Append((Half)0.33325f).AppendNull().Append((Half)(-0.0f)).Build(),
#endif
                    new DayTimeIntervalArray.Builder().Append(new DayTimeInterval(3, 1234)).AppendNull().Append(new DayTimeInterval(-1, -5)).Build(),
                    new MonthDayNanosecondIntervalArray.Builder().Append(new MonthDayNanosecondInterval(2, 3, 456)).AppendNull().Append(new MonthDayNanosecondInterval(-1, 0, -1)).Build(),
                };
                foreach (IArrowArray array in arrays)
                    await AssertMatchesReference(array, "ARRAY<value>");
            }
            finally
            {
                CultureInfo.CurrentCulture = original;
            }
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
        public async Task EmptyMapAndNullComplexRowKeepTheirOutput()
        {
            MapArray.Builder mapBuilder = new MapArray.Builder(new MapType(StringType.Default, Int32Type.Default));
            mapBuilder.Append();
            Assert.Equal("{}", await Serialize("MAP<STRING,INT>", mapBuilder.Build()));

            ListArray.Builder listBuilder = new ListArray.Builder(Int32Type.Default);
            listBuilder.AppendNull();
            Assert.Null(await Serialize("ARRAY<INT>", listBuilder.Build()));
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
