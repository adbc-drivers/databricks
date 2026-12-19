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
using System.Threading;
using System.Threading.Tasks;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Scalars;
using Apache.Arrow.Types;
using Xunit;

namespace AdbcDrivers.Databricks.Tests.Unit
{
    /// <summary>
    /// Unit tests for <see cref="IntervalSerializingStream"/>.
    ///
    /// The stream is constructed with an inner reader that exposes the manifest schema
    /// (StringType for interval columns, with Spark:DataType:SqlName metadata for detection).
    /// The record batches contain native Arrow interval arrays (as the IPC bytes would).
    ///
    /// Covers:
    ///   - YearMonthIntervalArray → "Y-M" string
    ///   - DurationArray → "D HH:MM:SS.nnnnnnnnn" string
    ///   - Null handling for both types
    ///   - Schema pass-through (manifest schema is already StringType)
    ///   - Non-interval columns pass through unchanged
    /// </summary>
    public class IntervalSerializingStreamTests
    {
        // Helper: build a single-field manifest schema with Spark:DataType:SqlName metadata
        private static Schema ManifestSchema(string fieldName, string sqlName, IArrowType arrowType, bool nullable = true)
        {
            var metadata = new Dictionary<string, string> { ["Spark:DataType:SqlName"] = sqlName };
            return new Schema.Builder()
                .Field(new Field(fieldName, arrowType, nullable, metadata))
                .Build();
        }

        // -----------------------------------------------------------------------
        // FormatYearMonth static helper
        // -----------------------------------------------------------------------

        [Theory]
        [InlineData(0, "0-0")]                  // zero
        [InlineData(12, "1-0")]                 // exactly 1 year
        [InlineData(30, "2-6")]                 // 2 years 6 months
        [InlineData(1, "0-1")]                  // 1 month only
        [InlineData(11, "0-11")]                // 11 months (2-digit month)
        [InlineData(25, "2-1")]                 // 2 years 1 month
        [InlineData(1199, "99-11")]             // 2-digit years boundary
        [InlineData(1200, "100-0")]             // 3-digit years boundary
        [InlineData(11999, "999-11")]           // 3-digit years max
        [InlineData(12000, "1000-0")]           // 4-digit years slow path boundary
        [InlineData(int.MaxValue, "178956970-7")]
        [InlineData(int.MinValue, "-178956970-8")]
        [InlineData(-30, "-2-6")]               // negative: matches JDBC and server
        [InlineData(-22, "-1-10")]              // negative: 1 year 10 months
        [InlineData(-10, "-0-10")]              // negative: 0 years 10 months
        [InlineData(-1, "-0-1")]                // negative: 1 month
        [InlineData(-12000, "-1000-0")]         // negative 4-digit years
        public void FormatYearMonth_ReturnsExpectedString(int totalMonths, string expected)
        {
            string actual = IntervalSerializingStream.FormatYearMonth(totalMonths);
            Assert.Equal(expected, actual);
        }

        // -----------------------------------------------------------------------
        // FormatDuration static helper — microsecond unit (Databricks default)
        // -----------------------------------------------------------------------

        [Theory]
        [InlineData(0L, "0 00:00:00.000000000")]                                   // zero
        [InlineData(1_000_000L, "0 00:00:01.000000000")]                            // 1 second
        [InlineData(60_000_000L, "0 00:01:00.000000000")]                           // 1 minute
        [InlineData(3_600_000_000L, "0 01:00:00.000000000")]                        // 1 hour
        [InlineData(86_400_000_000L, "1 00:00:00.000000000")]                       // 1 day
        [InlineData(304_215_000_000L, "3 12:30:15.000000000")]                      // 3 d 12 h 30 m 15 s
        [InlineData(304_215_000_500L, "3 12:30:15.000500000")]                      // plus 500 us
        [InlineData(-304_215_000_000L, "-3 12:30:15.000000000")]                    // negative: matches JDBC and server
        // Databricks boundary: ±106,751,991 days (Long.MAX_VALUE microseconds).
        // These would silently overflow if converted to nanoseconds first (* 1_000).
        [InlineData(9_223_372_022_400_000_000L, "106751991 00:00:00.000000000")]    // max_positive
        [InlineData(-9_223_372_022_400_000_000L, "-106751991 00:00:00.000000000")]  // max_negative
        [InlineData(9_223_372_022_399_999_999L, "106751990 23:59:59.999999000")]    // near_max
        public void FormatDuration_Microseconds_ReturnsExpectedString(long rawUs, string expected)
        {
            string actual = IntervalSerializingStream.FormatDuration(rawUs, TimeUnit.Microsecond);
            Assert.Equal(expected, actual);
        }

        [Fact]
        public void FormatDuration_Nanoseconds_ReturnsExpectedString()
        {
            // 3 days 12 h 30 m 15 s in nanoseconds
            long rawNs = 304_215L * 1_000_000_000L;
            string actual = IntervalSerializingStream.FormatDuration(rawNs, TimeUnit.Nanosecond);
            Assert.Equal("3 12:30:15.000000000", actual);
        }

        [Fact]
        public void FormatDuration_Seconds_ReturnsExpectedString()
        {
            // 3 days 12 h 30 m 15 s — and a large value that would overflow if multiplied to ns.
            long rawS = 304_215L;
            string actual = IntervalSerializingStream.FormatDuration(rawS, TimeUnit.Second);
            Assert.Equal("3 12:30:15.000000000", actual);

            // 106,751 days in seconds (just under the nanosecond overflow boundary)
            long largeSec = 106_751L * 86_400L;
            string largeActual = IntervalSerializingStream.FormatDuration(largeSec, TimeUnit.Second);
            Assert.Equal("106751 00:00:00.000000000", largeActual);
        }

        [Fact]
        public void FormatDuration_Milliseconds_ReturnsExpectedString()
        {
            // 3 days 12 h 30 m 15 s — and a large value that would overflow if multiplied to ns.
            long rawMs = 304_215_000L;
            string actual = IntervalSerializingStream.FormatDuration(rawMs, TimeUnit.Millisecond);
            Assert.Equal("3 12:30:15.000000000", actual);

            // 106,751 days in milliseconds (just under the nanosecond overflow boundary)
            long largeMs = 106_751L * 86_400_000L;
            string largeActual = IntervalSerializingStream.FormatDuration(largeMs, TimeUnit.Millisecond);
            Assert.Equal("106751 00:00:00.000000000", largeActual);
        }

        // -----------------------------------------------------------------------
        // Schema — the wrapper passes the manifest schema through as-is
        // -----------------------------------------------------------------------

        [Fact]
        public void Schema_YearMonthColumn_ReportsManifestStringType()
        {
            // Manifest schema: StringType for interval column (already correct output type)
            Schema schema = new Schema.Builder()
                .Field(f => f.Name("id").DataType(Int32Type.Default).Nullable(false))
                .Field(new Field("tenure", StringType.Default, nullable: true,
                    new Dictionary<string, string> { ["Spark:DataType:SqlName"] = "INTERVAL YEAR TO MONTH" }))
                .Build();

            using IArrowArrayStream inner = new StubArrowArrayStream(schema, System.Array.Empty<RecordBatch>());
            using IntervalSerializingStream stream = new IntervalSerializingStream(inner);

            Schema reported = stream.Schema;
            Assert.Equal(2, reported.FieldsList.Count);
            Assert.IsType<Int32Type>(reported.FieldsList[0].DataType);
            Assert.IsType<StringType>(reported.FieldsList[1].DataType);
            Assert.Equal("tenure", reported.FieldsList[1].Name);
        }

        [Fact]
        public void Schema_DurationColumn_ReportsManifestStringType()
        {
            Schema schema = new Schema.Builder()
                .Field(new Field("elapsed", StringType.Default, nullable: true,
                    new Dictionary<string, string> { ["Spark:DataType:SqlName"] = "INTERVAL DAY TO SECOND" }))
                .Field(f => f.Name("label").DataType(StringType.Default).Nullable(true))
                .Build();

            using IArrowArrayStream inner = new StubArrowArrayStream(schema, System.Array.Empty<RecordBatch>());
            using IntervalSerializingStream stream = new IntervalSerializingStream(inner);

            Schema reported = stream.Schema;
            Assert.Equal(2, reported.FieldsList.Count);
            Assert.IsType<StringType>(reported.FieldsList[0].DataType);
            Assert.Equal("elapsed", reported.FieldsList[0].Name);
            Assert.IsType<StringType>(reported.FieldsList[1].DataType);
        }

        [Fact]
        public void Schema_NonIntervalColumns_AreUnchanged()
        {
            Schema schema = new Schema.Builder()
                .Field(f => f.Name("a").DataType(Int64Type.Default).Nullable(false))
                .Field(f => f.Name("b").DataType(StringType.Default).Nullable(true))
                .Field(f => f.Name("c").DataType(DoubleType.Default).Nullable(true))
                .Build();

            using IArrowArrayStream inner = new StubArrowArrayStream(schema, System.Array.Empty<RecordBatch>());
            using IntervalSerializingStream stream = new IntervalSerializingStream(inner);

            Schema reported = stream.Schema;
            Assert.IsType<Int64Type>(reported.FieldsList[0].DataType);
            Assert.IsType<StringType>(reported.FieldsList[1].DataType);
            Assert.IsType<DoubleType>(reported.FieldsList[2].DataType);
        }

        // -----------------------------------------------------------------------
        // Data conversion — YearMonthIntervalArray → StringArray
        // -----------------------------------------------------------------------

        [Fact]
        public async Task ReadNextBatch_YearMonthColumn_ConvertsValues()
        {
            var ymBuilder = new YearMonthIntervalArray.Builder();
            ymBuilder.Append(new YearMonthInterval(30)); // "2-6"
            ymBuilder.AppendNull();
            ymBuilder.Append(new YearMonthInterval(12)); // "1-0"
            YearMonthIntervalArray ymArray = ymBuilder.Build();

            // Manifest schema: StringType + SqlName metadata (what all result paths expose)
            Schema manifestSchema = new Schema.Builder()
                .Field(new Field("tenure", StringType.Default, nullable: true,
                    new Dictionary<string, string> { ["Spark:DataType:SqlName"] = "INTERVAL YEAR TO MONTH" }))
                .Build();

            // Batch carries native arrays (as the IPC bytes would produce)
            Schema nativeSchema = new Schema.Builder()
                .Field(new Field("tenure", new IntervalType(IntervalUnit.YearMonth), nullable: true))
                .Build();
            RecordBatch batch = new RecordBatch(nativeSchema, new IArrowArray[] { ymArray }, ymArray.Length);

            using IArrowArrayStream inner = new StubArrowArrayStream(manifestSchema, new[] { batch });
            using IntervalSerializingStream stream = new IntervalSerializingStream(inner);

            RecordBatch? result = await stream.ReadNextRecordBatchAsync(CancellationToken.None);
            Assert.NotNull(result);
            Assert.Equal(3, result!.Length);

            StringArray strings = (StringArray)result.Column(0);
            Assert.Equal("2-6", strings.GetString(0));
            Assert.True(strings.IsNull(1));
            Assert.Equal("1-0", strings.GetString(2));
        }

        // -----------------------------------------------------------------------
        // Data conversion — DurationArray → StringArray
        // -----------------------------------------------------------------------

        [Fact]
        public async Task ReadNextBatch_DurationColumn_ConvertsValues()
        {
            // 3 d 12 h 30 m 15 s in microseconds = 304_215_000_000
            long us = 304_215_000_000L;

            var dBuilder = new DurationArray.Builder(DurationType.Microsecond);
            dBuilder.Append(us);
            dBuilder.AppendNull();
            DurationArray dArray = dBuilder.Build();

            Schema manifestSchema = new Schema.Builder()
                .Field(new Field("elapsed", StringType.Default, nullable: true,
                    new Dictionary<string, string> { ["Spark:DataType:SqlName"] = "INTERVAL DAY TO SECOND" }))
                .Build();

            Schema nativeSchema = new Schema.Builder()
                .Field(new Field("elapsed", DurationType.Microsecond, nullable: true))
                .Build();
            RecordBatch batch = new RecordBatch(nativeSchema, new IArrowArray[] { dArray }, dArray.Length);

            using IArrowArrayStream inner = new StubArrowArrayStream(manifestSchema, new[] { batch });
            using IntervalSerializingStream stream = new IntervalSerializingStream(inner);

            RecordBatch? result = await stream.ReadNextRecordBatchAsync(CancellationToken.None);
            Assert.NotNull(result);
            Assert.Equal(2, result!.Length);

            StringArray strings = (StringArray)result.Column(0);
            Assert.Equal("3 12:30:15.000000000", strings.GetString(0));
            Assert.True(strings.IsNull(1));
        }

        // -----------------------------------------------------------------------
        // Mixed schema: interval + non-interval columns
        // -----------------------------------------------------------------------

        [Fact]
        public async Task ReadNextBatch_MixedColumns_OnlyIntervalColumnsConverted()
        {
            var idBuilder = new Int32Array.Builder();
            idBuilder.Append(1);

            var ymBuilder = new YearMonthIntervalArray.Builder();
            ymBuilder.Append(new YearMonthInterval(30)); // "2-6"

            var nameBuilder = new StringArray.Builder();
            nameBuilder.Append("Alice");

            Schema manifestSchema = new Schema.Builder()
                .Field(f => f.Name("id").DataType(Int32Type.Default).Nullable(false))
                .Field(new Field("tenure", StringType.Default, nullable: true,
                    new Dictionary<string, string> { ["Spark:DataType:SqlName"] = "INTERVAL YEAR TO MONTH" }))
                .Field(f => f.Name("name").DataType(StringType.Default).Nullable(true))
                .Build();

            Schema nativeSchema = new Schema.Builder()
                .Field(f => f.Name("id").DataType(Int32Type.Default).Nullable(false))
                .Field(new Field("tenure", new IntervalType(IntervalUnit.YearMonth), nullable: true))
                .Field(f => f.Name("name").DataType(StringType.Default).Nullable(true))
                .Build();

            Int32Array idArray = idBuilder.Build();
            YearMonthIntervalArray ymArray = ymBuilder.Build();
            StringArray nameArray = nameBuilder.Build();

            RecordBatch batch = new RecordBatch(nativeSchema,
                new IArrowArray[] { idArray, ymArray, nameArray }, 1);

            using IArrowArrayStream inner = new StubArrowArrayStream(manifestSchema, new[] { batch });
            using IntervalSerializingStream stream = new IntervalSerializingStream(inner);

            RecordBatch? result = await stream.ReadNextRecordBatchAsync(CancellationToken.None);
            Assert.NotNull(result);

            Assert.IsType<Int32Array>(result!.Column(0));
            Assert.IsType<StringArray>(result.Column(1));
            Assert.IsType<StringArray>(result.Column(2));

            Assert.Equal("2-6", ((StringArray)result.Column(1)).GetString(0));
            Assert.Equal("Alice", ((StringArray)result.Column(2)).GetString(0));
        }

        // -----------------------------------------------------------------------
        // All interval SQL qualifiers & case-insensitivity
        // -----------------------------------------------------------------------

        [Theory]
        [InlineData("INTERVAL YEAR")]
        [InlineData("INTERVAL MONTH")]
        [InlineData("INTERVAL YEAR TO MONTH")]
        [InlineData("interval year to month")]
        public async Task ReadNextBatch_YearMonthQualifiers_AllDetectedAndConverted(string sqlName)
        {
            var ymBuilder = new YearMonthIntervalArray.Builder();
            ymBuilder.Append(new YearMonthInterval(14));
            YearMonthIntervalArray ymArray = ymBuilder.Build();

            Schema manifestSchema = ManifestSchema("iv", sqlName, StringType.Default);
            Schema nativeSchema = new Schema.Builder()
                .Field(new Field("iv", new IntervalType(IntervalUnit.YearMonth), nullable: true))
                .Build();
            RecordBatch batch = new RecordBatch(nativeSchema, new IArrowArray[] { ymArray }, 1);

            using IArrowArrayStream inner = new StubArrowArrayStream(manifestSchema, new[] { batch });
            using IntervalSerializingStream stream = new IntervalSerializingStream(inner);

            RecordBatch? result = await stream.ReadNextRecordBatchAsync(CancellationToken.None);
            Assert.NotNull(result);
            StringArray strings = Assert.IsType<StringArray>(result!.Column(0));
            Assert.Equal("1-2", strings.GetString(0));
        }

        [Theory]
        [InlineData("INTERVAL DAY")]
        [InlineData("INTERVAL HOUR")]
        [InlineData("INTERVAL MINUTE")]
        [InlineData("INTERVAL SECOND")]
        [InlineData("INTERVAL DAY TO HOUR")]
        [InlineData("INTERVAL DAY TO MINUTE")]
        [InlineData("INTERVAL DAY TO SECOND")]
        [InlineData("INTERVAL HOUR TO MINUTE")]
        [InlineData("INTERVAL HOUR TO SECOND")]
        [InlineData("INTERVAL MINUTE TO SECOND")]
        [InlineData("interval day to second")]
        public async Task ReadNextBatch_DayTimeQualifiers_AllDetectedAndConverted(string sqlName)
        {
            var dBuilder = new DurationArray.Builder(DurationType.Microsecond);
            dBuilder.Append(90_061_123_456L); // 1 day 1 h 1 m 1.123456 s
            DurationArray dArray = dBuilder.Build();

            Schema manifestSchema = ManifestSchema("iv", sqlName, StringType.Default);
            Schema nativeSchema = new Schema.Builder()
                .Field(new Field("iv", DurationType.Microsecond, nullable: true))
                .Build();
            RecordBatch batch = new RecordBatch(nativeSchema, new IArrowArray[] { dArray }, 1);

            using IArrowArrayStream inner = new StubArrowArrayStream(manifestSchema, new[] { batch });
            using IntervalSerializingStream stream = new IntervalSerializingStream(inner);

            RecordBatch? result = await stream.ReadNextRecordBatchAsync(CancellationToken.None);
            Assert.NotNull(result);
            StringArray strings = Assert.IsType<StringArray>(result!.Column(0));
            Assert.Equal("1 01:01:01.123456000", strings.GetString(0));
        }

        // -----------------------------------------------------------------------
        // Extreme values, subsecond precision, all Duration units & long.MinValue
        // -----------------------------------------------------------------------

        [Theory]
        [InlineData(TimeUnit.Second, 0L, "0 00:00:00.000000000")]
        [InlineData(TimeUnit.Second, -1L, "-0 00:00:01.000000000")]
        [InlineData(TimeUnit.Second, 86_399_999L, "999 23:59:59.000000000")]
        [InlineData(TimeUnit.Second, 86_400_000L, "1000 00:00:00.000000000")]
        [InlineData(TimeUnit.Second, long.MaxValue, "106751991167300 15:30:07.000000000")]
        [InlineData(TimeUnit.Second, long.MinValue, "-106751991167300 15:30:07.000000000")]
        [InlineData(TimeUnit.Millisecond, 1L, "0 00:00:00.001000000")]
        [InlineData(TimeUnit.Millisecond, 50L, "0 00:00:00.050000000")]
        [InlineData(TimeUnit.Millisecond, 999L, "0 00:00:00.999000000")]
        [InlineData(TimeUnit.Millisecond, -123L, "-0 00:00:00.123000000")]
        [InlineData(TimeUnit.Millisecond, long.MinValue, "-106751991167 07:12:55.807000000")]
        [InlineData(TimeUnit.Microsecond, 1L, "0 00:00:00.000001000")]
        [InlineData(TimeUnit.Microsecond, -1L, "-0 00:00:00.000001000")]
        [InlineData(TimeUnit.Microsecond, 123_456L, "0 00:00:00.123456000")]
        [InlineData(TimeUnit.Microsecond, 999_999L, "0 00:00:00.999999000")]
        [InlineData(TimeUnit.Microsecond, long.MaxValue, "106751991 04:00:54.775807000")]
        [InlineData(TimeUnit.Microsecond, long.MinValue, "-106751991 04:00:54.775807000")]
        [InlineData(TimeUnit.Nanosecond, 1L, "0 00:00:00.000000001")]
        [InlineData(TimeUnit.Nanosecond, -1L, "-0 00:00:00.000000001")]
        [InlineData(TimeUnit.Nanosecond, 123_456_789L, "0 00:00:00.123456789")]
        [InlineData(TimeUnit.Nanosecond, 999_999_999L, "0 00:00:00.999999999")]
        [InlineData(TimeUnit.Nanosecond, long.MaxValue, "106751 23:47:16.854775807")]
        [InlineData(TimeUnit.Nanosecond, long.MinValue, "-106751 23:47:16.854775807")]
        public void FormatDuration_AllUnitsAndBoundaries_ReturnsExpectedString(TimeUnit unit, long rawValue, string expected)
        {
            Assert.Equal(expected, IntervalSerializingStream.FormatDuration(rawValue, unit));
        }

        [Fact]
        public async Task ReadNextBatch_DurationAllUnits_WithAndWithoutNulls_MatchesReference()
        {
            DurationType[] types = new[]
            {
                DurationType.Second,
                DurationType.Millisecond,
                DurationType.Microsecond,
                DurationType.Nanosecond
            };
            long[] sampleValues = new[]
            {
                0L, 1L, -1L, 59L, 3600L, 86_400L, 123_456_789L, -987_654_321L,
                86_400_000_000L, 9_223_372_022_400_000_000L, -9_223_372_022_400_000_000L,
                long.MaxValue, long.MinValue
            };

            foreach (DurationType dtype in types)
            {
                foreach (bool includeNulls in new[] { false, true })
                {
                    var builder = new DurationArray.Builder(dtype);
                    var expected = new List<string?>();
                    for (int i = 0; i < sampleValues.Length; i++)
                    {
                        if (includeNulls && i % 3 == 1)
                        {
                            builder.AppendNull();
                            expected.Add(null);
                        }
                        else
                        {
                            builder.Append(sampleValues[i]);
                            expected.Add(ReferenceFormatDuration(sampleValues[i], dtype.Unit));
                        }
                    }

                    DurationArray arr = builder.Build();
                    Schema manifestSchema = ManifestSchema("d", "INTERVAL DAY TO SECOND", StringType.Default);
                    Schema nativeSchema = new Schema.Builder().Field(new Field("d", dtype, true)).Build();
                    RecordBatch batch = new RecordBatch(nativeSchema, new IArrowArray[] { arr }, arr.Length);

                    using IArrowArrayStream inner = new StubArrowArrayStream(manifestSchema, new[] { batch });
                    using IntervalSerializingStream stream = new IntervalSerializingStream(inner);

                    RecordBatch? result = await stream.ReadNextRecordBatchAsync(CancellationToken.None);
                    Assert.NotNull(result);
                    StringArray sa = Assert.IsType<StringArray>(result!.Column(0));
                    using StringArray refArr = BuildReferenceStringArray(arr);
                    AssertRawStringArrayEquals(refArr, sa);
                    Assert.Equal(expected.Count, sa.Length);
                    if (!includeNulls)
                    {
                        Assert.Equal(0, sa.NullCount);
                        Assert.True(sa.NullBitmapBuffer.IsEmpty);
                    }
                    for (int i = 0; i < expected.Count; i++)
                    {
                        if (expected[i] == null)
                            Assert.True(sa.IsNull(i));
                        else
                            Assert.Equal(expected[i], sa.GetString(i));
                    }
                }
            }
        }

        // -----------------------------------------------------------------------
        // Sliced arrays (byte-aligned & unaligned offsets) + null bitmap trailing bits
        // -----------------------------------------------------------------------

        [Theory]
        [InlineData(0, 7)]
        [InlineData(1, 7)]
        [InlineData(1, 8)]
        [InlineData(3, 15)]
        [InlineData(5, 3)]
        [InlineData(7, 9)]
        [InlineData(8, 16)]
        [InlineData(13, 25)]
        public async Task ReadNextBatch_SlicedYearMonthAndDuration_PreservesValuesAndNullBitmap(int sliceOffset, int sliceLength)
        {
            const int total = 64;
            var ymBuilder = new YearMonthIntervalArray.Builder();
            var durBuilder = new DurationArray.Builder(DurationType.Microsecond);
            for (int i = 0; i < total; i++)
            {
                if (i % 4 == 1 || i % 7 == 0)
                {
                    ymBuilder.AppendNull();
                    durBuilder.AppendNull();
                }
                else
                {
                    int ymVal = (i % 2 == 0 ? 1 : -1) * (i * 37 + 1);
                    long durVal = (i % 2 == 0 ? 1L : -1L) * (i * 86_400_123_456L + 7);
                    ymBuilder.Append(new YearMonthInterval(ymVal));
                    durBuilder.Append(durVal);
                }
            }

            YearMonthIntervalArray ymSlice = (YearMonthIntervalArray)ymBuilder.Build().Slice(sliceOffset, sliceLength);
            DurationArray durSlice = (DurationArray)durBuilder.Build().Slice(sliceOffset, sliceLength);

            Schema manifestSchema = new Schema.Builder()
                .Field(new Field("ym", StringType.Default, true, new Dictionary<string, string> { ["Spark:DataType:SqlName"] = "INTERVAL YEAR TO MONTH" }))
                .Field(new Field("dt", StringType.Default, true, new Dictionary<string, string> { ["Spark:DataType:SqlName"] = "INTERVAL DAY TO SECOND" }))
                .Build();
            Schema nativeSchema = new Schema.Builder()
                .Field(new Field("ym", new IntervalType(IntervalUnit.YearMonth), true))
                .Field(new Field("dt", DurationType.Microsecond, true))
                .Build();
            RecordBatch batch = new RecordBatch(nativeSchema, new IArrowArray[] { ymSlice, durSlice }, sliceLength);

            using IArrowArrayStream inner = new StubArrowArrayStream(manifestSchema, new[] { batch });
            using IntervalSerializingStream stream = new IntervalSerializingStream(inner);

            RecordBatch? result = await stream.ReadNextRecordBatchAsync(CancellationToken.None);
            Assert.NotNull(result);
            StringArray ymOut = Assert.IsType<StringArray>(result!.Column(0));
            StringArray durOut = Assert.IsType<StringArray>(result.Column(1));

            using StringArray ymExpected = BuildReferenceStringArray(ymSlice);
            using StringArray durExpected = BuildReferenceStringArray(durSlice);
            AssertRawStringArrayEquals(ymExpected, ymOut);
            AssertRawStringArrayEquals(durExpected, durOut);

            for (int i = 0; i < sliceLength; i++)
            {
                if (ymSlice.IsNull(i))
                {
                    Assert.True(ymOut.IsNull(i));
                    Assert.True(durOut.IsNull(i));
                }
                else
                {
                    Assert.False(ymOut.IsNull(i));
                    Assert.Equal(ReferenceFormatYearMonth(ymSlice.GetValue(i)!.Value.Months), ymOut.GetString(i));
                    Assert.False(durOut.IsNull(i));
                    Assert.Equal(ReferenceFormatDuration(durSlice.GetValue(i)!.Value, TimeUnit.Microsecond), durOut.GetString(i));
                }
            }

            // Trailing unused bits in the last bitmap byte must be zero (matches StringArray.Builder).
            int remBits = sliceLength & 7;
            if (remBits != 0 && !ymOut.NullBitmapBuffer.IsEmpty)
            {
                byte lastByte = ymOut.NullBitmapBuffer.Span[BitUtility.ByteCount(sliceLength) - 1];
                Assert.Equal(0, lastByte >> remBits);
            }
        }

        // -----------------------------------------------------------------------
        // Empty, all-null, unknown-null-count, and defensive fallback arrays
        // -----------------------------------------------------------------------

        [Fact]
        public async Task ReadNextBatch_EmptyAllNullAndUnexpectedType_HandledCorrectly()
        {
            Schema manifestSchema = new Schema.Builder()
                .Field(new Field("ym", StringType.Default, true, new Dictionary<string, string> { ["Spark:DataType:SqlName"] = "INTERVAL YEAR TO MONTH" }))
                .Field(new Field("dt", StringType.Default, true, new Dictionary<string, string> { ["Spark:DataType:SqlName"] = "INTERVAL DAY TO SECOND" }))
                .Field(new Field("fallback", StringType.Default, true, new Dictionary<string, string> { ["Spark:DataType:SqlName"] = "INTERVAL YEAR" }))
                .Build();
            Schema nativeSchema = new Schema.Builder()
                .Field(new Field("ym", new IntervalType(IntervalUnit.YearMonth), true))
                .Field(new Field("dt", DurationType.Microsecond, true))
                .Field(new Field("fallback", Int32Type.Default, true))
                .Build();

            // Batch 1: empty (0 rows)
            RecordBatch emptyBatch = new RecordBatch(
                nativeSchema,
                new IArrowArray[]
                {
                    new YearMonthIntervalArray.Builder().Build(),
                    new DurationArray.Builder(DurationType.Microsecond).Build(),
                    new Int32Array.Builder().Build()
                },
                0);

            // Batch 2: all nulls + unexpected Int32Array fallback
            var ymNull = new YearMonthIntervalArray.Builder();
            var dtNull = new DurationArray.Builder(DurationType.Microsecond);
            var intCol = new Int32Array.Builder();
            for (int i = 0; i < 5; i++)
            {
                ymNull.AppendNull();
                dtNull.AppendNull();
                intCol.Append(i);
            }
            RecordBatch allNullBatch = new RecordBatch(
                nativeSchema,
                new IArrowArray[] { ymNull.Build(), dtNull.Build(), intCol.Build() },
                5);

            using IArrowArrayStream inner = new StubArrowArrayStream(manifestSchema, new[] { emptyBatch, allNullBatch });
            using IntervalSerializingStream stream = new IntervalSerializingStream(inner);

            RecordBatch? r1 = await stream.ReadNextRecordBatchAsync(CancellationToken.None);
            Assert.NotNull(r1);
            Assert.Equal(0, r1!.Length);
            for (int c = 0; c < 3; c++)
            {
                StringArray sa = Assert.IsType<StringArray>(r1.Column(c));
                Assert.Equal(0, sa.Length);
                Assert.Equal(0, sa.NullCount);
                Assert.True(sa.ValueBuffer.IsEmpty);
                Assert.True(sa.NullBitmapBuffer.IsEmpty);
            }

            RecordBatch? r2 = await stream.ReadNextRecordBatchAsync(CancellationToken.None);
            Assert.NotNull(r2);
            Assert.Equal(5, r2!.Length);
            for (int c = 0; c < 3; c++)
            {
                StringArray sa = Assert.IsType<StringArray>(r2.Column(c));
                Assert.Equal(5, sa.Length);
                Assert.Equal(5, sa.NullCount);
                Assert.True(sa.ValueBuffer.IsEmpty);
                for (int i = 0; i < 5; i++)
                    Assert.True(sa.IsNull(i));
            }
        }

        [Fact]
        public async Task ReadNextBatch_UnknownNullCountWithAllValidBitmap_ProducesZeroNulls()
        {
            var valuesBuilder = new ArrowBuffer.Builder<int>(3);
            valuesBuilder.Append(12);
            valuesBuilder.Append(-1);
            valuesBuilder.Append(0);
            var bitmapBuilder = new ArrowBuffer.BitmapBuilder(3);
            bitmapBuilder.Append(true);
            bitmapBuilder.Append(true);
            bitmapBuilder.Append(true);

            ArrayData data = new ArrayData(
                new IntervalType(IntervalUnit.YearMonth),
                length: 3,
                nullCount: -1,
                offset: 0,
                buffers: new[] { bitmapBuilder.Build(), valuesBuilder.Build() });
            YearMonthIntervalArray ymArray = new YearMonthIntervalArray(data);

            Schema manifestSchema = ManifestSchema("ym", "INTERVAL YEAR TO MONTH", StringType.Default);
            Schema nativeSchema = new Schema.Builder()
                .Field(new Field("ym", new IntervalType(IntervalUnit.YearMonth), true))
                .Build();
            RecordBatch batch = new RecordBatch(nativeSchema, new IArrowArray[] { ymArray }, 3);

            using IArrowArrayStream inner = new StubArrowArrayStream(manifestSchema, new[] { batch });
            using IntervalSerializingStream stream = new IntervalSerializingStream(inner);

            RecordBatch? result = await stream.ReadNextRecordBatchAsync(CancellationToken.None);
            Assert.NotNull(result);
            StringArray sa = Assert.IsType<StringArray>(result!.Column(0));
            Assert.Equal(0, sa.NullCount);
            Assert.True(sa.NullBitmapBuffer.IsEmpty);
            Assert.Equal("1-0", sa.GetString(0));
            Assert.Equal("-0-1", sa.GetString(1));
            Assert.Equal("0-0", sa.GetString(2));
        }

        // -----------------------------------------------------------------------
        // Builder reuse independence, buffer growth, and Arrow IPC round-trip
        // -----------------------------------------------------------------------

        [Fact]
        public async Task ReadNextBatch_MultipleBatchesAndBufferGrowth_OutputsAreIndependentAndIpcValid()
        {
            Schema manifestSchema = new Schema.Builder()
                .Field(new Field("ym", StringType.Default, true, new Dictionary<string, string> { ["Spark:DataType:SqlName"] = "INTERVAL YEAR TO MONTH" }))
                .Field(new Field("dt", StringType.Default, true, new Dictionary<string, string> { ["Spark:DataType:SqlName"] = "INTERVAL DAY TO SECOND" }))
                .Build();
            Schema nativeSchema = new Schema.Builder()
                .Field(new Field("ym", new IntervalType(IntervalUnit.YearMonth), true))
                .Field(new Field("dt", DurationType.Second, true))
                .Build();

            // Batch 1: 200 rows of maximum-width values (int.MinValue = 12B > 8B est; long.MinValue sec = 35B > 24B est)
            // forces GrowDataBuffer on both columns.
            var ym1 = new YearMonthIntervalArray.Builder();
            var dt1 = new DurationArray.Builder(DurationType.Second);
            for (int i = 0; i < 200; i++)
            {
                ym1.Append(new YearMonthInterval(int.MinValue));
                dt1.Append(long.MinValue);
            }
            RecordBatch b1 = new RecordBatch(nativeSchema, new IArrowArray[] { ym1.Build(), dt1.Build() }, 200);

            // Batch 2: 2 rows with distinct values + null (reuses cached builders; must not corrupt b1 output)
            var ym2 = new YearMonthIntervalArray.Builder();
            var dt2 = new DurationArray.Builder(DurationType.Second);
            ym2.Append(new YearMonthInterval(30));
            ym2.AppendNull();
            dt2.Append(304_215L);
            dt2.AppendNull();
            RecordBatch b2 = new RecordBatch(nativeSchema, new IArrowArray[] { ym2.Build(), dt2.Build() }, 2);

            // Batch 3: 600 rows of int.MinValue YM (600 * 8 = 4800 initial len < 6400+ retained capacity,
            // 600 * 12 = 7200 > 6400 -> forces GrowDataBuffer on YearMonth when Capacity > Length).
            var ym3 = new YearMonthIntervalArray.Builder();
            var dt3 = new DurationArray.Builder(DurationType.Second);
            for (int i = 0; i < 600; i++)
            {
                ym3.Append(new YearMonthInterval(int.MinValue));
                dt3.Append(0L);
            }
            RecordBatch b3 = new RecordBatch(nativeSchema, new IArrowArray[] { ym3.Build(), dt3.Build() }, 600);

            using IArrowArrayStream inner = new StubArrowArrayStream(manifestSchema, new[] { b1, b2, b3 });
            using IntervalSerializingStream stream = new IntervalSerializingStream(inner);

            RecordBatch? r1 = await stream.ReadNextRecordBatchAsync(CancellationToken.None);
            RecordBatch? r2 = await stream.ReadNextRecordBatchAsync(CancellationToken.None);
            RecordBatch? r3 = await stream.ReadNextRecordBatchAsync(CancellationToken.None);
            Assert.Null(await stream.ReadNextRecordBatchAsync(CancellationToken.None));

            Assert.NotNull(r1);
            Assert.NotNull(r2);
            Assert.NotNull(r3);

            StringArray r3Ym = Assert.IsType<StringArray>(r3!.Column(0));
            for (int i = 0; i < 600; i++)
            {
                Assert.Equal("-178956970-8", r3Ym.GetString(i));
            }
            r3.Dispose();

            // Verify r1 was NOT overwritten by r2 reusing the internal builders.
            StringArray r1Ym = Assert.IsType<StringArray>(r1!.Column(0));
            StringArray r1Dt = Assert.IsType<StringArray>(r1.Column(1));
            for (int i = 0; i < 200; i++)
            {
                Assert.Equal("-178956970-8", r1Ym.GetString(i));
                Assert.Equal("-106751991167300 15:30:07.000000000", r1Dt.GetString(i));
            }

            StringArray r2Ym = Assert.IsType<StringArray>(r2!.Column(0));
            StringArray r2Dt = Assert.IsType<StringArray>(r2.Column(1));
            Assert.Equal("2-6", r2Ym.GetString(0));
            Assert.True(r2Ym.IsNull(1));
            Assert.Equal("3 12:30:15.000000000", r2Dt.GetString(0));
            Assert.True(r2Dt.IsNull(1));

            // Round-trip both batches through Arrow IPC stream to verify buffer alignment and integrity.
            using MemoryStream ms = new MemoryStream();
            using (ArrowStreamWriter writer = new ArrowStreamWriter(ms, stream.Schema, leaveOpen: true))
            {
                await writer.WriteRecordBatchAsync(r1);
                await writer.WriteRecordBatchAsync(r2);
                await writer.WriteEndAsync();
            }
            ms.Position = 0;
            using ArrowStreamReader reader = new ArrowStreamReader(ms);
            RecordBatch? ipc1 = await reader.ReadNextRecordBatchAsync();
            RecordBatch? ipc2 = await reader.ReadNextRecordBatchAsync();
            Assert.NotNull(ipc1);
            Assert.NotNull(ipc2);
            Assert.Equal("-178956970-8", ((StringArray)ipc1!.Column(0)).GetString(199));
            Assert.Equal("3 12:30:15.000000000", ((StringArray)ipc2!.Column(1)).GetString(0));
            Assert.True(((StringArray)ipc2.Column(1)).IsNull(1));

            r1.Dispose();
            r2.Dispose();
        }

        [Fact]
        public async Task RetainedBuilders_EnforceCapacityCapsAndReleaseOnDispose()
        {
            Schema manifestSchema = ManifestSchema("dt", "INTERVAL DAY TO SECOND", StringType.Default);
            Schema nativeSchema = new Schema.Builder()
                .Field(new Field("dt", DurationType.Microsecond, nullable: true))
                .Build();

            // Batch 1: small batch with nulls — all three builders should be retained within their caps.
            var smallBuilder = new DurationArray.Builder(DurationType.Microsecond);
            smallBuilder.Append(1_000_000L);
            smallBuilder.AppendNull();
            smallBuilder.Append(2_000_000L);
            RecordBatch smallBatch = new RecordBatch(nativeSchema, new IArrowArray[] { smallBuilder.Build() }, 3);

            // Batch 2: oversized batch (> 65,536 rows with nulls) exceeds offset, data (512 KiB), and bitmap (8 KiB) caps.
            const int bigRows = 70_000;
            var bigBuilder = new DurationArray.Builder(DurationType.Microsecond);
            for (int i = 0; i < bigRows; i++)
            {
                if ((i & 15) == 0)
                    bigBuilder.AppendNull();
                else
                    bigBuilder.Append(i * 1_000_000L);
            }
            RecordBatch bigBatch = new RecordBatch(nativeSchema, new IArrowArray[] { bigBuilder.Build() }, bigRows);

            // Batch 3: another small batch so Dispose() is verified to release retained builders.
            var tailBuilder = new DurationArray.Builder(DurationType.Microsecond);
            tailBuilder.Append(5_000_000L);
            tailBuilder.AppendNull();
            RecordBatch tailBatch = new RecordBatch(nativeSchema, new IArrowArray[] { tailBuilder.Build() }, 2);

            using IArrowArrayStream inner = new StubArrowArrayStream(manifestSchema, new[] { smallBatch, bigBatch, tailBatch });
            IntervalSerializingStream stream = new IntervalSerializingStream(inner);

            using (RecordBatch? r1 = await stream.ReadNextRecordBatchAsync(CancellationToken.None))
            {
                Assert.NotNull(r1);
                Assert.InRange(stream.RetainedOffsetCapacityForTesting, 1, IntervalSerializingStream.MaxRetainedOffsetCapacity);
                Assert.InRange(stream.RetainedDataCapacityForTesting, 1, IntervalSerializingStream.MaxRetainedByteCapacity);
                Assert.InRange(stream.RetainedBitmapCapacityForTesting, 1, IntervalSerializingStream.MaxRetainedBitmapCapacity);
            }

            using (RecordBatch? r2 = await stream.ReadNextRecordBatchAsync(CancellationToken.None))
            {
                Assert.NotNull(r2);
                Assert.Equal(0, stream.RetainedOffsetCapacityForTesting);
                Assert.Equal(0, stream.RetainedDataCapacityForTesting);
                Assert.Equal(0, stream.RetainedBitmapCapacityForTesting);
            }

            using (RecordBatch? r3 = await stream.ReadNextRecordBatchAsync(CancellationToken.None))
            {
                Assert.NotNull(r3);
                Assert.InRange(stream.RetainedOffsetCapacityForTesting, 1, IntervalSerializingStream.MaxRetainedOffsetCapacity);
                Assert.InRange(stream.RetainedDataCapacityForTesting, 1, IntervalSerializingStream.MaxRetainedByteCapacity);
                Assert.InRange(stream.RetainedBitmapCapacityForTesting, 1, IntervalSerializingStream.MaxRetainedBitmapCapacity);
            }

            stream.Dispose();
            Assert.Equal(0, stream.RetainedOffsetCapacityForTesting);
            Assert.Equal(0, stream.RetainedDataCapacityForTesting);
            Assert.Equal(0, stream.RetainedBitmapCapacityForTesting);
        }

        // -----------------------------------------------------------------------
        // Non-interval passthrough, async slow path, and cancellation
        // -----------------------------------------------------------------------

        [Fact]
        public async Task ReadNextBatch_NoIntervalColumns_ReturnsOriginalBatchSynchronously()
        {
            Schema schema = new Schema.Builder()
                .Field(new Field("id", Int32Type.Default, false, new Dictionary<string, string> { ["Spark:DataType:SqlName"] = "INT" }))
                .Build();
            Int32Array ids = new Int32Array.Builder().Append(42).Build();
            RecordBatch batch = new RecordBatch(schema, new IArrowArray[] { ids }, 1);

            using IArrowArrayStream inner = new StubArrowArrayStream(schema, new[] { batch });
            using IntervalSerializingStream stream = new IntervalSerializingStream(inner);

            ValueTask<RecordBatch?> task = stream.ReadNextRecordBatchAsync(CancellationToken.None);
            Assert.True(task.IsCompletedSuccessfully);
            RecordBatch? result = await task;
            Assert.Same(batch, result);
        }

        [Fact]
        public async Task ReadNextBatch_AsyncInnerStreamAndCancellation_ConvertsAndPropagatesCancel()
        {
            Schema manifestSchema = ManifestSchema("ym", "INTERVAL YEAR TO MONTH", StringType.Default);
            Schema nativeSchema = new Schema.Builder()
                .Field(new Field("ym", new IntervalType(IntervalUnit.YearMonth), true))
                .Build();
            YearMonthIntervalArray ymArray = new YearMonthIntervalArray.Builder().Append(new YearMonthInterval(-15)).Build();
            RecordBatch batch = new RecordBatch(nativeSchema, new IArrowArray[] { ymArray }, 1);

            using AsyncYieldingStream inner = new AsyncYieldingStream(manifestSchema, new[] { batch });
            using IntervalSerializingStream stream = new IntervalSerializingStream(inner);

            RecordBatch? result = await stream.ReadNextRecordBatchAsync(CancellationToken.None);
            Assert.NotNull(result);
            Assert.Equal("-1-3", ((StringArray)result!.Column(0)).GetString(0));
            Assert.Null(await stream.ReadNextRecordBatchAsync(CancellationToken.None));

            using CancellationTokenSource cts = new CancellationTokenSource();
            cts.Cancel();
            await Assert.ThrowsAsync<OperationCanceledException>(
                async () => await stream.ReadNextRecordBatchAsync(cts.Token));
        }

        [Fact]
        public async Task ReadNextBatch_SyncConversionException_ReturnsFaultedValueTask()
        {
            Schema manifestSchema = ManifestSchema("ym", "INTERVAL YEAR TO MONTH", StringType.Default);
            Schema nativeSchema = new Schema.Builder()
                .Field(new Field("ym", new IntervalType(IntervalUnit.YearMonth), true))
                .Build();
            // Trigger an exception inside ConvertColumns on the synchronous completion path
            // (null array entry throws NullReferenceException when serialized).
            RecordBatch badBatch = new RecordBatch(nativeSchema, new IArrowArray[] { null! }, 1);

            using IArrowArrayStream inner = new StubArrowArrayStream(manifestSchema, new[] { badBatch });
            using IntervalSerializingStream stream = new IntervalSerializingStream(inner);

            // Must return a faulted ValueTask rather than throwing synchronously before await.
            ValueTask<RecordBatch?> task = stream.ReadNextRecordBatchAsync(CancellationToken.None);
            Assert.True(task.IsFaulted);
            await Assert.ThrowsAsync<NullReferenceException>(async () => await task);
        }

        [Fact]
        public void Formatting_IsCultureIndependent()
        {
            CultureInfo original = CultureInfo.CurrentCulture;
            string[] cultures = new[] { "", "ar-SA", "de-DE", "fr-FR", "sv-SE", "tr-TR" };
            try
            {
                foreach (string name in cultures)
                {
                    CultureInfo.CurrentCulture = string.IsNullOrEmpty(name)
                        ? CultureInfo.InvariantCulture
                        : CultureInfo.GetCultureInfo(name);
                    Assert.Equal("-178956970-8", IntervalSerializingStream.FormatYearMonth(int.MinValue));
                    Assert.Equal("-3 12:30:15.000500000", IntervalSerializingStream.FormatDuration(-304_215_000_500L, TimeUnit.Microsecond));
                }
            }
            finally
            {
                CultureInfo.CurrentCulture = original;
            }
        }

        // -----------------------------------------------------------------------
        // Independent reference differential test (raw offsets, data, bitmap bytes)
        // -----------------------------------------------------------------------

        [Fact]
        public async Task ReadNextBatch_RandomizedDifferential_MatchesReferenceByteForByte()
        {
            Random rng = new Random(20261210);
            DurationType[] durationTypes = new[]
            {
                DurationType.Second,
                DurationType.Millisecond,
                DurationType.Microsecond,
                DurationType.Nanosecond
            };

            // 1. Scalar helper differential across extremes and random values.
            int[] ymExtremes = new[]
            {
                0, 1, -1, 11, -11, 12, -12, 1199, -1199, 1200, -1200, 11999, -11999, 12000, -12000,
                int.MinValue, int.MinValue + 1, int.MaxValue - 1, int.MaxValue
            };
            foreach (int v in ymExtremes)
            {
                Assert.Equal(ReferenceFormatYearMonth(v), IntervalSerializingStream.FormatYearMonth(v));
            }
            for (int i = 0; i < 2000; i++)
            {
                int v = NextInt32(rng);
                Assert.Equal(ReferenceFormatYearMonth(v), IntervalSerializingStream.FormatYearMonth(v));
            }

            long[] durExtremes = new[]
            {
                0L, 1L, -1L, 999L, -999L, 1000L, -1000L, 86_399L, 86_400L, 86_399_999L, 86_400_000L,
                999_999L, -999_999L, 999_999_999L, -999_999_999L,
                9_223_372_022_400_000_000L, -9_223_372_022_400_000_000L, 9_223_372_022_399_999_999L,
                long.MinValue, long.MinValue + 1, long.MaxValue - 1, long.MaxValue
            };
            foreach (DurationType dtype in durationTypes)
            {
                foreach (long v in durExtremes)
                {
                    Assert.Equal(ReferenceFormatDuration(v, dtype.Unit), IntervalSerializingStream.FormatDuration(v, dtype.Unit));
                }
                for (int i = 0; i < 500; i++)
                {
                    long v = NextInt64(rng);
                    Assert.Equal(ReferenceFormatDuration(v, dtype.Unit), IntervalSerializingStream.FormatDuration(v, dtype.Unit));
                }
            }

            // 2. Slices across every offset 0..64 and varied null patterns (including garbage trailing bitmap bits).
            foreach (DurationType dtype in durationTypes)
            {
                Schema manifestSchema = new Schema.Builder()
                    .Field(new Field("ym", StringType.Default, true, new Dictionary<string, string> { ["Spark:DataType:SqlName"] = "INTERVAL YEAR TO MONTH" }))
                    .Field(new Field("dt", StringType.Default, true, new Dictionary<string, string> { ["Spark:DataType:SqlName"] = "INTERVAL DAY TO SECOND" }))
                    .Build();
                Schema nativeSchema = new Schema.Builder()
                    .Field(new Field("ym", new IntervalType(IntervalUnit.YearMonth), true))
                    .Field(new Field("dt", dtype, true))
                    .Build();

                List<RecordBatch> batches = new List<RecordBatch>();
                List<StringArray> expectedYm = new List<StringArray>();
                List<StringArray> expectedDt = new List<StringArray>();

                // Multi-batch reuse: start with a large batch (2,500 rows) to grow reusable builders,
                // then follow with 65 slices at offsets 0..64 of varied lengths and null patterns.
                {
                    YearMonthIntervalArray ymBig = CreateRandomYearMonthArray(rng, length: 2500, offset: 0, nullPattern: 2, unknownNullCount: false, garbageTrailingBits: true);
                    DurationArray dtBig = CreateRandomDurationArray(rng, dtype, length: 2500, offset: 0, nullPattern: 2, unknownNullCount: false, garbageTrailingBits: true);
                    batches.Add(new RecordBatch(nativeSchema, new IArrowArray[] { ymBig, dtBig }, 2500));
                    expectedYm.Add(BuildReferenceStringArray(ymBig));
                    expectedDt.Add(BuildReferenceStringArray(dtBig));
                }

                int[] sliceLengths = new[] { 0, 1, 2, 3, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65 };
                for (int offset = 0; offset <= 64; offset++)
                {
                    int len = sliceLengths[offset % sliceLengths.Length];
                    int nullPattern = offset % 5; // 0=none, 1=all, 2=sparse, 3=dense, 4=alternating
                    bool unknownNullCount = (offset % 3 == 0);
                    bool garbageTrailing = (offset % 2 == 1);

                    YearMonthIntervalArray ym = CreateRandomYearMonthArray(rng, len, offset, nullPattern, unknownNullCount, garbageTrailing);
                    DurationArray dt = CreateRandomDurationArray(rng, dtype, len, offset, nullPattern, unknownNullCount, garbageTrailing);
                    batches.Add(new RecordBatch(nativeSchema, new IArrowArray[] { ym, dt }, len));
                    expectedYm.Add(BuildReferenceStringArray(ym));
                    expectedDt.Add(BuildReferenceStringArray(dt));
                }

                using IArrowArrayStream inner = new StubArrowArrayStream(manifestSchema, batches);
                using IntervalSerializingStream stream = new IntervalSerializingStream(inner);

                // Keep all output batches alive simultaneously to also verify reused-builder independence.
                List<RecordBatch> outputs = new List<RecordBatch>(batches.Count);
                RecordBatch? outBatch;
                while ((outBatch = await stream.ReadNextRecordBatchAsync(CancellationToken.None)) != null)
                {
                    outputs.Add(outBatch);
                }

                Assert.Equal(batches.Count, outputs.Count);
                for (int b = 0; b < outputs.Count; b++)
                {
                    AssertRawStringArrayEquals(expectedYm[b], Assert.IsType<StringArray>(outputs[b].Column(0)));
                    AssertRawStringArrayEquals(expectedDt[b], Assert.IsType<StringArray>(outputs[b].Column(1)));
                    outputs[b].Dispose();
                    expectedYm[b].Dispose();
                    expectedDt[b].Dispose();
                }
            }
        }

        // Independent test-local reference formatters (verbatim string-interpolation logic)
        private static string ReferenceFormatYearMonth(int totalMonths)
        {
            bool neg = totalMonths < 0;
            long abs = Math.Abs((long)totalMonths);
            long years = abs / 12;
            long months = abs % 12;
            return (neg ? "-" : "") + string.Format(CultureInfo.InvariantCulture, "{0}-{1}", years, months);
        }

        private static string ReferenceFormatDuration(long rawValue, TimeUnit unit)
        {
            if (rawValue == long.MinValue) rawValue += 1;
            bool neg = rawValue < 0;
            long abs = neg ? -rawValue : rawValue;

            long wholeSeconds, subNanos;
            switch (unit)
            {
                case TimeUnit.Second:
                    wholeSeconds = abs;
                    subNanos = 0;
                    break;
                case TimeUnit.Millisecond:
                    wholeSeconds = abs / 1_000L;
                    subNanos = (abs % 1_000L) * 1_000_000L;
                    break;
                case TimeUnit.Nanosecond:
                    wholeSeconds = abs / 1_000_000_000L;
                    subNanos = abs % 1_000_000_000L;
                    break;
                default:
                    wholeSeconds = abs / 1_000_000L;
                    subNanos = (abs % 1_000_000L) * 1_000L;
                    break;
            }

            long days = wholeSeconds / 86400L;
            long remainderSeconds = wholeSeconds % 86400L;
            int hours = (int)(remainderSeconds / 3600L);
            int minutes = (int)((remainderSeconds % 3600L) / 60L);
            int seconds = (int)(remainderSeconds % 60L);

            return (neg ? "-" : "") + string.Format(
                CultureInfo.InvariantCulture,
                "{0} {1:D2}:{2:D2}:{3:D2}.{4:D9}",
                days, hours, minutes, seconds, subNanos);
        }

        private static StringArray BuildReferenceStringArray(IArrowArray array)
        {
            StringArray.Builder builder = new StringArray.Builder();
            if (array is YearMonthIntervalArray ymArray)
            {
                for (int i = 0; i < array.Length; i++)
                {
                    if (array.IsNull(i)) { builder.AppendNull(); continue; }
                    builder.Append(ReferenceFormatYearMonth(ymArray.GetValue(i)!.Value.Months));
                }
            }
            else if (array is DurationArray durationArray)
            {
                TimeUnit unit = ((DurationType)durationArray.Data.DataType).Unit;
                for (int i = 0; i < array.Length; i++)
                {
                    if (array.IsNull(i)) { builder.AppendNull(); continue; }
                    builder.Append(ReferenceFormatDuration(durationArray.GetValue(i)!.Value, unit));
                }
            }
            else
            {
                for (int i = 0; i < array.Length; i++)
                    builder.AppendNull();
            }
            return builder.Build();
        }

        private static void AssertRawStringArrayEquals(StringArray expected, StringArray actual)
        {
            Assert.Equal(expected.Length, actual.Length);
            Assert.Equal(expected.NullCount, actual.NullCount);

            int offsetByteLen = (expected.Length + 1) * sizeof(int);
            Assert.True(
                expected.ValueOffsetsBuffer.Span.Slice(0, offsetByteLen).SequenceEqual(
                    actual.ValueOffsetsBuffer.Span.Slice(0, offsetByteLen)),
                "ValueOffsetsBuffer bytes differ from reference");

            int totalBytes = expected.ValueOffsets[expected.Length];
            if (totalBytes == 0)
            {
                Assert.True(expected.ValueBuffer.IsEmpty);
                Assert.True(actual.ValueBuffer.IsEmpty);
            }
            else
            {
                Assert.True(
                    expected.ValueBuffer.Span.Slice(0, totalBytes).SequenceEqual(
                        actual.ValueBuffer.Span.Slice(0, totalBytes)),
                    "ValueBuffer bytes differ from reference");
            }

            if (expected.NullCount == 0)
            {
                Assert.True(expected.NullBitmapBuffer.IsEmpty);
                Assert.True(actual.NullBitmapBuffer.IsEmpty);
            }
            else
            {
                int bitmapBytes = BitUtility.ByteCount(expected.Length);
                Assert.True(
                    expected.NullBitmapBuffer.Span.Slice(0, bitmapBytes).SequenceEqual(
                        actual.NullBitmapBuffer.Span.Slice(0, bitmapBytes)),
                    "NullBitmapBuffer bytes differ from reference");
            }
        }

        private static int NextInt32(Random rng)
        {
            byte[] buf = new byte[4];
            rng.NextBytes(buf);
            return BitConverter.ToInt32(buf, 0);
        }

        private static long NextInt64(Random rng)
        {
            byte[] buf = new byte[8];
            rng.NextBytes(buf);
            return BitConverter.ToInt64(buf, 0);
        }

        private static ArrowBuffer BuildValidityBitmap(Random rng, int totalBits, int offset, int length, int nullPattern, bool garbageTrailingBits, out int nullCount)
        {
            if (nullPattern == 0 && !garbageTrailingBits)
            {
                nullCount = 0;
                return ArrowBuffer.Empty;
            }

            int byteCount = BitUtility.ByteCount(totalBits);
            ArrowBuffer.Builder<byte> builder = new ArrowBuffer.Builder<byte>(byteCount);
            builder.Resize(byteCount);
            Span<byte> span = builder.Span.Slice(0, byteCount);
            // Seed with non-zero garbage so bits outside [offset, offset + length) and unused trailing bits are dirty.
            span.Fill(garbageTrailingBits ? (byte)0xFF : (byte)0x00);

            nullCount = 0;
            for (int i = 0; i < totalBits; i++)
            {
                bool valid = nullPattern switch
                {
                    0 => true,
                    1 => false,
                    2 => rng.Next(10) != 0,   // ~10% nulls
                    3 => rng.Next(10) == 0,   // ~90% nulls
                    _ => (i & 1) == 0         // alternating
                };
                if (valid)
                    span[i >> 3] |= (byte)(1 << (i & 7));
                else
                    span[i >> 3] &= (byte)~(1 << (i & 7));

                if (i >= offset && i < offset + length && !valid)
                    nullCount++;
            }

            return builder.Build();
        }

        private static YearMonthIntervalArray CreateRandomYearMonthArray(Random rng, int length, int offset, int nullPattern, bool unknownNullCount, bool garbageTrailingBits)
        {
            int total = offset + length + 3;
            ArrowBuffer.Builder<int> valBuilder = new ArrowBuffer.Builder<int>(total);
            for (int i = 0; i < total; i++)
            {
                int v = (i % 10) switch
                {
                    0 => 0,
                    1 => int.MinValue,
                    2 => int.MaxValue,
                    3 => -1,
                    4 => -10,
                    5 => 12000,
                    _ => NextInt32(rng)
                };
                valBuilder.Append(v);
            }

            ArrowBuffer validity = BuildValidityBitmap(rng, total, offset, length, nullPattern, garbageTrailingBits, out int nullCount);
            ArrayData data = new ArrayData(
                new IntervalType(IntervalUnit.YearMonth),
                length,
                unknownNullCount ? -1 : nullCount,
                offset,
                new[] { validity, valBuilder.Build() });
            return new YearMonthIntervalArray(data);
        }

        private static DurationArray CreateRandomDurationArray(Random rng, DurationType dtype, int length, int offset, int nullPattern, bool unknownNullCount, bool garbageTrailingBits)
        {
            int total = offset + length + 3;
            ArrowBuffer.Builder<long> valBuilder = new ArrowBuffer.Builder<long>(total);
            for (int i = 0; i < total; i++)
            {
                long v = (i % 10) switch
                {
                    0 => 0L,
                    1 => long.MinValue,
                    2 => long.MaxValue,
                    3 => -1L,
                    4 => 9_223_372_022_400_000_000L,
                    5 => -9_223_372_022_400_000_000L,
                    _ => NextInt64(rng)
                };
                valBuilder.Append(v);
            }

            ArrowBuffer validity = BuildValidityBitmap(rng, total, offset, length, nullPattern, garbageTrailingBits, out int nullCount);
            ArrayData data = new ArrayData(
                dtype,
                length,
                unknownNullCount ? -1 : nullCount,
                offset,
                new[] { validity, valBuilder.Build() });
            return new DurationArray(data);
        }

        // -----------------------------------------------------------------------
        // Helper: trivial IArrowArrayStream backed by a fixed list of batches
        // -----------------------------------------------------------------------

        private sealed class AsyncYieldingStream : IArrowArrayStream
        {
            private readonly Queue<RecordBatch> _batches;

            public AsyncYieldingStream(Schema schema, IEnumerable<RecordBatch> batches)
            {
                Schema = schema;
                _batches = new Queue<RecordBatch>(batches);
            }

            public Schema Schema { get; }

            public async ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default)
            {
                await Task.Yield();
                cancellationToken.ThrowIfCancellationRequested();
                return _batches.Count > 0 ? _batches.Dequeue() : null;
            }

            public void Dispose() { }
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

            public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default)
            {
                RecordBatch? batch = _batches.Count > 0 ? _batches.Dequeue() : null;
                return new ValueTask<RecordBatch?>(batch);
            }

            public void Dispose() { }
        }
    }
}
