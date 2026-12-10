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
        public async Task ReadNextBatch_DurationAllUnits_WithAndWithoutNulls_MatchesFormatDuration()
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
                            expected.Add(IntervalSerializingStream.FormatDuration(sampleValues[i], dtype.Unit));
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

            Assert.Equal(sliceLength, ymOut.Length);
            Assert.Equal(sliceLength, durOut.Length);
            Assert.Equal(ymSlice.NullCount, ymOut.NullCount);
            Assert.Equal(durSlice.NullCount, durOut.NullCount);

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
                    Assert.Equal(IntervalSerializingStream.FormatYearMonth(ymSlice.GetValue(i)!.Value.Months), ymOut.GetString(i));
                    Assert.False(durOut.IsNull(i));
                    Assert.Equal(IntervalSerializingStream.FormatDuration(durSlice.GetValue(i)!.Value, TimeUnit.Microsecond), durOut.GetString(i));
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
