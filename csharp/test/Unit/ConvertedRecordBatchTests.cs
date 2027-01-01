/*
* Copyright (c) 2025 ADBC Drivers Contributors
*
* Licensed under the Apache License, Version 2.0 (the "License");
* you may not use this file except in compliance with the License.
* You may obtain a copy of the License at
*
*    http://www.apache.org/licenses/LICENSE-2.0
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
using System.IO;
using System.Threading.Tasks;
using AdbcDrivers.Databricks.StatementExecution;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Memory;
using Apache.Arrow.Types;
using Xunit;

namespace AdbcDrivers.Databricks.Tests.Unit
{
    // Streams that replace some columns must still release the batch they read when the caller disposes the result.
    // Batches read by ArrowStreamReader own their memory themselves, so disposing the columns alone is not enough.
    public class ConvertedRecordBatchTests
    {
        public static TheoryData<string> Conversions => new TheoryData<string>
        {
            "interval", "complex", "null", "tableType", "geoArrow", "ewkt", "ewktThenComplex",
        };

        [Theory]
        [MemberData(nameof(Conversions))]
        public async Task Dispose_ReleasesSourceMemory(string conversion)
        {
            var allocator = new TrackingAllocator();
            (string name, string? sqlName, IArrowArray column) = CreateColumn(conversion);
            using IArrowArrayStream stream = Convert(conversion,
                new ArrowStreamReader(new MemoryStream(ToIpc(name, sqlName, column)), allocator));

            for (int i = 0; i < 2; i++)
            {
                RecordBatch batch = (await stream.ReadNextRecordBatchAsync())!;
                Assert.Equal(1, allocator.Live);

                // Both the passed-through and the converted column are readable until the batch is disposed.
                Assert.Equal(7, ((Int32Array)batch.Column(0)).GetValue(0));
                AssertConverted(conversion, batch.Column(1));

                batch.Dispose();
                batch.Dispose();
                Assert.Equal(0, allocator.Live);
            }
            Assert.Null(await stream.ReadNextRecordBatchAsync());
        }

        private static readonly byte[] PointWkb =
            { 1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xF0, 0x3F, 0, 0, 0, 0, 0, 0, 0, 0x40 }; // POINT(1 2)

        private static (string Name, string? SqlName, IArrowArray Column) CreateColumn(string conversion)
        {
            switch (conversion)
            {
                case "interval":
                    return ("v", "INTERVAL DAY TO SECOND", new DurationArray.Builder(DurationType.Microsecond).Append(1_000_000L).Build());
                case "complex":
                    return ("v", "STRUCT<x:INT>", Struct(("x", new Int32Array.Builder().Append(3).Build())));
                case "null":
                    return ("v", "VOID", new NullArray(1));
                case "tableType":
                    return ("TABLE_TYPE", null, new StringArray.Builder().Append("").Build());
                case "ewktThenComplex":
                    return ("v", "STRUCT<g:GEOMETRY(4326)>", Struct(("g", Point())));
                default:
                    return ("v", "GEOMETRY(4326)", Point());
            }
        }

        private static StructArray Point() => Struct(
            ("srid", new Int32Array.Builder().Append(4326).Build()),
            ("wkb", new BinaryArray.Builder().Append(PointWkb.AsSpan()).Build()));

        private static StructArray Struct(params (string Name, IArrowArray Values)[] children)
        {
            var fields = new List<Field>();
            var arrays = new List<IArrowArray>();
            foreach ((string name, IArrowArray values) in children)
            {
                fields.Add(new Field(name, values.Data.DataType, true));
                arrays.Add(values);
            }
            return new StructArray(new StructType(fields), 1, arrays, ArrowBuffer.Empty, 0);
        }

        private static IArrowArrayStream Convert(string conversion, IArrowArrayStream inner) => conversion switch
        {
            "interval" => new IntervalSerializingStream(inner),
            "complex" => new ComplexTypeSerializingStream(inner),
            "null" => new NullColumnSerializingStream(inner),
            "tableType" => new TableTypeDefaultingStream(inner),
            "geoArrow" => new GeospatialTransformingStream(inner, true, false),
            "ewkt" => new GeospatialTransformingStream(inner, false, false),
            "ewktThenComplex" => new ComplexTypeSerializingStream(new GeospatialTransformingStream(inner, false, false)),
            _ => throw new ArgumentOutOfRangeException(nameof(conversion)),
        };

        private static void AssertConverted(string conversion, IArrowArray column)
        {
            if (conversion == "geoArrow")
            {
                Assert.Equal(PointWkb, ((BinaryArray)column).GetBytes(0).ToArray());
                return;
            }
            string? value = ((StringArray)column).GetString(0);
            switch (conversion)
            {
                case "interval": Assert.Equal("0 00:00:01.000000000", value); break;
                case "complex": Assert.Equal("{\"x\":3}", value); break;
                case "null": Assert.Null(value); break;
                case "tableType": Assert.Equal("TABLE", value); break;
                default: Assert.Contains("SRID=4326;POINT", value); break;
            }
        }

        private static byte[] ToIpc(string name, string? sqlName, IArrowArray column)
        {
            var metadata = sqlName == null
                ? null
                : new Dictionary<string, string> { [ColumnMetadataHelper.ArrowMetadataKey] = sqlName };
            var schema = new Schema(new[]
            {
                new Field("id", Int32Type.Default, true),
                new Field(name, column.Data.DataType, true, metadata),
            }, null);
            using var batch = new RecordBatch(schema, new[] { new Int32Array.Builder().Append(7).Build(), column }, 1);
            using var stream = new MemoryStream();
            using (var writer = new ArrowStreamWriter(stream, schema, leaveOpen: true))
            {
                writer.WriteRecordBatch(batch);
                writer.WriteRecordBatch(batch);
                writer.WriteEnd();
            }
            return stream.ToArray();
        }

        private sealed class TrackingAllocator : MemoryAllocator
        {
            public int Live { get; private set; }

            protected override IMemoryOwner<byte> AllocateInternal(int length, out int bytesAllocated)
            {
                bytesAllocated = length;
                Live++;
                return new Owner(this, length);
            }

            private sealed class Owner : IMemoryOwner<byte>
            {
                private readonly TrackingAllocator _allocator;
                private byte[]? _bytes;

                public Owner(TrackingAllocator allocator, int length)
                {
                    _allocator = allocator;
                    _bytes = new byte[length];
                }

                public Memory<byte> Memory => _bytes ?? throw new ObjectDisposedException(nameof(Owner));

                public void Dispose()
                {
                    if (_bytes == null) return;
                    _bytes = null;
                    _allocator.Live--;
                }
            }
        }
    }
}
