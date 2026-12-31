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

#if NET8_0_OR_GREATER

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using AdbcDrivers.Databricks;
using Microsoft.IO;

namespace Apache.Arrow.Adbc.Benchmarks
{
    internal static class CloudFetchStagingBenchmark
    {
        public static void Run(string[] args)
        {
            if (args.Length != 3 || (args[1] != "bare" && args[1] != "bounded"))
                throw new ArgumentException("Usage: --staging-growth bare|bounded <MiB (1..1024)>");
            int mib = int.Parse(args[2], CultureInfo.InvariantCulture);
            if (mib < 1 || mib > 1024) throw new ArgumentOutOfRangeException(nameof(args));
            long length = mib * 1024L * 1024;
            var read = (Func<Stream, RecyclableMemoryStream, long?, CancellationToken, Task>)typeof(DatabricksDatabase).Assembly
                .GetType("AdbcDrivers.Databricks.Reader.CloudFetch.CloudFetchDownloader")!
                .GetMethod("ReadCompressedResponseBodyAsync", BindingFlags.Static | BindingFlags.NonPublic)!
                .CreateDelegate(typeof(Func<Stream, RecyclableMemoryStream, long?, CancellationToken, Task>));
            using var database = new DatabricksDatabase(new Dictionary<string, string>());
            var manager = (RecyclableMemoryStreamManager)typeof(DatabricksDatabase)
                .GetField("CloudFetchStagingStreamManager", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(database)!;
            using var staging = manager.GetStream();
            var blocks = (List<byte[]>)typeof(RecyclableMemoryStream).GetFields(BindingFlags.NonPublic | BindingFlags.Instance)
                .Single(field => field.FieldType == typeof(List<byte[]>) &&
                    !field.Name.Contains("dirty", StringComparison.OrdinalIgnoreCase)).GetValue(staging)!;
            int lastCapacity = blocks.Capacity;
            int capacityChanges = 0;
            long referenceArrayBytes = 0;
            using var source = new GeneratedBody(length, () =>
            {
                if (blocks.Capacity == lastCapacity) return;
                lastCapacity = blocks.Capacity;
                capacityChanges++;
                referenceArrayBytes += blocks.Capacity * (long)IntPtr.Size;
            });
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            long before = GC.GetAllocatedBytesForCurrentThread();
            var stopwatch = Stopwatch.StartNew();
            if (args[1] == "bare") ReadBare(source, staging).GetAwaiter().GetResult();
            else read(source, staging, length, CancellationToken.None).GetAwaiter().GetResult();
            stopwatch.Stop();
            long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
            if (staging.Length != length) throw new InvalidOperationException("Incorrect staged length");
            staging.Position = length - 1;
            if (staging.ReadByte() != 0x5a) throw new InvalidOperationException("Incorrect staged bytes");
            long headroom = staging.Capacity64 - length;
            long peakWorkingSet = Process.GetCurrentProcess().PeakWorkingSet64;
            staging.Dispose();
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            Console.WriteLine(JsonSerializer.Serialize(new
            {
                Arm = args[1], Runtime = Environment.Version.ToString(), Bytes = length,
                Milliseconds = stopwatch.Elapsed.TotalMilliseconds, AllocatedBytes = allocated,
                ObservedReferenceArrayChanges = capacityChanges,
                ObservedReferenceArrayPayloadBytes = referenceArrayBytes,
                HeadroomBytes = headroom, PeakWorkingSetBytes = peakWorkingSet,
                IdleSmallPoolBytes = manager.SmallPoolFreeSize, InUseBytes = manager.SmallPoolInUseSize
            }));
        }

        private static async Task ReadBare(Stream source, RecyclableMemoryStream destination)
        {
            int read;
            while ((read = await source.ReadAsync(destination.GetMemory(), CancellationToken.None)) != 0)
                destination.Advance(read);
        }

        private sealed class GeneratedBody : Stream
        {
            private readonly Action _beforeRead;
            private long _remaining;

            public GeneratedBody(long length, Action beforeRead)
            {
                _remaining = length;
                _beforeRead = beforeRead;
            }

            private int ReadBody(Span<byte> buffer)
            {
                _beforeRead();
                int count = (int)Math.Min(buffer.Length, _remaining);
                buffer.Slice(0, count).Fill(0x5a);
                _remaining -= count;
                return count;
            }

            public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default) =>
                new ValueTask<int>(ReadBody(buffer.Span));
            public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
                Task.FromResult(ReadBody(buffer.AsSpan(offset, count)));
            public override int Read(byte[] buffer, int offset, int count) => ReadBody(buffer.AsSpan(offset, count));
            public override bool CanRead => true;
            public override bool CanSeek => false;
            public override bool CanWrite => false;
            public override long Length => throw new NotSupportedException();
            public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
            public override void Flush() => throw new NotSupportedException();
            public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
            public override void SetLength(long value) => throw new NotSupportedException();
            public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        }
    }
}

#endif
