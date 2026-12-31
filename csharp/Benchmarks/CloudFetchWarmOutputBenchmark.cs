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
using System.Buffers;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using AdbcDrivers.Databricks;
using K4os.Compression.LZ4.Streams;
using Microsoft.IO;

namespace Apache.Arrow.Adbc.Benchmarks
{
    internal static class CloudFetchWarmOutputBenchmark
    {
        public static void Run(string[] args)
        {
            if (args.Length != 4 || (args[1] != "inline" && args[1] != "cloudfetch"))
                throw new ArgumentException("Usage: --warm-output inline|cloudfetch <arm> <source-commit>");
            const int decodedBytes = 128 * 1024 * 1024;
            const int warmups = 2;
            const int iterations = 4;
            byte[] expected = new byte[decodedBytes];
            new Random(42).NextBytes(expected);
            byte[] compressed;
            using (var encoded = new MemoryStream())
            {
                using (Stream encoder = LZ4Stream.Encode(encoded, leaveOpen: true)) encoder.Write(expected);
                compressed = encoded.ToArray();
            }
            using var database = new DatabricksDatabase(new Dictionary<string, string>());
            const BindingFlags fields = BindingFlags.Instance | BindingFlags.NonPublic;
            var outputManager = (RecyclableMemoryStreamManager)typeof(DatabricksDatabase)
                .GetField("RecyclableMemoryStreamManager", fields)!.GetValue(database)!;
            var stagingManager = (RecyclableMemoryStreamManager?)typeof(DatabricksDatabase)
                .GetField("CloudFetchStagingStreamManager", fields)?.GetValue(database) ?? outputManager;
            var decoderPool = (ArrayPool<byte>)typeof(DatabricksDatabase).GetField("Lz4BufferPool", fields)!.GetValue(database)!;
            var outputCounts = new PoolCounts(outputManager);
            var stagingCounts = ReferenceEquals(outputManager, stagingManager) ? null : new PoolCounts(stagingManager);
            Assembly assembly = typeof(DatabricksDatabase).Assembly;
            Type utilities = assembly.GetType("AdbcDrivers.Databricks.Lz4Utilities")!;
            var inlineDecode = (Func<byte[], RecyclableMemoryStreamManager, ArrayPool<byte>, ReadOnlyMemory<byte>>)utilities
                .GetMethod("DecompressLz4", BindingFlags.Static | BindingFlags.Public, null,
                    new[] { typeof(byte[]), typeof(RecyclableMemoryStreamManager), typeof(ArrayPool<byte>) }, null)!
                .CreateDelegate(typeof(Func<byte[], RecyclableMemoryStreamManager, ArrayPool<byte>, ReadOnlyMemory<byte>>));
            MethodInfo asyncDecode = utilities.GetMethods(BindingFlags.Static | BindingFlags.Public)
                .Single(method => method.Name == "DecompressLz4Async" && method.GetParameters().Length == 4);
            Type downloader = assembly.GetType("AdbcDrivers.Databricks.Reader.CloudFetch.CloudFetchDownloader")!;
            MethodInfo? stageRead = downloader.GetMethod("ReadCompressedResponseBodyAsync", BindingFlags.Static | BindingFlags.NonPublic);
            MethodInfo bodyRead = downloader.GetMethod("ReadResponseBodyAsync", BindingFlags.Static | BindingFlags.NonPublic)!;
            byte[] readBuffer = new byte[81920];

            void Cycle()
            {
                if (args[1] == "inline")
                {
                    ReadOnlyMemory<byte> decoded = inlineDecode(compressed, outputManager, decoderPool);
                    if (!decoded.Span.SequenceEqual(expected)) throw new InvalidOperationException("Inline bytes differ");
                    return;
                }
                RecyclableMemoryStream decodedStream;
                using (var input = new MemoryStream(compressed, writable: false))
                {
                    if (stageRead == null)
                    {
                        byte[] body = ((Task<byte[]>)bodyRead.Invoke(null, new object?[] { input, (long?)compressed.Length, CancellationToken.None })!)
                            .GetAwaiter().GetResult();
                        decodedStream = ((Task<RecyclableMemoryStream>)asyncDecode.Invoke(null,
                            new object[] { body, outputManager, decoderPool, CancellationToken.None })!).GetAwaiter().GetResult();
                    }
                    else
                    {
                        using var staging = stagingManager.GetStream();
                        ((Task)stageRead.Invoke(null, new object?[] { input, staging, (long?)compressed.Length, CancellationToken.None })!)
                            .GetAwaiter().GetResult();
                        staging.Position = 0;
                        decodedStream = ((Task<RecyclableMemoryStream>)asyncDecode.Invoke(null,
                            new object[] { staging, outputManager, decoderPool, CancellationToken.None })!).GetAwaiter().GetResult();
                    }
                }
                using (decodedStream)
                {
                    int offset = 0;
                    int read;
                    while ((read = decodedStream.Read(readBuffer, 0, readBuffer.Length)) != 0)
                    {
                        if (!readBuffer.AsSpan(0, read).SequenceEqual(expected.AsSpan(offset, read)))
                            throw new InvalidOperationException("CloudFetch bytes differ");
                        offset += read;
                    }
                    if (offset != expected.Length) throw new InvalidOperationException("Decoded length differs");
                }
            }

            for (int index = 0; index < warmups; index++) Cycle();
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            var samples = new List<object>();
            int thread = Environment.CurrentManagedThreadId;
            for (int index = 0; index < iterations; index++)
            {
                long outputCreated = outputCounts.Created;
                long outputDiscarded = outputCounts.Discarded;
                long stagingCreated = stagingCounts?.Created ?? 0;
                long stagingDiscarded = stagingCounts?.Discarded ?? 0;
                long outputFreeBefore = outputManager.SmallPoolFreeSize;
                long stagingFreeBefore = stagingManager.SmallPoolFreeSize;
                long before = GC.GetAllocatedBytesForCurrentThread();
                var clock = Stopwatch.StartNew();
                Cycle();
                clock.Stop();
                long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
                if (Environment.CurrentManagedThreadId != thread) throw new InvalidOperationException("Allocation counter crossed threads");
                samples.Add(new
                {
                    Iteration = index + 1, AllocatedBytes = allocated, Milliseconds = clock.Elapsed.TotalMilliseconds,
                    OutputPoolNewBlocks = outputCounts.Created - outputCreated,
                    OutputPoolDiscardEvents = outputCounts.Discarded - outputDiscarded,
                    OutputPoolDiscardedBytes = outputFreeBefore + (outputCounts.Created - outputCreated) * outputManager.Settings.BlockSize - outputManager.SmallPoolFreeSize,
                    StagingPoolNewBlocks = (stagingCounts?.Created ?? 0) - stagingCreated,
                    StagingPoolDiscardEvents = (stagingCounts?.Discarded ?? 0) - stagingDiscarded,
                    StagingPoolDiscardedBytes = stagingCounts == null ? 0 : stagingFreeBefore + (stagingCounts.Created - stagingCreated) * stagingManager.Settings.BlockSize - stagingManager.SmallPoolFreeSize,
                    OutputFreeBytes = outputManager.SmallPoolFreeSize, StagingFreeBytes = stageRead == null ? 0 : stagingManager.SmallPoolFreeSize,
                    OutputInUseBytes = outputManager.SmallPoolInUseSize, StagingInUseBytes = stageRead == null ? 0 : stagingManager.SmallPoolInUseSize
                });
            }
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            Console.WriteLine(JsonSerializer.Serialize(new
            {
                Arm = args[2], SourceCommit = args[3], Mode = args[1], Runtime = Environment.Version.ToString(),
                DecodedBytes = decodedBytes, CompressedBytes = compressed.Length, Payload = "Random(42) bytes; LZ4 defaults",
                Warmups = warmups, Iterations = iterations, HasPooledStaging = stageRead != null,
                SharedStageAndOutputPool = stageRead != null && ReferenceEquals(outputManager, stagingManager),
                OutputSmallFreeLimit = outputManager.Settings.MaximumSmallPoolFreeBytes,
                OutputLargeFreeLimit = outputManager.Settings.MaximumLargePoolFreeBytes,
                StagingSmallFreeLimit = stageRead == null ? 0 : stagingManager.Settings.MaximumSmallPoolFreeBytes,
                RetainedManagedBytes = GC.GetTotalMemory(false), WorkingSetBytes = Process.GetCurrentProcess().WorkingSet64,
                Samples = samples
            }));
        }

        private sealed class PoolCounts
        {
            public long Created;
            public long Discarded;

            public PoolCounts(RecyclableMemoryStreamManager manager)
            {
                manager.BlockCreated += (_, _) => Created++;
                manager.BufferDiscarded += (_, _) => Discarded++;
            }
        }
    }
}

#endif
