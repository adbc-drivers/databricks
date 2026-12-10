/*
* Copyright (c) 2025 ADBC Drivers Contributors
*
* This file has been modified from its original version, which is
* under the Apache License:
*
* Licensed to the Apache Software Foundation (ASF) under one
* or more contributor license agreements.  See the NOTICE file
* distributed with this work for additional information
* regarding copyright ownership.  The ASF licenses this file
* to you under the Apache License, Version 2.0 (the
* "License"); you may not use this file except in compliance
* with the License.  You may obtain a copy of the License at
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
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Apache.Arrow.Adbc;
using K4os.Compression.LZ4.Streams;
using Microsoft.IO;

namespace AdbcDrivers.Databricks
{
    /// <summary>
    /// Utility class for LZ4 compression/decompression operations.
    /// Uses CustomLZ4DecoderStream with custom buffer pooling to handle Databricks' 4MB LZ4 frames efficiently.
    /// </summary>
    internal static class Lz4Utilities
    {
        /// <summary>
        /// Default buffer size for LZ4 decompression operations (80KB).
        /// </summary>
        private const int DefaultBufferSize = 81920;

        /// <summary>
        /// Minimum initial buffer size rented from the pool when frame content length is unknown.
        /// </summary>
        private const int MinPooledBufferSize = 4096;

        /// <summary>
        /// Maximum buffer size rented from <see cref="DatabricksDatabase.Lz4BufferPool"/> (matches its 4MB bucket cap).
        /// Payloads larger than this spill to <see cref="RecyclableMemoryStream"/> to avoid unpooled 2x over-allocation.
        /// </summary>
        private const int MaxPooledBufferSize = 4 * 1024 * 1024;

        /// <summary>
        /// Holds a decompressed LZ4 payload backed either by a pooled <see cref="ArrayPool{Byte}"/>
        /// buffer (returned on <see cref="Dispose"/> unless detached) or by an exact-size GC-owned array.
        /// </summary>
        internal struct PooledLz4Buffer : IDisposable
        {
            private byte[]? _buffer;
            private readonly ArrayPool<byte>? _pool;

            internal PooledLz4Buffer(byte[] buffer, int length, ArrayPool<byte>? pool)
            {
                _buffer = buffer;
                Length = length;
                _pool = pool;
            }

            public int Length { get; }

            public byte[]? Buffer => _buffer;

            public bool HasPooledBuffer => _buffer != null && _pool != null;

            public ReadOnlyMemory<byte> Memory => _buffer != null
                ? new ReadOnlyMemory<byte>(_buffer, 0, Length)
                : ReadOnlyMemory<byte>.Empty;

            /// <summary>
            /// Releases ownership of the underlying buffer so <see cref="Dispose"/> will not return it to the pool.
            /// </summary>
            public void Detach()
            {
                _buffer = null;
            }

            public void Dispose()
            {
                byte[]? buffer = _buffer;
                _buffer = null;
                if (buffer != null && _pool != null)
                {
                    _pool.Return(buffer, clearArray: false);
                }
            }
        }

        /// <summary>
        /// Decompresses LZ4 compressed data into a contiguous buffer rented from <paramref name="outputBufferPool"/>
        /// when the payload fits within the 4MB pool cap, or spills to an exact-size array via
        /// <paramref name="memoryStreamManager"/> for larger payloads.
        /// </summary>
        /// <remarks>
        /// Reading directly from <see cref="CustomLZ4DecoderStream"/> into a pooled contiguous array eliminates
        /// the intermediate <c>Stream.CopyTo</c> buffer, <see cref="RecyclableMemoryStream"/> block copies, and
        /// the LOH <c>ToArray()</c> allocation when the caller retains buffer ownership via
        /// <see cref="PooledLz4Buffer.Detach"/> and returns it on <c>RecordBatch.Dispose</c>.
        /// </remarks>
        internal static PooledLz4Buffer DecompressLz4ToPooledBuffer(
            byte[] compressedData,
            RecyclableMemoryStreamManager memoryStreamManager,
            ArrayPool<byte> decoderBufferPool,
            ArrayPool<byte> outputBufferPool)
        {
            return DecompressLz4ToPooledBuffer(compressedData, DefaultBufferSize, memoryStreamManager, decoderBufferPool, outputBufferPool);
        }

        internal static PooledLz4Buffer DecompressLz4ToPooledBuffer(
            byte[] compressedData,
            int bufferSize,
            RecyclableMemoryStreamManager memoryStreamManager,
            ArrayPool<byte> decoderBufferPool,
            ArrayPool<byte> outputBufferPool)
        {
            try
            {
                if (bufferSize <= 0)
                {
                    throw new ArgumentOutOfRangeException(nameof(bufferSize), "Buffer size must be positive.");
                }

                using (MemoryStream inputStream = new MemoryStream(compressedData, writable: false))
                using (CustomLZ4DecoderStream decompressor = new CustomLZ4DecoderStream(
                    inputStream,
                    descriptor => descriptor.CreateDecoder(),
                    decoderBufferPool,
                    leaveOpen: false,
                    interactive: false))
                {
                    long frameLength = decompressor.Length;
                    if (frameLength > MaxPooledBufferSize)
                    {
                        byte[] exact = DecompressWithRecyclableStream(decompressor, bufferSize, memoryStreamManager);
                        return new PooledLz4Buffer(exact, exact.Length, pool: null);
                    }

                    int initialSize = ComputeInitialBufferSize(compressedData.Length, frameLength);
                    byte[]? buffer = outputBufferPool.Rent(initialSize);
                    int totalRead = 0;

                    try
                    {
                        while (true)
                        {
                            if (totalRead == buffer.Length)
                            {
                                // Probe 1 byte before growing so exact-fit buffers (e.g. known ContentLength
                                // or power-of-two sizes) do not double unnecessarily.
                                int nextByte = decompressor.ReadByte();
                                if (nextByte < 0)
                                {
                                    break;
                                }

                                if (buffer.Length >= MaxPooledBufferSize)
                                {
                                    byte[] spilled = SpillToExactArray(buffer, totalRead, (byte)nextByte, decompressor, bufferSize, memoryStreamManager);
                                    byte[] toReturn = buffer;
                                    buffer = null;
                                    outputBufferPool.Return(toReturn, clearArray: false);
                                    return new PooledLz4Buffer(spilled, spilled.Length, pool: null);
                                }

                                int nextSize = Math.Min(buffer.Length * 2, MaxPooledBufferSize);
                                byte[] larger = outputBufferPool.Rent(nextSize);
                                Buffer.BlockCopy(buffer, 0, larger, 0, totalRead);
                                byte[] oldBuffer = buffer;
                                buffer = larger;
                                outputBufferPool.Return(oldBuffer, clearArray: false);
                                buffer[totalRead++] = (byte)nextByte;
                            }

                            int bytesRead = decompressor.Read(buffer, totalRead, buffer.Length - totalRead);
                            if (bytesRead == 0)
                            {
                                break;
                            }

                            totalRead += bytesRead;
                        }

                        if (totalRead == 0)
                        {
                            byte[] toReturn = buffer;
                            buffer = null;
                            outputBufferPool.Return(toReturn, clearArray: false);
                            return new PooledLz4Buffer(Array.Empty<byte>(), 0, pool: null);
                        }

                        byte[] resultBuffer = buffer;
                        buffer = null;
                        return new PooledLz4Buffer(resultBuffer, totalRead, outputBufferPool);
                    }
                    catch
                    {
                        if (buffer != null)
                        {
                            outputBufferPool.Return(buffer, clearArray: false);
                        }
                        throw;
                    }
                }
            }
            catch (Exception ex)
            {
                throw new AdbcException($"Failed to decompress LZ4 data: {ex.Message}", ex);
            }
        }

        private static int ComputeInitialBufferSize(int compressedLength, long frameLength)
        {
            if (frameLength > 0 && frameLength >= compressedLength)
            {
                return (int)Math.Min(frameLength, MaxPooledBufferSize);
            }

            long estimated = Math.Max((long)compressedLength * 4L, MinPooledBufferSize);
            if (frameLength > estimated)
            {
                estimated = frameLength;
            }

            return (int)Math.Min(estimated, MaxPooledBufferSize);
        }

        private static byte[] DecompressWithRecyclableStream(
            CustomLZ4DecoderStream decompressor,
            int bufferSize,
            RecyclableMemoryStreamManager memoryStreamManager)
        {
            using (RecyclableMemoryStream outputStream = memoryStreamManager.GetStream())
            {
                decompressor.CopyTo(outputStream, bufferSize);
                return outputStream.ToArray();
            }
        }

        private static byte[] SpillToExactArray(
            byte[] prefix,
            int prefixLength,
            byte nextByte,
            CustomLZ4DecoderStream decompressor,
            int bufferSize,
            RecyclableMemoryStreamManager memoryStreamManager)
        {
            using (RecyclableMemoryStream remainderStream = memoryStreamManager.GetStream())
            {
                decompressor.CopyTo(remainderStream, bufferSize);

                int remainderLength = checked((int)remainderStream.Length);
                int totalLength = checked(prefixLength + 1 + remainderLength);
                byte[] result = new byte[totalLength];
                Buffer.BlockCopy(prefix, 0, result, 0, prefixLength);
                result[prefixLength] = nextByte;

                if (remainderLength > 0)
                {
                    remainderStream.Position = 0;
                    int offset = prefixLength + 1;
                    int remaining = remainderLength;
                    while (remaining > 0)
                    {
                        int read = remainderStream.Read(result, offset, remaining);
                        if (read == 0)
                        {
                            throw new EndOfStreamException("Unexpected end of stream while reading decompressed LZ4 remainder.");
                        }
                        offset += read;
                        remaining -= read;
                    }
                }

                return result;
            }
        }

        /// <summary>
        /// Decompresses LZ4 compressed data into memory.
        /// </summary>
        /// <param name="compressedData">The compressed data bytes.</param>
        /// <param name="memoryStreamManager">The RecyclableMemoryStreamManager used for the (pooled) decompression buffer.</param>
        /// <param name="bufferPool">The ArrayPool to use for buffer allocation (from DatabricksDatabase).</param>
        /// <returns>A ReadOnlyMemory containing the decompressed data.</returns>
        /// <exception cref="AdbcException">Thrown when decompression fails.</exception>
        public static ReadOnlyMemory<byte> DecompressLz4(byte[] compressedData, RecyclableMemoryStreamManager memoryStreamManager, ArrayPool<byte> bufferPool)
        {
            return DecompressLz4(compressedData, DefaultBufferSize, memoryStreamManager, bufferPool);
        }

        /// <summary>
        /// Decompresses LZ4 compressed data into memory with a specified buffer size.
        /// </summary>
        /// <remarks>
        /// Decompresses into a pooled <see cref="RecyclableMemoryStream"/> rather than a plain
        /// <see cref="MemoryStream"/>. A plain MemoryStream starts empty and doubles its backing array
        /// as it grows, repeatedly reallocating and copying — landing on the Large Object Heap for the
        /// multi-MB Arrow batches Databricks returns — and then leaves an over-sized buffer. The
        /// recyclable stream instead writes into reused fixed-size blocks (no per-call LOH churn).
        /// <see cref="RecyclableMemoryStream.ToArray"/> then produces a single exact-size, GC-owned
        /// array, which is safe for the caller to retain after the pooled blocks are returned — the
        /// Arrow <c>RecordBatch</c> built from it references this memory beyond this method's scope.
        /// </remarks>
        /// <param name="compressedData">The compressed data bytes.</param>
        /// <param name="bufferSize">The buffer size to use for decompression operations.</param>
        /// <param name="memoryStreamManager">The RecyclableMemoryStreamManager used for the (pooled) decompression buffer.</param>
        /// <param name="bufferPool">The ArrayPool to use for buffer allocation (from DatabricksDatabase).</param>
        /// <returns>A ReadOnlyMemory containing the decompressed data.</returns>
        /// <exception cref="AdbcException">Thrown when decompression fails.</exception>
        public static ReadOnlyMemory<byte> DecompressLz4(byte[] compressedData, int bufferSize, RecyclableMemoryStreamManager memoryStreamManager, ArrayPool<byte> bufferPool)
        {
            try
            {
                using (RecyclableMemoryStream outputStream = memoryStreamManager.GetStream())
                using (MemoryStream inputStream = new MemoryStream(compressedData, writable: false))
                using (CustomLZ4DecoderStream decompressor = new CustomLZ4DecoderStream(
                    inputStream,
                    descriptor => descriptor.CreateDecoder(),
                    bufferPool,
                    leaveOpen: false,
                    interactive: false))
                {
                    decompressor.CopyTo(outputStream, bufferSize);

                    // Copy to an exact-size, GC-owned array before the pooled stream/blocks are
                    // returned on dispose. The caller retains this beyond the stream's lifetime.
                    return outputStream.ToArray();
                }
            }
            catch (Exception ex)
            {
                throw new AdbcException($"Failed to decompress LZ4 data: {ex.Message}", ex);
            }
        }

        /// <summary>
        /// Asynchronously decompresses LZ4 compressed data into memory.
        /// Returns a RecyclableMemoryStream that must be disposed by the caller.
        /// </summary>
        /// <param name="compressedData">The compressed data bytes.</param>
        /// <param name="memoryStreamManager">The RecyclableMemoryStreamManager to use (from DatabricksDatabase).</param>
        /// <param name="bufferPool">The ArrayPool to use for buffer allocation (from DatabricksDatabase).</param>
        /// <param name="cancellationToken">Cancellation token for the async operation.</param>
        /// <returns>A RecyclableMemoryStream containing the decompressed data. Caller must dispose.</returns>
        /// <exception cref="AdbcException">Thrown when decompression fails.</exception>
        public static Task<RecyclableMemoryStream> DecompressLz4Async(
            byte[] compressedData,
            RecyclableMemoryStreamManager memoryStreamManager,
            ArrayPool<byte> bufferPool,
            CancellationToken cancellationToken = default)
        {
            return DecompressLz4Async(compressedData, DefaultBufferSize, memoryStreamManager, bufferPool, cancellationToken);
        }

        /// <summary>
        /// Asynchronously decompresses LZ4 compressed data into memory with a specified buffer size.
        /// Returns a RecyclableMemoryStream that must be disposed by the caller to return the buffer to the pool.
        /// Uses CustomLZ4DecoderStream with custom ArrayPool to efficiently pool 4MB+ buffers.
        /// </summary>
        /// <param name="compressedData">The compressed data bytes.</param>
        /// <param name="bufferSize">The buffer size to use for decompression operations.</param>
        /// <param name="memoryStreamManager">The RecyclableMemoryStreamManager to use (from DatabricksDatabase).</param>
        /// <param name="bufferPool">The ArrayPool to use for buffer allocation (from DatabricksDatabase).</param>
        /// <param name="cancellationToken">Cancellation token for the async operation.</param>
        /// <returns>A RecyclableMemoryStream containing the decompressed data. Caller must dispose.</returns>
        /// <exception cref="AdbcException">Thrown when decompression fails.</exception>
        public static async Task<RecyclableMemoryStream> DecompressLz4Async(
            byte[] compressedData,
            int bufferSize,
            RecyclableMemoryStreamManager memoryStreamManager,
            ArrayPool<byte> bufferPool,
            CancellationToken cancellationToken = default)
        {
            try
            {
                // Use RecyclableMemoryStream for pooled memory allocation
                var outputStream = memoryStreamManager.GetStream();
                try
                {
                    using (var inputStream = new MemoryStream(compressedData))
                    using (var decompressor = new CustomLZ4DecoderStream(
                        inputStream,
                        descriptor => descriptor.CreateDecoder(),
                        bufferPool,
                        leaveOpen: false,
                        interactive: false))
                    {
                        await decompressor.CopyToAsync(outputStream, bufferSize, cancellationToken).ConfigureAwait(false);
                    }

                    // Reset position to beginning for reading
                    outputStream.Position = 0;
                    return outputStream;
                }
                catch
                {
                    // If an error occurs, dispose the stream to return it to the pool
                    outputStream?.Dispose();
                    throw;
                }
            }
            catch (Exception ex)
            {
                throw new AdbcException($"Failed to decompress LZ4 data: {ex.Message}", ex);
            }
        }
    }
}
