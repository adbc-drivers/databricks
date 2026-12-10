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
using System.IO;
using System.IO.Compression;
using System.Net;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Threading;
using System.Threading.Tasks;

namespace AdbcDrivers.Databricks.Http
{
    /// <summary>
    /// Delegating handler that negotiates gzip/deflate response compression and lazily decompresses
    /// matching response bodies. Placing decompression above the shared transport handler allows
    /// callers with response compression enabled (FeatureFlag, Thrift, CloudFetch, Telemetry) and
    /// disabled (SEA default) to share the same underlying TCP/TLS connection pool.
    /// </summary>
    internal sealed class DecompressionDelegatingHandler : DelegatingHandler
    {
        private static readonly StringWithQualityHeaderValue s_gzipHeader = new StringWithQualityHeaderValue("gzip");
        private static readonly StringWithQualityHeaderValue s_deflateHeader = new StringWithQualityHeaderValue("deflate");

        private enum ContentEncodingKind
        {
            GZip,
            Deflate,
        }

        public DecompressionDelegatingHandler(HttpMessageHandler innerHandler)
            : base(innerHandler)
        {
        }

        protected override async Task<HttpResponseMessage> SendAsync(
            HttpRequestMessage request,
            CancellationToken cancellationToken)
        {
            EnsureAcceptEncodingHeaders(request.Headers.AcceptEncoding);

            HttpResponseMessage response = await base.SendAsync(request, cancellationToken).ConfigureAwait(false);

            if (response.Content == null || response.Content.Headers.ContentEncoding.Count == 0)
            {
                return response;
            }

            List<string> allEncodings = new List<string>(response.Content.Headers.ContentEncoding);
            List<ContentEncodingKind>? encodingsToDecode = null;

            // RFC 9110 §8.4: Content-Encoding lists codings in the order applied, so decode in reverse.
            for (int i = allEncodings.Count - 1; i >= 0; i--)
            {
                string coding = allEncodings[i];
                if (string.Equals(coding, "gzip", StringComparison.OrdinalIgnoreCase))
                {
                    encodingsToDecode ??= new List<ContentEncodingKind>();
                    encodingsToDecode.Add(ContentEncodingKind.GZip);
                }
                else if (string.Equals(coding, "deflate", StringComparison.OrdinalIgnoreCase))
                {
                    encodingsToDecode ??= new List<ContentEncodingKind>();
                    encodingsToDecode.Add(ContentEncodingKind.Deflate);
                }
                else
                {
                    break;
                }
            }

            if (encodingsToDecode == null)
            {
                return response;
            }

            int remainingCount = allEncodings.Count - encodingsToDecode.Count;
            response.Content = new DecompressedContent(response.Content, allEncodings, remainingCount, encodingsToDecode);
            return response;
        }

        private static void EnsureAcceptEncodingHeaders(HttpHeaderValueCollection<StringWithQualityHeaderValue> acceptEncoding)
        {
            bool hasGzip = false;
            bool hasDeflate = false;

            foreach (StringWithQualityHeaderValue value in acceptEncoding)
            {
                if (string.Equals(value.Value, "gzip", StringComparison.OrdinalIgnoreCase))
                {
                    hasGzip = true;
                }
                else if (string.Equals(value.Value, "deflate", StringComparison.OrdinalIgnoreCase))
                {
                    hasDeflate = true;
                }
            }

            if (!hasGzip)
            {
                acceptEncoding.Add(s_gzipHeader);
            }

            if (!hasDeflate)
            {
                acceptEncoding.Add(s_deflateHeader);
            }
        }

        private sealed class DecompressedContent : HttpContent
        {
            private readonly HttpContent _originalContent;
            private readonly List<ContentEncodingKind> _encodingsToDecode;

            public DecompressedContent(
                HttpContent originalContent,
                List<string> allEncodings,
                int remainingEncodingCount,
                List<ContentEncodingKind> encodingsToDecode)
            {
                _originalContent = originalContent;
                _encodingsToDecode = encodingsToDecode;

                foreach (KeyValuePair<string, IEnumerable<string>> header in originalContent.Headers)
                {
                    if (string.Equals(header.Key, "Content-Length", StringComparison.OrdinalIgnoreCase) ||
                        string.Equals(header.Key, "Content-Encoding", StringComparison.OrdinalIgnoreCase))
                    {
                        continue;
                    }

                    Headers.TryAddWithoutValidation(header.Key, header.Value);
                }

                for (int i = 0; i < remainingEncodingCount; i++)
                {
                    Headers.ContentEncoding.Add(allEncodings[i]);
                }
            }

            protected override async Task<Stream> CreateContentReadStreamAsync()
            {
                Stream stream = await _originalContent.ReadAsStreamAsync().ConfigureAwait(false);
                return await WrapStreamAsync(stream, CancellationToken.None).ConfigureAwait(false);
            }

#if NET8_0_OR_GREATER
            protected override async Task<Stream> CreateContentReadStreamAsync(CancellationToken cancellationToken)
            {
                Stream stream = await _originalContent.ReadAsStreamAsync(cancellationToken).ConfigureAwait(false);
                return await WrapStreamAsync(stream, cancellationToken).ConfigureAwait(false);
            }
#endif

            private async Task<Stream> WrapStreamAsync(Stream stream, CancellationToken cancellationToken)
            {
                Stream current = stream;
                try
                {
                    foreach (ContentEncodingKind encoding in _encodingsToDecode)
                    {
                        current = encoding == ContentEncodingKind.GZip
                            ? new GZipStream(current, CompressionMode.Decompress, leaveOpen: false)
                            : await CreateDeflateDecompressionStreamAsync(current, cancellationToken).ConfigureAwait(false);
                    }
                    return current;
                }
                catch
                {
                    current.Dispose();
                    throw;
                }
            }

            private static async Task<Stream> CreateDeflateDecompressionStreamAsync(
                Stream rawStream,
                CancellationToken cancellationToken)
            {
                byte[] header = new byte[2];
                int read = 0;
                while (read < 2)
                {
                    int n = await rawStream.ReadAsync(header, read, 2 - read, cancellationToken).ConfigureAwait(false);
                    if (n == 0)
                    {
                        break;
                    }
                    read += n;
                }

                if (read == 0)
                {
                    rawStream.Dispose();
                    return Stream.Null;
                }

                bool isZlibHeader = read == 2
                    && (header[0] & 0x0F) == 8
                    && (header[0] >> 4) <= 7
                    && (((header[0] << 8) | header[1]) % 31) == 0;

                if (isZlibHeader)
                {
#if NET8_0_OR_GREATER
                    return new ZLibStream(new PrefixStream(header, read, rawStream), CompressionMode.Decompress, leaveOpen: false);
#else
                    // On netstandard2.0/net472, ZLibStream is unavailable; skipping the 2-byte
                    // RFC 1950 header lets DeflateStream decode the raw deflate payload directly.
                    return new DeflateStream(rawStream, CompressionMode.Decompress, leaveOpen: false);
#endif
                }

                return new DeflateStream(new PrefixStream(header, read, rawStream), CompressionMode.Decompress, leaveOpen: false);
            }

            protected override async Task SerializeToStreamAsync(Stream stream, TransportContext? context)
            {
                using Stream decompressed = await CreateContentReadStreamAsync().ConfigureAwait(false);
                await decompressed.CopyToAsync(stream).ConfigureAwait(false);
            }

#if NET8_0_OR_GREATER
            protected override async Task SerializeToStreamAsync(Stream stream, TransportContext? context, CancellationToken cancellationToken)
            {
                using Stream decompressed = await CreateContentReadStreamAsync(cancellationToken).ConfigureAwait(false);
                await decompressed.CopyToAsync(stream, cancellationToken).ConfigureAwait(false);
            }
#endif

            protected override bool TryComputeLength(out long length)
            {
                length = 0;
                return false;
            }

            protected override void Dispose(bool disposing)
            {
                if (disposing)
                {
                    _originalContent.Dispose();
                }

                base.Dispose(disposing);
            }
        }

        private sealed class PrefixStream : Stream
        {
            private readonly byte[] _prefix;
            private readonly int _prefixLength;
            private int _prefixOffset;
            private readonly Stream _inner;

            public PrefixStream(byte[] prefix, int prefixLength, Stream inner)
            {
                _prefix = prefix;
                _prefixLength = prefixLength;
                _inner = inner;
            }

            public override bool CanRead => true;
            public override bool CanSeek => false;
            public override bool CanWrite => false;
            public override long Length => throw new NotSupportedException();
            public override long Position
            {
                get => throw new NotSupportedException();
                set => throw new NotSupportedException();
            }

            public override int Read(byte[] buffer, int offset, int count)
            {
                if (_prefixOffset < _prefixLength)
                {
                    int toCopy = Math.Min(count, _prefixLength - _prefixOffset);
                    Buffer.BlockCopy(_prefix, _prefixOffset, buffer, offset, toCopy);
                    _prefixOffset += toCopy;
                    return toCopy;
                }

                return _inner.Read(buffer, offset, count);
            }

            public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
            {
                if (_prefixOffset < _prefixLength)
                {
                    int toCopy = Math.Min(count, _prefixLength - _prefixOffset);
                    Buffer.BlockCopy(_prefix, _prefixOffset, buffer, offset, toCopy);
                    _prefixOffset += toCopy;
                    return Task.FromResult(toCopy);
                }

                return _inner.ReadAsync(buffer, offset, count, cancellationToken);
            }

#if NET8_0_OR_GREATER
            public override int Read(Span<byte> buffer)
            {
                if (_prefixOffset < _prefixLength)
                {
                    int toCopy = Math.Min(buffer.Length, _prefixLength - _prefixOffset);
                    _prefix.AsSpan(_prefixOffset, toCopy).CopyTo(buffer);
                    _prefixOffset += toCopy;
                    return toCopy;
                }

                return _inner.Read(buffer);
            }

            public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
            {
                if (_prefixOffset < _prefixLength)
                {
                    int toCopy = Math.Min(buffer.Length, _prefixLength - _prefixOffset);
                    _prefix.AsSpan(_prefixOffset, toCopy).CopyTo(buffer.Span);
                    _prefixOffset += toCopy;
                    return new ValueTask<int>(toCopy);
                }

                return _inner.ReadAsync(buffer, cancellationToken);
            }
#endif

            public override void Flush() => _inner.Flush();
            public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
            public override void SetLength(long value) => throw new NotSupportedException();
            public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

            protected override void Dispose(bool disposing)
            {
                if (disposing)
                {
                    _inner.Dispose();
                }

                base.Dispose(disposing);
            }
        }
    }
}
