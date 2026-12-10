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
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AdbcDrivers.Databricks.Http;
using Xunit;

namespace AdbcDrivers.Databricks.Tests.Unit.Http
{
    public class DecompressionDelegatingHandlerTests
    {
        private sealed class StubHandler : HttpMessageHandler
        {
            private readonly Func<HttpRequestMessage, HttpResponseMessage> _responder;
            public List<string[]> ObservedAcceptEncoding { get; } = new List<string[]>();

            public StubHandler(Func<HttpRequestMessage, HttpResponseMessage> responder)
            {
                _responder = responder;
            }

            protected override Task<HttpResponseMessage> SendAsync(
                HttpRequestMessage request,
                CancellationToken cancellationToken)
            {
                ObservedAcceptEncoding.Add(request.Headers.AcceptEncoding.Select(v => v.Value).ToArray());
                return Task.FromResult(_responder(request));
            }
        }

        private sealed class TrackingContent : HttpContent
        {
            private readonly byte[] _bytes;
            public bool Disposed { get; private set; }

            public TrackingContent(byte[] bytes)
            {
                _bytes = bytes;
            }

            protected override Task SerializeToStreamAsync(Stream stream, TransportContext? context)
                => stream.WriteAsync(_bytes, 0, _bytes.Length);

            protected override bool TryComputeLength(out long length)
            {
                length = _bytes.Length;
                return true;
            }

            protected override void Dispose(bool disposing)
            {
                if (disposing)
                {
                    Disposed = true;
                }

                base.Dispose(disposing);
            }
        }

        private static byte[] CompressGzip(byte[] raw)
        {
            using MemoryStream ms = new MemoryStream();
            using (GZipStream gz = new GZipStream(ms, CompressionMode.Compress, leaveOpen: true))
            {
                gz.Write(raw, 0, raw.Length);
            }
            return ms.ToArray();
        }

        private static byte[] CompressRawDeflate(byte[] raw)
        {
            using MemoryStream ms = new MemoryStream();
            using (DeflateStream df = new DeflateStream(ms, CompressionMode.Compress, leaveOpen: true))
            {
                df.Write(raw, 0, raw.Length);
            }
            return ms.ToArray();
        }

        private static byte[] CompressZlibDeflate(byte[] raw)
        {
            // Wrap raw deflate in a valid RFC 1950 zlib envelope (CMF=0x78, FLG=0x9C, Adler-32 trailer).
            byte[] deflate = CompressRawDeflate(raw);
            uint s1 = 1;
            uint s2 = 0;
            foreach (byte b in raw)
            {
                s1 = (s1 + b) % 65521;
                s2 = (s2 + s1) % 65521;
            }
            uint adler = (s2 << 16) | s1;

            byte[] result = new byte[2 + deflate.Length + 4];
            result[0] = 0x78;
            result[1] = 0x9C;
            Buffer.BlockCopy(deflate, 0, result, 2, deflate.Length);
            result[result.Length - 4] = (byte)(adler >> 24);
            result[result.Length - 3] = (byte)(adler >> 16);
            result[result.Length - 2] = (byte)(adler >> 8);
            result[result.Length - 1] = (byte)adler;
            return result;
        }

        [Fact]
        public async Task SendAsync_AddsGzipAndDeflateWithoutDuplicating()
        {
            StubHandler stub = new StubHandler(_ => new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new StringContent("plain")
            });

            using DecompressionDelegatingHandler handler = new DecompressionDelegatingHandler(stub);
            using HttpClient client = new HttpClient(handler);

            using HttpRequestMessage req = new HttpRequestMessage(HttpMethod.Get, "https://example.com/a");
            req.Headers.AcceptEncoding.Add(new StringWithQualityHeaderValue("identity"));
            using HttpResponseMessage resp1 = await client.SendAsync(req);
            Assert.Equal("plain", await resp1.Content.ReadAsStringAsync());

            using HttpRequestMessage req2 = new HttpRequestMessage(HttpMethod.Get, "https://example.com/b");
            req2.Headers.AcceptEncoding.Add(new StringWithQualityHeaderValue("gzip"));
            using HttpResponseMessage resp2 = await client.SendAsync(req2);
            Assert.Equal("plain", await resp2.Content.ReadAsStringAsync());

            Assert.Equal(new[] { "identity", "gzip", "deflate" }, stub.ObservedAcceptEncoding[0]);
            Assert.Equal(new[] { "gzip", "deflate" }, stub.ObservedAcceptEncoding[1]);
        }

        [Fact]
        public async Task SendAsync_GzipResponse_DecompressesStripsContentLengthAndPreservesHeaders()
        {
            string expected = "{\"flags\":[{\"name\":\"a\",\"value\":\"true\"}]}";
            byte[] compressed = CompressGzip(Encoding.UTF8.GetBytes(expected));

            StubHandler stub = new StubHandler(_ =>
            {
                ByteArrayContent content = new ByteArrayContent(compressed);
                content.Headers.ContentEncoding.Add("gzip");
                content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
                content.Headers.ContentLength = compressed.Length;
                content.Headers.TryAddWithoutValidation("X-Custom-Content", "kept");
                return new HttpResponseMessage(HttpStatusCode.OK) { Content = content };
            });

            using DecompressionDelegatingHandler handler = new DecompressionDelegatingHandler(stub);
            using HttpClient client = new HttpClient(handler);
            using HttpResponseMessage response = await client.GetAsync(
                "https://example.com/flags",
                HttpCompletionOption.ResponseHeadersRead);

            Assert.Empty(response.Content.Headers.ContentEncoding);
            Assert.Null(response.Content.Headers.ContentLength);
            Assert.Equal("application/json", response.Content.Headers.ContentType?.MediaType);
            Assert.Equal("kept", response.Content.Headers.GetValues("X-Custom-Content").Single());
            Assert.Equal(expected, await response.Content.ReadAsStringAsync());
        }

        [Fact]
        public async Task SendAsync_RawAndZlibDeflateResponses_BothDecompress()
        {
            string expected = "hello-deflate-payload-1234567890";
            byte[] rawBytes = Encoding.UTF8.GetBytes(expected);

            foreach (byte[] compressed in new[] { CompressRawDeflate(rawBytes), CompressZlibDeflate(rawBytes) })
            {
                StubHandler stub = new StubHandler(_ =>
                {
                    ByteArrayContent content = new ByteArrayContent(compressed);
                    content.Headers.ContentEncoding.Add("deflate");
                    return new HttpResponseMessage(HttpStatusCode.OK) { Content = content };
                });

                using DecompressionDelegatingHandler handler = new DecompressionDelegatingHandler(stub);
                using HttpClient client = new HttpClient(handler);
                using HttpResponseMessage response = await client.GetAsync("https://example.com/deflate");

                Assert.Empty(response.Content.Headers.ContentEncoding);
                Assert.Equal(expected, await response.Content.ReadAsStringAsync());
            }
        }

        [Fact]
        public async Task SendAsync_ChainedEncodings_DecodesInReverseOrderAndKeepsUnknownLeadingCoding()
        {
            string expected = "chained-encoding-payload";
            byte[] step1 = CompressGzip(Encoding.UTF8.GetBytes(expected));
            byte[] step2 = CompressRawDeflate(step1);

            StubHandler stub = new StubHandler(_ =>
            {
                ByteArrayContent content = new ByteArrayContent(step2);
                content.Headers.ContentEncoding.Add("custom-outer");
                content.Headers.ContentEncoding.Add("gzip");
                content.Headers.ContentEncoding.Add("deflate");
                return new HttpResponseMessage(HttpStatusCode.OK) { Content = content };
            });

            using DecompressionDelegatingHandler handler = new DecompressionDelegatingHandler(stub);
            using HttpClient client = new HttpClient(handler);
            using HttpResponseMessage response = await client.GetAsync("https://example.com/chained");

            Assert.Equal(new[] { "custom-outer" }, response.Content.Headers.ContentEncoding.ToArray());
            Assert.Equal(expected, await response.Content.ReadAsStringAsync());
        }

        [Fact]
        public async Task SendAsync_UncompressedResponse_PassesOriginalContentUnchanged()
        {
            StringContent original = new StringContent("uncompressed");
            StubHandler stub = new StubHandler(_ => new HttpResponseMessage(HttpStatusCode.OK) { Content = original });

            using DecompressionDelegatingHandler handler = new DecompressionDelegatingHandler(stub);
            using HttpClient client = new HttpClient(handler);
            using HttpResponseMessage response = await client.GetAsync("https://example.com/plain");

            Assert.Same(original, response.Content);
            Assert.Equal("uncompressed", await response.Content.ReadAsStringAsync());
        }

        [Fact]
        public async Task SendAsync_DisposingUnreadCompressedResponse_DisposesOriginalContent()
        {
            TrackingContent original = new TrackingContent(CompressGzip(Encoding.UTF8.GetBytes("ignored-body")));
            original.Headers.ContentEncoding.Add("gzip");
            StubHandler stub = new StubHandler(_ => new HttpResponseMessage(HttpStatusCode.OK) { Content = original });

            using DecompressionDelegatingHandler handler = new DecompressionDelegatingHandler(stub);
            using HttpClient client = new HttpClient(handler);
            HttpResponseMessage response = await client.GetAsync("https://example.com/unread", HttpCompletionOption.ResponseHeadersRead);

            Assert.False(original.Disposed);
            response.Dispose();
            Assert.True(original.Disposed);
        }
    }
}
