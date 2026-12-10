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
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Apache.Arrow.Adbc;
using Apache.Arrow.Adbc.Tracing;
using Xunit;

namespace AdbcDrivers.Databricks.Tests.Unit
{
    /// <summary>
    /// Tests for the RetryHttpHandler class.
    ///
    /// IMPORTANT: These tests verify retry behavior in isolation. In production, RetryHttpHandler
    /// must be positioned INSIDE (closer to network) ThriftErrorMessageHandler in the handler chain
    /// so that retries happen before exceptions are thrown. See DatabricksConnection.CreateHttpHandler()
    /// for the correct handler chain ordering and detailed explanation.
    /// </summary>
    public class RetryHttpHandlerTest
    {
        public static IEnumerable<object[]> ReplayCases()
        {
            foreach (string contentKind in new[] { "bytes", "string", "seekable", "nonseekable", "derived", "derived-string", "derived-stream", "empty", "null"
#if NET8_0_OR_GREATER
                , "memory"
#endif
            })
            {
                yield return new object[] { contentKind, 503 };
                yield return new object[] { contentKind, -1 };
            }
            foreach (string contentKind in new[] { "offset", "moved", "empty-stream" })
            {
                yield return new object[] { contentKind, 503 };
            }
            foreach (int status in new[] { 408, 429, 500, 502, 504, -2 })
            {
                yield return new object[] { "bytes", status };
            }
        }

        [Theory]
        [MemberData(nameof(ReplayCases))]
        public async Task RetriesPreserveOriginalContentAndHeaders(string contentKind, int status)
        {
            byte[] expected = Encoding.UTF8.GetBytes("SELECT '雪\0é' /*" + new string('x', 100000) + "*/");
            HttpContent? content;
            switch (contentKind)
            {
                case "bytes": content = new ByteArrayContent(expected); break;
                case "string": content = new StringContent(Encoding.UTF8.GetString(expected), Encoding.UTF8); break;
                case "seekable": content = new StreamContent(new MemoryStream(expected)); break;
                case "offset":
                    MemoryStream offset = new MemoryStream(new byte[] { 0, 1, 2 }.Concat(expected).ToArray());
                    offset.Position = 3;
                    content = new StreamContent(offset);
                    break;
                case "nonseekable": content = new StreamContent(new NonSeekableStream(expected)); break;
                case "moved":
                    MemoryStream moved = new MemoryStream(new byte[] { 0, 1, 2 }.Concat(expected).ToArray());
                    content = new StreamContent(moved);
                    moved.Position = 3;
                    break;
                case "derived": content = new SingleUseContent(expected); break;
                case "derived-string": content = new SingleUseStringContent(Encoding.UTF8.GetString(expected)); break;
                case "derived-stream": content = new SingleUseStreamContent(expected); break;
#if NET8_0_OR_GREATER
                case "memory": content = new ReadOnlyMemoryContent(expected); break;
#endif
                case "empty": content = new ByteArrayContent(Array.Empty<byte>()); expected = Array.Empty<byte>(); break;
                case "empty-stream": content = new StreamContent(new MemoryStream(Array.Empty<byte>())); expected = Array.Empty<byte>(); break;
                default: content = null; expected = Array.Empty<byte>(); break;
            }
            if (content != null)
            {
                content.Headers.ContentType = new System.Net.Http.Headers.MediaTypeHeaderValue("application/test");
                content.Headers.ContentLength = expected.Length;
                content.Headers.Add("X-Content-Values", new[] { "one", "two" });
            }
            int attempts = 0;
            using CallbackHandler transport = new CallbackHandler(async (request, cancellationToken) =>
            {
                Assert.Equal(HttpMethod.Post, request.Method);
                Assert.Equal("https://example.com/statements", request.RequestUri!.AbsoluteUri);
                Assert.Equal(new[] { "one", "two" }, request.Headers.GetValues("X-Request-Values"));
                Assert.Equal("Bearer test-token", request.Headers.Authorization!.ToString());
                using MemoryStream captured = new MemoryStream();
                if (request.Content != null)
                {
                    Assert.Equal("application/test", request.Content.Headers.ContentType!.MediaType);
                    Assert.Equal(expected.Length, request.Content.Headers.ContentLength);
                    Assert.Equal(new[] { "one", "two" }, request.Content.Headers.GetValues("X-Content-Values"));
                    await request.Content.CopyToAsync(captured);
                }
                Assert.Equal(expected, captured.ToArray());
                attempts++;
                if (attempts < 2 && status < 0)
                {
                    if (status == -1) throw new IOException("connection reset after upload");
                    throw new HttpRequestException("connection reset", new IOException("interrupted upload"));
                }
                return new HttpResponseMessage(attempts < 2 ? (HttpStatusCode)status : HttpStatusCode.OK)
                {
                    Headers = { { "Retry-After", "1" } }
                };
            });
            using HttpClient client = new HttpClient(new RetryHttpHandler(transport, new MockActivityTracer(), 30, 30, true, true));
            using HttpRequestMessage original = new HttpRequestMessage(HttpMethod.Post, "https://example.com/statements") { Content = content };
            original.Headers.Add("X-Request-Values", new[] { "one", "two" });
            original.Headers.Authorization = new System.Net.Http.Headers.AuthenticationHeaderValue("Bearer", "test-token");
            using HttpResponseMessage response = await client.SendAsync(original);
            Assert.Equal(status == 500 ? HttpStatusCode.InternalServerError : HttpStatusCode.OK, response.StatusCode);
            Assert.Equal(status == 500 ? 1 : 2, attempts);
            if (content is SingleUseContent singleUse) Assert.Equal(1, singleUse.Serializations);
            if (content is SingleUseStringContent singleUseString) Assert.Equal(1, singleUseString.Serializations);
            if (content is SingleUseStreamContent singleUseStream) Assert.Equal(1, singleUseStream.Serializations);
        }

#if NET8_0_OR_GREATER
        [Theory]
        [InlineData("bytes")]
        [InlineData("string")]
        [InlineData("memory")]
        [InlineData("stream")]
        public async Task BufferedContentDoesNotAllocateAnotherPayloadOnSuccess(string contentKind)
        {
            byte[] payload = new byte[551000];
            using HttpClient client = new HttpClient(new RetryHttpHandler(
                new CallbackHandler((request, cancellationToken) => Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK))),
                new MockActivityTracer(), 10, 10));
            using HttpResponseMessage warmup = await client.GetAsync("https://example.com");
            HttpContent content = contentKind == "stream" ? new StreamContent(new MemoryStream(payload))
                : contentKind == "string" ? new StringContent(new string('x', payload.Length))
                : contentKind == "memory" ? new ReadOnlyMemoryContent(payload) : new ByteArrayContent(payload);
            using HttpRequestMessage request = new HttpRequestMessage(HttpMethod.Post, "https://example.com") { Content = content };
            long before = GC.GetAllocatedBytesForCurrentThread();
            using HttpResponseMessage response = await client.SendAsync(request);
            long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
            Assert.InRange(allocated, 0, payload.Length / 2);
        }
#endif

        [Theory]
        [InlineData(false)]
#if NET8_0_OR_GREATER
        [InlineData(true)]
#endif
        public async Task SeekableContentSerializationReceivesCancellation(bool useCancellationOverload)
        {
            using CancellationTokenSource cancellation = new CancellationTokenSource();
            CancellationCheckingStream source = new CancellationCheckingStream(cancellation);
            using HttpClient client = new HttpClient(new RetryHttpHandler(new CallbackHandler(async (request, token) =>
            {
                source.ExpectedToken = token;
                if (useCancellationOverload)
                {
#if NET8_0_OR_GREATER
                    await request.Content!.CopyToAsync(Stream.Null, token);
#else
                    Assert.False(useCancellationOverload);
#endif
                }
                else
                {
                    await request.Content!.CopyToAsync(Stream.Null);
                }
                return new HttpResponseMessage(HttpStatusCode.OK);
            }), new MockActivityTracer(), 10, 10));
            using HttpRequestMessage request = new HttpRequestMessage(HttpMethod.Post, "https://example.com")
            {
                Content = new StreamContent(source)
            };
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => client.SendAsync(request, cancellation.Token));
            Assert.True(source.CopyCalled);
        }

        private sealed class CancellationCheckingStream : MemoryStream
        {
            private readonly CancellationTokenSource _cancellation;
            public bool CopyCalled { get; private set; }
            public CancellationToken ExpectedToken { get; set; }

            public CancellationCheckingStream(CancellationTokenSource cancellation) : base(new byte[] { 1, 2, 3 })
            {
                _cancellation = cancellation;
            }

            public override Task CopyToAsync(Stream destination, int bufferSize, CancellationToken cancellationToken)
            {
                CancelSerialization(cancellationToken);
                return Task.FromCanceled(cancellationToken);
            }

            public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
            {
                CancelSerialization(cancellationToken);
                return Task.FromCanceled<int>(cancellationToken);
            }

            private void CancelSerialization(CancellationToken cancellationToken)
            {
                CopyCalled = true;
                Assert.True(cancellationToken.CanBeCanceled);
                Assert.Equal(ExpectedToken, cancellationToken);
                _cancellation.Cancel();
            }
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task BufferedStreamIsDisposedWithItsRequest(bool fail)
        {
            MemoryStream source = new MemoryStream(new byte[] { 1, 2, 3 });
            using HttpClient client = new HttpClient(new RetryHttpHandler(
                new CallbackHandler((request, cancellationToken) => fail
                    ? Task.FromException<HttpResponseMessage>(new InvalidOperationException("send failed"))
                    : Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK))), new MockActivityTracer(), 10, 10));
            using (HttpRequestMessage request = new HttpRequestMessage(HttpMethod.Post, "https://example.com") { Content = new StreamContent(source) })
            {
                if (fail) await Assert.ThrowsAsync<InvalidOperationException>(() => client.SendAsync(request));
                else
                {
                    using HttpResponseMessage response = await client.SendAsync(request);
                }
#if NET8_0_OR_GREATER
                Assert.True(source.CanRead);
#endif
            }
            Assert.False(source.CanRead);
        }

        [Theory]
        [InlineData("bytes")]
        [InlineData("seekable")]
        [InlineData("nonseekable")]
        public async Task HttpClientHandlerReplaysContentWithoutDisposingItBetweenAttempts(string contentKind)
        {
            byte[] payload = Encoding.UTF8.GetBytes("SELECT '雪\0é' /*" + new string('x', 100000) + "*/");
            TcpListener listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            int port = ((IPEndPoint)listener.LocalEndpoint).Port;
            Task server = Task.Run(async () =>
            {
                for (int attempt = 0; attempt < 3; attempt++)
                {
                    using TcpClient accepted = await listener.AcceptTcpClientAsync();
                    accepted.ReceiveTimeout = 10000;
                    using NetworkStream stream = accepted.GetStream();
                    List<byte> header = new List<byte>();
                    while (header.Count < 65536)
                    {
                        int next = stream.ReadByte();
                        Assert.NotEqual(-1, next);
                        header.Add((byte)next);
                        int count = header.Count;
                        if (count >= 4 && header[count - 4] == 13 && header[count - 3] == 10 && header[count - 2] == 13 && header[count - 1] == 10) break;
                    }
                    string headers = Encoding.ASCII.GetString(header.ToArray());
                    Assert.Contains("Content-Length: " + payload.Length, headers);
                    byte[] captured = new byte[payload.Length];
                    int received = 0;
                    while (received < captured.Length)
                    {
                        int count = await stream.ReadAsync(captured, received, captured.Length - received);
                        Assert.True(count > 0);
                        received += count;
                    }
                    Assert.Equal(payload, captured);
                    byte[] response = Encoding.ASCII.GetBytes("HTTP/1.1 " + (attempt < 2 ? "503 Service Unavailable" : "200 OK")
                        + "\r\nRetry-After: 1\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                    await stream.WriteAsync(response, 0, response.Length);
                }
            });
            bool clientSucceeded = false;
            try
            {
                using HttpClient client = new HttpClient(new RetryHttpHandler(new HttpClientHandler { UseProxy = false }, new MockActivityTracer(), 10, 10))
                {
                    Timeout = TimeSpan.FromSeconds(10)
                };
                using HttpRequestMessage request = new HttpRequestMessage(HttpMethod.Post, "http://127.0.0.1:" + port)
                {
                    Content = contentKind == "bytes" ? new ByteArrayContent(payload)
                        : new StreamContent(contentKind == "seekable" ? new MemoryStream(payload) : new NonSeekableStream(payload))
                };
                using HttpResponseMessage response = await client.SendAsync(request);
                Assert.Equal(HttpStatusCode.OK, response.StatusCode);
                clientSucceeded = true;
            }
            finally
            {
                listener.Stop();
                try
                {
                    Assert.Same(server, await Task.WhenAny(server, Task.Delay(TimeSpan.FromSeconds(5))));
                    await server;
                }
                catch when (!clientSucceeded)
                {
                }
            }
        }

        private sealed class CallbackHandler : HttpMessageHandler
        {
            private readonly Func<HttpRequestMessage, CancellationToken, Task<HttpResponseMessage>> _send;

            public CallbackHandler(Func<HttpRequestMessage, CancellationToken, Task<HttpResponseMessage>> send) => _send = send;

            protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) => _send(request, cancellationToken);
        }

        private sealed class SingleUseContent : ByteArrayContent
        {
            public int Serializations { get; private set; }

            public SingleUseContent(byte[] payload) : base(payload) { }

            protected override Task SerializeToStreamAsync(Stream stream, TransportContext? context)
            {
                if (++Serializations != 1) throw new InvalidOperationException("Content serialized twice");
                return base.SerializeToStreamAsync(stream, context);
            }
        }

        private sealed class SingleUseStringContent : StringContent
        {
            public int Serializations { get; private set; }

            public SingleUseStringContent(string payload) : base(payload, Encoding.UTF8) { }

            protected override Task SerializeToStreamAsync(Stream stream, TransportContext? context)
            {
                if (++Serializations != 1) throw new InvalidOperationException("Content serialized twice");
                return base.SerializeToStreamAsync(stream, context);
            }
        }

        private sealed class SingleUseStreamContent : StreamContent
        {
            public int Serializations { get; private set; }

            public SingleUseStreamContent(byte[] payload) : base(new MemoryStream(payload)) { }

            protected override Task SerializeToStreamAsync(Stream stream, TransportContext? context)
            {
                if (++Serializations != 1) throw new InvalidOperationException("Content serialized twice");
                return base.SerializeToStreamAsync(stream, context);
            }
        }

        private sealed class NonSeekableStream : Stream
        {
            private readonly MemoryStream _source;

            public NonSeekableStream(byte[] payload) => _source = new MemoryStream(payload);

            public override bool CanRead => _source.CanRead;
            public override bool CanSeek => false;
            public override bool CanWrite => false;
            public override long Length => throw new NotSupportedException();
            public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
            public override int Read(byte[] buffer, int offset, int count) => _source.Read(buffer, offset, count);
            public override void Flush() => throw new NotSupportedException();
            public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
            public override void SetLength(long value) => throw new NotSupportedException();
            public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

            protected override void Dispose(bool disposing)
            {
                if (disposing) _source.Dispose();
                base.Dispose(disposing);
            }
        }

        /// <summary>
        /// Mock activity tracer for testing.
        /// </summary>
        private class MockActivityTracer : IActivityTracer
        {
            public string? TraceParent { get; set; }
            public ActivityTrace Trace => new ActivityTrace("TestSource", "1.0.0", TraceParent);
            public string AssemblyVersion => "1.0.0";
            public string AssemblyName => "TestAssembly";
        }

        /// <summary>
        /// Tests that RetryHttpHandler implements IActivityTracer and uses TraceActivityAsync for logging.
        /// </summary>
        [Fact]
        public async Task RetryHandlerUsesTraceActivityAsyncForLogging()
        {
            var mockHandler = new MockHttpMessageHandler(
                new HttpResponseMessage(HttpStatusCode.ServiceUnavailable)
                {
                    Headers = { { "Retry-After", "1" } },
                    Content = new StringContent("Service Unavailable")
                });

            mockHandler.SetResponseAfterRetryCount(2, new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new StringContent("Success")
            });

            var mockTracer = new MockActivityTracer();
            var retryHandler = new RetryHttpHandler(mockHandler, mockTracer, 10, 10, true, true);

            // Verify IActivityTracer implementation
            IActivityTracer tracerInterface = retryHandler;
            Assert.NotNull(tracerInterface);
            Assert.Equal("1.0.0", tracerInterface.AssemblyVersion);
            Assert.Equal("TestAssembly", tracerInterface.AssemblyName);

            // Verify retry behavior works
            var httpClient = new HttpClient(retryHandler);
            var response = await httpClient.GetAsync("http://test.com");

            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            Assert.Equal(3, mockHandler.RequestCount);
        }

        /// <summary>
        /// Tests that the RetryHttpHandler properly processes 503 responses with Retry-After headers.
        /// </summary>
        [Fact]
        public async Task RetryAfterHandlerProcesses503Response()
        {
            // Create a mock handler that returns a 503 response with a Retry-After header
            var mockHandler = new MockHttpMessageHandler(
                new HttpResponseMessage(HttpStatusCode.ServiceUnavailable)
                {
                    Headers = { { "Retry-After", "1" } },
                    Content = new StringContent("Service Unavailable")
                });

            // Create the RetryHttpHandler with retry enabled and a 5-second timeout
            var mockTracer = new MockActivityTracer();
            var retryHandler = new RetryHttpHandler(mockHandler, mockTracer, 5, 5, true, true);

            // Create an HttpClient with our handler
            var httpClient = new HttpClient(retryHandler);

            // Set the mock handler to return a success response after the first retry
            mockHandler.SetResponseAfterRetryCount(1, new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new StringContent("Success")
            });

            // Send a request
            var response = await httpClient.GetAsync("http://test.com");

            // Verify the response is OK
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            Assert.Equal("Success", await response.Content.ReadAsStringAsync());
            Assert.Equal(2, mockHandler.RequestCount); // Initial request + 1 retry
        }

        /// <summary>
        /// Tests that the RetryHttpHandler throws an exception when the retry timeout is exceeded.
        /// </summary>
        [Fact]
        public async Task RetryAfterHandlerThrowsWhenTimeoutExceeded()
        {
            // Create a mock handler that always returns a 503 response with a Retry-After header
            var mockHandler = new MockHttpMessageHandler(
                new HttpResponseMessage(HttpStatusCode.ServiceUnavailable)
                {
                    Headers = { { "Retry-After", "2" } },
                    Content = new StringContent("Service Unavailable")
                });

            // Create the RetryHttpHandler with retry enabled and a 1-second timeout
            var mockTracer = new MockActivityTracer();
            var retryHandler = new RetryHttpHandler(mockHandler, mockTracer, 1, 1, true, true);

            // Create an HttpClient with our handler
            var httpClient = new HttpClient(retryHandler);

            // Send a request and expect an AdbcException
            var exception = await Assert.ThrowsAsync<DatabricksException>(async () =>
                await httpClient.GetAsync("http://test.com"));

            // Verify the exception has the correct SQL state
            Assert.Contains("08001", exception.SqlState);
            Assert.Equal(AdbcStatusCode.IOError, exception.Status);

            // Verify we only tried once (since the Retry-After value of 2 exceeds our timeout of 1)
            Assert.Equal(1, mockHandler.RequestCount);
        }

        /// <summary>
        /// Tests that the RetryHttpHandler handles non-retryable responses correctly.
        /// </summary>
        [Fact]
        public async Task RetryAfterHandlerHandlesNonRetryableResponse()
        {
            // Create a mock handler that returns a 404 response
            var mockHandler = new MockHttpMessageHandler(
                new HttpResponseMessage(HttpStatusCode.NotFound)
                {
                    Content = new StringContent("Not Found")
                });

            // Create the RetryHttpHandler with retry enabled
            var mockTracer = new MockActivityTracer();
            var retryHandler = new RetryHttpHandler(mockHandler, mockTracer, 5, 5, true, true);

            // Create an HttpClient with our handler
            var httpClient = new HttpClient(retryHandler);

            // Send a request
            var response = await httpClient.GetAsync("http://test.com");

            // Verify the response is 404
            Assert.Equal(HttpStatusCode.NotFound, response.StatusCode);
            Assert.Equal("Not Found", await response.Content.ReadAsStringAsync());
            Assert.Equal(1, mockHandler.RequestCount); // Only the initial request, no retries
        }

        /// <summary>
        /// Tests that the RetryHttpHandler handles 503 responses without Retry-After headers using exponential backoff.
        /// </summary>
        [Fact]
        public async Task RetryHandlerUsesExponentialBackoffFor503WithoutRetryAfterHeader()
        {
            // Create a mock handler that returns a 503 response without a Retry-After header
            var mockHandler = new MockHttpMessageHandler(
                new HttpResponseMessage(HttpStatusCode.ServiceUnavailable)
                {
                    Content = new StringContent("Service Unavailable")
                });

            // Create the RetryHttpHandler with retry enabled
            var mockTracer = new MockActivityTracer();
            var retryHandler = new RetryHttpHandler(mockHandler, mockTracer, 5, 5, true, true);

            // Create an HttpClient with our handler
            var httpClient = new HttpClient(retryHandler);

            // Set the mock handler to return a success response after the second retry
            mockHandler.SetResponseAfterRetryCount(2, new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new StringContent("Success")
            });

            // Send a request
            var response = await httpClient.GetAsync("http://test.com");

            // Verify the response is OK
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            Assert.Equal("Success", await response.Content.ReadAsStringAsync());
            Assert.Equal(3, mockHandler.RequestCount); // Initial request + 2 retries
        }

        /// <summary>
        /// Tests that the RetryHttpHandler handles invalid Retry-After headers by using exponential backoff.
        /// </summary>
        [Fact]
        public async Task RetryHandlerUsesExponentialBackoffForInvalidRetryAfterHeader()
        {
            // Create a mock handler that returns a 503 response with an invalid Retry-After header
            var mockHandler = new MockHttpMessageHandler(
                new HttpResponseMessage(HttpStatusCode.ServiceUnavailable)
                {
                    Content = new StringContent("Service Unavailable")
                });

            // Add the invalid Retry-After header directly in the test
            var response = new HttpResponseMessage(HttpStatusCode.ServiceUnavailable)
            {
                Content = new StringContent("Service Unavailable")
            };
            response.Headers.TryAddWithoutValidation("Retry-After", "invalid");
            mockHandler.SetResponseAfterRetryCount(0, response);

            // Set the mock handler to return a success response after the first retry
            mockHandler.SetResponseAfterRetryCount(1, new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new StringContent("Success")
            });

            // Create the RetryHttpHandler with retry enabled
            var mockTracer = new MockActivityTracer();
            var retryHandler = new RetryHttpHandler(mockHandler, mockTracer, 5, 5, true, true);

            // Create an HttpClient with our handler
            var httpClient = new HttpClient(retryHandler);

            // Send a request
            response = await httpClient.GetAsync("http://test.com");

            // Verify the response is OK
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            Assert.Equal("Success", await response.Content.ReadAsStringAsync());
            Assert.Equal(2, mockHandler.RequestCount); // Initial request + 1 retry
        }

        /// <summary>
        /// Tests that the RetryHttpHandler properly processes retryable status codes.
        /// </summary>
        [Theory]
        [InlineData(HttpStatusCode.RequestTimeout, "Request Timeout")]      // 408
        [InlineData(HttpStatusCode.BadGateway, "Bad Gateway")]              // 502
        [InlineData(HttpStatusCode.ServiceUnavailable, "Service Unavailable")] // 503
        [InlineData(HttpStatusCode.GatewayTimeout, "Gateway Timeout")]      // 504
        public async Task RetryHandlerProcessesRetryableStatusCodes(HttpStatusCode statusCode, string errorMessage)
        {
            // Create a mock handler that returns the specified status code
            var mockHandler = new MockHttpMessageHandler(
                new HttpResponseMessage(statusCode)
                {
                    Content = new StringContent(errorMessage)
                });

            // Create the RetryHttpHandler with retry enabled
            var mockTracer = new MockActivityTracer();
            var retryHandler = new RetryHttpHandler(mockHandler, mockTracer, 5, 5, true, true);

            // Create an HttpClient with our handler
            var httpClient = new HttpClient(retryHandler);

            // Set the mock handler to return a success response after the first retry
            mockHandler.SetResponseAfterRetryCount(1, new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new StringContent("Success")
            });

            // Send a request
            var response = await httpClient.GetAsync("http://test.com");

            // Verify the response is OK
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            Assert.Equal("Success", await response.Content.ReadAsStringAsync());
            Assert.Equal(2, mockHandler.RequestCount); // Initial request + 1 retry
        }

        /// <summary>
        /// Tests that the RetryHttpHandler properly handles multiple retries with exponential backoff.
        /// </summary>
        [Fact]
        public async Task RetryHandlerHandlesMultipleRetriesWithExponentialBackoff()
        {
            // Create a mock handler that returns a 503 response without a Retry-After header
            var mockHandler = new MockHttpMessageHandler(
                new HttpResponseMessage(HttpStatusCode.ServiceUnavailable)
                {
                    Content = new StringContent("Service Unavailable")
                });

            // Create the RetryHttpHandler with retry enabled and a generous timeout
            var mockTracer = new MockActivityTracer();
            var retryHandler = new RetryHttpHandler(mockHandler, mockTracer, 10, 10, true, true);

            // Create an HttpClient with our handler
            var httpClient = new HttpClient(retryHandler);

            // Set the mock handler to return a success response after the third retry
            mockHandler.SetResponseAfterRetryCount(3, new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new StringContent("Success")
            });

            // Send a request
            var response = await httpClient.GetAsync("http://test.com");

            // Verify the response is OK
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            Assert.Equal("Success", await response.Content.ReadAsStringAsync());
            Assert.Equal(4, mockHandler.RequestCount); // Initial request + 3 retries
        }

        /// <summary>
        /// Tests that the RetryHttpHandler throws an exception when the server keeps returning errors
        /// and we reach the timeout with exponential backoff.
        /// </summary>
        [Theory]
        [InlineData(HttpStatusCode.RequestTimeout)]      // 408
        [InlineData(HttpStatusCode.BadGateway)]          // 502
        [InlineData(HttpStatusCode.ServiceUnavailable)]  // 503
        [InlineData(HttpStatusCode.GatewayTimeout)]      // 504
        public async Task RetryHandlerThrowsWhenServerNeverRecovers(HttpStatusCode statusCode)
        {
            // Create a mock handler that always returns the error status code
            var mockHandler = new MockHttpMessageHandler(
                new HttpResponseMessage(statusCode)
                {
                    Content = new StringContent($"Error: {statusCode}")
                });

            // Create the RetryHttpHandler with a short timeout to make the test run faster
            var mockTracer = new MockActivityTracer();
            var retryHandler = new RetryHttpHandler(mockHandler, mockTracer, 3, 3, true, true);

            // Create an HttpClient with our handler
            var httpClient = new HttpClient(retryHandler);

            // Send a request and expect a DatabricksException
            var exception = await Assert.ThrowsAsync<DatabricksException>(async () =>
                await httpClient.GetAsync("http://test.com"));

            // Verify the exception has the correct SQL state
            Assert.Contains("08001", exception.SqlState);
            Assert.Equal(AdbcStatusCode.IOError, exception.Status);

            // Verify we tried multiple times before giving up
            Assert.True(mockHandler.RequestCount > 1, $"Expected multiple requests, but got {mockHandler.RequestCount}");
        }

        /// <summary>
        /// Tests that the RetryHttpHandler properly handles HTTP TooManyRequests (429) responses with separate timeout.
        /// </summary>
        [Fact]
        public async Task RetryHandlerHandlesRateLimitWithSeparateTimeout()
        {
            // Create a mock handler that returns a TooManyRequests (429) response with a Retry-After header
            var mockHandler = new MockHttpMessageHandler(
                new HttpResponseMessage((HttpStatusCode)429)
                {
                    Headers = { { "Retry-After", "1" } },
                    Content = new StringContent("Too Many Requests")
                });

            // Create the RetryHttpHandler with different timeouts: 900s for ServiceUnavailable, 2s for TooManyRequests
            var mockTracer = new MockActivityTracer();
            var retryHandler = new RetryHttpHandler(mockHandler, mockTracer, 900, 2, true, true);

            // Create an HttpClient with our handler
            var httpClient = new HttpClient(retryHandler);

            // Set the mock handler to return a success response after the first retry
            mockHandler.SetResponseAfterRetryCount(1, new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new StringContent("Success")
            });

            // Send a request
            var response = await httpClient.GetAsync("http://test.com");

            // Verify the response is OK
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            Assert.Equal("Success", await response.Content.ReadAsStringAsync());
            Assert.Equal(2, mockHandler.RequestCount); // Initial request + 1 retry
        }

        /// <summary>
        /// Tests that the RetryHttpHandler respects the rate limit timeout for TooManyRequests (429) responses.
        /// </summary>
        [Fact]
        public async Task RetryHandlerRespectsRateLimitTimeout()
        {
            // Create a mock handler that always returns a TooManyRequests (429) response with a Retry-After header
            var mockHandler = new MockHttpMessageHandler(
                new HttpResponseMessage((HttpStatusCode)429)
                {
                    Headers = { { "Retry-After", "2" } },
                    Content = new StringContent("Too Many Requests")
                });

            // Create the RetryHttpHandler with different timeouts: 900s for ServiceUnavailable, 1s for TooManyRequests
            var mockTracer = new MockActivityTracer();
            var retryHandler = new RetryHttpHandler(mockHandler, mockTracer, 900, 1, true, true);

            // Create an HttpClient with our handler
            var httpClient = new HttpClient(retryHandler);

            // Send a request and expect a DatabricksException
            var exception = await Assert.ThrowsAsync<DatabricksException>(async () =>
                await httpClient.GetAsync("http://test.com"));

            // Verify the exception has the correct SQL state
            Assert.Contains("08001", exception.SqlState);
            Assert.Equal(AdbcStatusCode.IOError, exception.Status);

            // Verify we only tried once (since the Retry-After value of 2 exceeds our TooManyRequests timeout of 1)
            Assert.Equal(1, mockHandler.RequestCount);
        }

        /// <summary>
        /// Tests that transport errors (HttpRequestException) are retried and succeed after recovery.
        /// </summary>
        [Fact]
        public async Task TransportError_HttpRequestException_RetriesAndSucceeds()
        {
            var mockHandler = new MockHttpMessageHandler(
                new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = new StringContent("Success")
                });

            // Throw HttpRequestException for the first 2 attempts, then succeed
            mockHandler.SetExceptionForRequestCount(2, new HttpRequestException("Connection refused"));

            var mockTracer = new MockActivityTracer();
            var retryHandler = new RetryHttpHandler(mockHandler, mockTracer, 10, 10, true, true,
                transportErrorRetryEnabled: true, httpRequestTimeoutSeconds: 0);

            var httpClient = new HttpClient(retryHandler);
            var response = await httpClient.GetAsync("http://test.com");

            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            Assert.Equal(3, mockHandler.RequestCount); // 2 failures + 1 success
        }

        /// <summary>
        /// Tests that transport errors (SocketException) are retried.
        /// </summary>
        [Fact]
        public async Task TransportError_SocketException_RetriesAndSucceeds()
        {
            var mockHandler = new MockHttpMessageHandler(
                new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = new StringContent("Success")
                });

            mockHandler.SetExceptionForRequestCount(1, new SocketException((int)SocketError.ConnectionRefused));

            var mockTracer = new MockActivityTracer();
            var retryHandler = new RetryHttpHandler(mockHandler, mockTracer, 10, 10, true, true,
                transportErrorRetryEnabled: true, httpRequestTimeoutSeconds: 0);

            var httpClient = new HttpClient(retryHandler);
            var response = await httpClient.GetAsync("http://test.com");

            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            Assert.Equal(2, mockHandler.RequestCount);
        }

        /// <summary>
        /// Tests that transport errors (IOException) are retried.
        /// </summary>
        [Fact]
        public async Task TransportError_IOException_RetriesAndSucceeds()
        {
            var mockHandler = new MockHttpMessageHandler(
                new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = new StringContent("Success")
                });

            mockHandler.SetExceptionForRequestCount(1, new IOException("Connection reset by peer"));

            var mockTracer = new MockActivityTracer();
            var retryHandler = new RetryHttpHandler(mockHandler, mockTracer, 10, 10, true, true,
                transportErrorRetryEnabled: true, httpRequestTimeoutSeconds: 0);

            var httpClient = new HttpClient(retryHandler);
            var response = await httpClient.GetAsync("http://test.com");

            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            Assert.Equal(2, mockHandler.RequestCount);
        }

        /// <summary>
        /// Tests that wrapped transport errors (HttpRequestException wrapping SocketException) are retried.
        /// </summary>
        [Fact]
        public async Task TransportError_WrappedException_RetriesAndSucceeds()
        {
            var mockHandler = new MockHttpMessageHandler(
                new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = new StringContent("Success")
                });

            // Simulate the real exception chain: HttpRequestException -> WebException -> SocketException
            var innerException = new SocketException((int)SocketError.ConnectionRefused);
            var outerException = new HttpRequestException("An error occurred while sending the request.", innerException);
            mockHandler.SetExceptionForRequestCount(1, outerException);

            var mockTracer = new MockActivityTracer();
            var retryHandler = new RetryHttpHandler(mockHandler, mockTracer, 10, 10, true, true,
                transportErrorRetryEnabled: true, httpRequestTimeoutSeconds: 0);

            var httpClient = new HttpClient(retryHandler);
            var response = await httpClient.GetAsync("http://test.com");

            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            Assert.Equal(2, mockHandler.RequestCount);
        }

        /// <summary>
        /// Tests that transport error retry throws DatabricksException when timeout is exceeded.
        /// </summary>
        [Fact]
        public async Task TransportError_ThrowsWhenTimeoutExceeded()
        {
            var mockHandler = new MockHttpMessageHandler(
                new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = new StringContent("Success")
                });

            // Always throw — never recover
            mockHandler.SetExceptionForRequestCount(int.MaxValue, new HttpRequestException("Connection refused"));

            var mockTracer = new MockActivityTracer();
            // Use a very short transport error timeout so it exceeds quickly
            var retryHandler = new RetryHttpHandler(mockHandler, mockTracer, 1, 1, true, true,
                transportErrorRetryEnabled: true, httpRequestTimeoutSeconds: 0);

            var httpClient = new HttpClient(retryHandler);

            var exception = await Assert.ThrowsAsync<DatabricksException>(async () =>
                await httpClient.GetAsync("http://test.com"));

            Assert.Contains("08001", exception.SqlState);
            Assert.Equal(AdbcStatusCode.IOError, exception.Status);
            Assert.NotNull(exception.InnerException);
            Assert.IsType<HttpRequestException>(exception.InnerException);
            Assert.True(mockHandler.RequestCount >= 1);
        }

        /// <summary>
        /// Tests that transport error retry is disabled when transportErrorRetryEnabled is false.
        /// </summary>
        [Fact]
        public async Task TransportError_NotRetriedWhenDisabled()
        {
            var mockHandler = new MockHttpMessageHandler(
                new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = new StringContent("Success")
                });

            mockHandler.SetExceptionForRequestCount(1, new HttpRequestException("Connection refused"));

            var mockTracer = new MockActivityTracer();
            var retryHandler = new RetryHttpHandler(mockHandler, mockTracer, 10, 10, true, true,
                transportErrorRetryEnabled: false, httpRequestTimeoutSeconds: 0);

            var httpClient = new HttpClient(retryHandler);

            // Should throw immediately without retry
            await Assert.ThrowsAsync<HttpRequestException>(async () =>
                await httpClient.GetAsync("http://test.com"));

            Assert.Equal(1, mockHandler.RequestCount);
        }

        /// <summary>
        /// Tests that user cancellation is NOT retried even when it looks like a transport error.
        /// </summary>
        [Fact]
        public async Task TransportError_UserCancellationNotRetried()
        {
            var cts = new CancellationTokenSource();
            var mockHandler = new MockHttpMessageHandler(
                new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = new StringContent("Success")
                });

            // Simulate: the handler throws TaskCanceledException because the user's token was cancelled
            mockHandler.SetCancelOnRequest(1, cts);

            var mockTracer = new MockActivityTracer();
            var retryHandler = new RetryHttpHandler(mockHandler, mockTracer, 10, 10, true, true,
                transportErrorRetryEnabled: true, httpRequestTimeoutSeconds: 0);

            var httpClient = new HttpClient(retryHandler);

            var ex = await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                await httpClient.GetAsync("http://test.com", cts.Token));

            Assert.True(cts.IsCancellationRequested);
            Assert.Equal(1, mockHandler.RequestCount);
        }

        /// <summary>
        /// Tests that per-request timeout (TaskCanceledException from internal CTS) is retried.
        /// </summary>
        [Fact]
        public async Task TransportError_PerRequestTimeoutIsRetried()
        {
            var mockHandler = new MockHttpMessageHandler(
                new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = new StringContent("Success")
                });

            // Simulate a dead connection by delaying longer than the per-request timeout
            mockHandler.SetDelayForRequestCount(1, TimeSpan.FromSeconds(5));

            var mockTracer = new MockActivityTracer();
            // Set a very short per-request timeout (1 second) to trigger quickly
            var retryHandler = new RetryHttpHandler(mockHandler, mockTracer, 10, 10, true, true,
                transportErrorRetryEnabled: true, httpRequestTimeoutSeconds: 1);

            var httpClient = new HttpClient(retryHandler);
            var response = await httpClient.GetAsync("http://test.com");

            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            Assert.Equal(2, mockHandler.RequestCount); // 1 timeout + 1 success
        }

        // ---------------------------------------------------------------------
        // Retry telemetry tests (issue #479)
        //
        // The RetryHttpHandler runs on every HTTP send and retries on
        // Retry-After (503/429) responses and on transient transport errors —
        // but historically it emitted zero per-attempt telemetry. A customer
        // reading their own driver logs asking "did my failure retry then
        // succeed, or did it fail without any retry?" could not answer from
        // the trace alone.
        //
        // The fix (around the retry loop) is to emit a `retry.attempt` event
        // for each *retry* (i.e. not the first try) on the wrapping SendAsync
        // activity, carrying attempt_number/delay_ms/reason. The target
        // consumer is the user reading local driver logs, so dashboard-shaped
        // summary tags are intentionally not emitted.
        //
        // These tests capture the activity emitted by RetryHttpHandler via an
        // ActivityListener attached to the MockActivityTracer's source name
        // ("TestSource"), then assert on its Events.
        // ---------------------------------------------------------------------

        /// <summary>
        /// Captures Activity objects emitted by an ActivitySource for in-test
        /// assertions on tags and events.
        /// </summary>
        private sealed class ActivityCapture : IDisposable
        {
            private readonly ActivityListener _listener;
            private readonly object _lock = new();
            private readonly List<Activity> _stopped = new();

            public ActivityCapture(string sourceName)
            {
                _listener = new ActivityListener
                {
                    ShouldListenTo = source => source.Name == sourceName,
                    Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
                    ActivityStopped = activity =>
                    {
                        lock (_lock) { _stopped.Add(activity); }
                    }
                };
                ActivitySource.AddActivityListener(_listener);
            }

            public IReadOnlyList<Activity> StoppedActivities
            {
                get { lock (_lock) { return _stopped.ToArray(); } }
            }

            public void Dispose() => _listener.Dispose();
        }

        /// <summary>
        /// Issue #479: when the first attempt succeeds, no `retry.attempt`
        /// events fire.
        /// </summary>
        [Fact]
        public async Task RetryTelemetry_NoRetry_EmitsNoEvents_Issue479()
        {
            using var capture = new ActivityCapture("TestSource");
            var mockHandler = new MockHttpMessageHandler(new HttpResponseMessage(HttpStatusCode.OK));
            var retryHandler = new RetryHttpHandler(mockHandler, new MockActivityTracer(), 5, 5, true, true);

            await new HttpClient(retryHandler).GetAsync("http://test.com");

            Activity sendAsync = capture.StoppedActivities.Single(a => a.OperationName == "SendAsync");
            Assert.DoesNotContain(sendAsync.Events, e => e.Name == "retry.attempt");
        }

        /// <summary>
        /// Issue #479: each retry triggered by a Retry-After response emits a
        /// `retry.attempt` event with attempt_number / delay_ms / reason. The
        /// reason string must reference the status code so 429 throttles are
        /// distinguishable from 503s.
        /// </summary>
        [Theory]
        [InlineData(HttpStatusCode.ServiceUnavailable, "503")]
        [InlineData((HttpStatusCode)429, "429")]
        public async Task RetryTelemetry_RetryAfter_EmitsAttemptEvents_Issue479(HttpStatusCode status, string expectedReasonSubstring)
        {
            using var capture = new ActivityCapture("TestSource");

            var mockHandler = new MockHttpMessageHandler(new HttpResponseMessage(status)
            {
                Headers = { { "Retry-After", "1" } }
            });
            mockHandler.SetResponseAfterRetryCount(2, new HttpResponseMessage(HttpStatusCode.OK));

            var retryHandler = new RetryHttpHandler(mockHandler, new MockActivityTracer(), 10, 10, true, true);
            await new HttpClient(retryHandler).GetAsync("http://test.com");

            Activity sendAsync = capture.StoppedActivities.Single(a => a.OperationName == "SendAsync");
            var events = sendAsync.Events.Where(e => e.Name == "retry.attempt").ToList();
            Assert.Equal(2, events.Count);

            for (int i = 0; i < events.Count; i++)
            {
                var tags = events[i].Tags.ToDictionary(t => t.Key, t => t.Value);
                Assert.Equal(i + 1, Convert.ToInt32(tags["http.retry.attempt_number"]));
                Assert.True(Convert.ToInt64(tags["http.retry.delay_ms"]) >= 1000); // Retry-After: 1 → 1000ms
                Assert.Contains(expectedReasonSubstring, (string)tags["http.retry.reason"]!);
                Assert.Equal((int)status, Convert.ToInt32(tags["http.response.status_code"])); // OTel semantic-convention name
            }
        }

        /// <summary>
        /// Issue #479: a retry triggered by a transient transport error emits a
        /// `retry.attempt` event carrying the per-retry detail that used to be written
        /// as overwritten span tags — attempt_number, reason, and error_message.
        /// </summary>
        [Fact]
        public async Task RetryTelemetry_TransportError_EmitsAttemptEventWithErrorDetail_Issue479()
        {
            using var capture = new ActivityCapture("TestSource");

            var mockHandler = new MockHttpMessageHandler(new HttpResponseMessage(HttpStatusCode.OK));
            // Throw a transient transport error for the first 2 attempts, then succeed.
            mockHandler.SetExceptionForRequestCount(2, new HttpRequestException("Connection refused"));

            var retryHandler = new RetryHttpHandler(mockHandler, new MockActivityTracer(), 10, 10, true, true,
                transportErrorRetryEnabled: true, httpRequestTimeoutSeconds: 0);
            await new HttpClient(retryHandler).GetAsync("http://test.com");

            Activity sendAsync = capture.StoppedActivities.Single(a => a.OperationName == "SendAsync");
            var events = sendAsync.Events.Where(e => e.Name == "retry.attempt").ToList();
            Assert.Equal(2, events.Count); // 2 transport failures → 2 retry events

            for (int i = 0; i < events.Count; i++)
            {
                var tags = events[i].Tags.ToDictionary(t => t.Key, t => t.Value);
                Assert.Equal(i + 1, Convert.ToInt32(tags["http.retry.attempt_number"]));
                Assert.True(Convert.ToInt64(tags["http.retry.delay_ms"]) >= 1000); // backoff is Math.Max(1, ...) seconds → ≥ 1000ms
                Assert.StartsWith("transport_error_", (string)tags["http.retry.reason"]!);
                Assert.Equal("Connection refused", (string)tags["http.retry.error_message"]!);
            }
        }

        /// <summary>
        /// Mock HttpMessageHandler for testing the RetryHttpHandler.
        /// </summary>
        private class MockHttpMessageHandler : HttpMessageHandler
        {
            private readonly HttpResponseMessage _defaultResponse;
            private HttpResponseMessage? _responseAfterRetryCount;
            private int _retryCountForResponse;
            private Exception? _exception;
            private int _exceptionRequestCount;
            private int _delayRequestCount;
            private TimeSpan _delay;
            private int _cancelOnRequest;
            private CancellationTokenSource? _cancelCts;

            public int RequestCount { get; private set; }

            public MockHttpMessageHandler(HttpResponseMessage defaultResponse)
            {
                _defaultResponse = defaultResponse;
            }

            public void SetResponseAfterRetryCount(int retryCount, HttpResponseMessage response)
            {
                _retryCountForResponse = retryCount;
                _responseAfterRetryCount = response;
            }

            /// <summary>
            /// Throw the specified exception for the first N requests, then return the default response.
            /// </summary>
            public void SetExceptionForRequestCount(int count, Exception exception)
            {
                _exceptionRequestCount = count;
                _exception = exception;
            }

            /// <summary>
            /// Delay the response for the first N requests (to trigger per-request timeout).
            /// </summary>
            public void SetDelayForRequestCount(int count, TimeSpan delay)
            {
                _delayRequestCount = count;
                _delay = delay;
            }

            /// <summary>
            /// Cancel the given CTS on request N to simulate user cancellation.
            /// </summary>
            public void SetCancelOnRequest(int requestNumber, CancellationTokenSource cts)
            {
                _cancelOnRequest = requestNumber;
                _cancelCts = cts;
            }

            protected override async Task<HttpResponseMessage> SendAsync(
                HttpRequestMessage request,
                CancellationToken cancellationToken)
            {
                RequestCount++;

                // Simulate user cancellation
                if (_cancelCts != null && RequestCount == _cancelOnRequest)
                {
                    _cancelCts.Cancel();
                    cancellationToken.ThrowIfCancellationRequested();
                }

                // Simulate transport error
                if (_exception != null && RequestCount <= _exceptionRequestCount)
                {
                    throw _exception;
                }

                // Simulate dead connection (delay to trigger per-request timeout)
                if (_delayRequestCount > 0 && RequestCount <= _delayRequestCount)
                {
                    await Task.Delay(_delay, cancellationToken);
                }

                if (_responseAfterRetryCount != null && RequestCount > _retryCountForResponse)
                {
                    return _responseAfterRetryCount;
                }

                // Create a new response instance to avoid modifying the original
                var response = new HttpResponseMessage
                {
                    StatusCode = _defaultResponse.StatusCode,
                    Content = _defaultResponse.Content
                };

                // Copy headers only if they exist
                if (_defaultResponse.Headers.Contains("Retry-After"))
                {
                    foreach (var value in _defaultResponse.Headers.GetValues("Retry-After"))
                    {
                        response.Headers.Add("Retry-After", value);
                    }
                }

                return response;
            }
        }
    }
}
