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

using System;
using System.Buffers;
using System.Collections.Concurrent;
using System.IO;
using System.Reflection;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using AdbcDrivers.Databricks.Reader.CloudFetch;
using AdbcDrivers.Databricks.Reader.CloudFetch.StragglerDownload;
using AdbcDrivers.HiveServer2.Hive2;
using Apache.Arrow.Adbc.Tracing;
using K4os.Compression.LZ4.Streams;
using Microsoft.IO;
using Moq;
using Xunit;

namespace AdbcDrivers.Databricks.Tests.Unit.Reader.CloudFetch
{
    public class CloudFetchDownloaderBufferTests
    {
        [Theory]
        [InlineData(null, true)]
        [InlineData(0L, true)]
        [InlineData(1L, true)]
        [InlineData(10_000_000L, true)]
        [InlineData(long.MaxValue, true)]
        [InlineData(null, false)]
        public async Task Download_PreservesEveryByteRegardlessOfContentLength(long? contentLength, bool compressed)
        {
            byte[] expected = Payload(300_000);
            byte[] body = compressed ? Compress(expected) : expected;
            using var fixture = new DownloadFixture(_ => new BodyStream(body), contentLength, compressed);
            using DownloadResult result = fixture.CreateResult();

            await fixture.DownloadAsync(result);

            Assert.Equal(expected, ReadAll(result.DataStream));
            Assert.Equal(1, fixture.RequestCount);
            if (compressed) Assert.True(fixture.Manager.SmallPoolFreeSize >= body.Length);
            result.Dispose();
            Assert.Equal(0, fixture.Manager.SmallPoolInUseSize);
        }

        [Fact]
        public async Task Download_RetryDiscardsLongerPartialResponse()
        {
            byte[] expected = Payload(9_000);
            byte[] body = Compress(expected);
            using var fixture = new DownloadFixture(
                attempt => attempt == 1 ? new BodyStream(Payload(300_000), failAfter: 200_000) : new BodyStream(body));
            using DownloadResult result = fixture.CreateResult();

            await fixture.DownloadAsync(result);

            Assert.Equal(2, fixture.RequestCount);
            Assert.Equal(expected, ReadAll(result.DataStream));
            result.Dispose();
            Assert.Equal(0, fixture.Manager.SmallPoolInUseSize);
        }

        [Fact]
        public async Task Download_ExhaustedRetriesRejectPartialResponseAndReturnBuffers()
        {
            using var fixture = new DownloadFixture(_ => new BodyStream(Payload(300_000), failAfter: 150_000));
            using DownloadResult result = fixture.CreateResult();

            InvalidOperationException error = await Assert.ThrowsAsync<InvalidOperationException>(() => fixture.DownloadAsync(result));

            Assert.Contains("Failed to download file", error.Message);
            Assert.Equal(2, fixture.RequestCount);
            Assert.Equal(0, fixture.Manager.SmallPoolInUseSize);
        }

        [Fact]
        public async Task Download_RetryAfterPostReadDisposeFailureDiscardsPriorBody()
        {
            byte[] body = Compress(Payload(300_000));
            byte[] partial = Compress(Payload(9_000));
            using var fixture = new DownloadFixture(attempt => attempt == 1
                ? new BodyStream(body, throwOnDispose: true)
                : new BodyStream(partial, failAfter: partial.Length));
            using DownloadResult result = fixture.CreateResult();

            InvalidOperationException error = await Assert.ThrowsAsync<InvalidOperationException>(() => fixture.DownloadAsync(result));

            Assert.Contains("Failed to download file", error.Message);
            Assert.Equal(2, fixture.RequestCount);
            Assert.Equal(0, fixture.Manager.SmallPoolInUseSize);
        }

        [Fact]
        public async Task Download_InvalidCompressedDataDoesNotRetryOrLeakBuffers()
        {
            using var fixture = new DownloadFixture(_ => new BodyStream(Payload(200_000)));
            using DownloadResult result = fixture.CreateResult();

            InvalidOperationException error = await Assert.ThrowsAsync<InvalidOperationException>(() => fixture.DownloadAsync(result));

            Assert.Contains("Error decompressing data", error.Message);
            Assert.Equal(1, fixture.RequestCount);
            Assert.Equal(0, fixture.Manager.SmallPoolInUseSize);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task Download_RetryReleasesStagingBeforeBackoff(bool failOnDispose)
        {
            byte[] body = Compress(Payload(300_000));
            using var cancellation = new CancellationTokenSource();
            using var fixture = new DownloadFixture(_ => new BodyStream(body,
                failAfter: failOnDispose ? int.MaxValue : 150_000, throwOnDispose: failOnDispose), retryDelayMs: 30_000);
            using DownloadResult result = fixture.CreateResult();
            var released = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            fixture.Manager.StreamDisposed += (_, _) => released.TrySetResult(true);

            Task download = fixture.DownloadAsync(result, cancellation.Token);
            try
            {
                Assert.Same(released.Task, await Task.WhenAny(released.Task, Task.Delay(TimeSpan.FromSeconds(3))));
                Assert.True(SpinWait.SpinUntil(() => fixture.Manager.SmallPoolInUseSize == 0, TimeSpan.FromSeconds(1)));
                Assert.Equal(1, fixture.RequestCount);
            }
            finally
            {
                cancellation.Cancel();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => download);
            }
        }

        [Fact]
        public async Task Download_CancelDuringBodyReadReturnsStagingBuffers()
        {
            using var cancellation = new CancellationTokenSource();
            using var fixture = new DownloadFixture(_ => new BodyStream(Payload(300_000), cancelAfter: 150_000, cancellation: cancellation));
            using DownloadResult result = fixture.CreateResult();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => fixture.DownloadAsync(result, cancellation.Token));

            Assert.Equal(1, fixture.RequestCount);
            Assert.Equal(0, fixture.Manager.SmallPoolInUseSize);
        }

        [Fact]
        public async Task Download_DisposedResultDoesNotRetainAnyBuffers()
        {
            byte[] body = Compress(Payload(300_000));
            using var fixture = new DownloadFixture(_ => new BodyStream(body));
            DownloadResult result = fixture.CreateResult();
            result.Dispose();

            await fixture.DownloadAsync(result);

            Assert.Equal(0, fixture.Manager.SmallPoolInUseSize);
        }

        [Fact]
        public async Task Download_FallbackManagerIsBoundedAndReusedAcrossFiles()
        {
            byte[] expected = Payload(300_000);
            byte[] body = Compress(expected);
            using var fixture = new DownloadFixture(_ => new BodyStream(body), useFallbackManager: true);
            Assert.Equal(DatabricksDatabase.MaximumStagingPoolFreeBytes, fixture.Manager.Settings.MaximumSmallPoolFreeBytes);
            for (int index = 0; index < 2; index++)
            {
                using (DownloadResult result = fixture.CreateResult(index))
                {
                    await fixture.DownloadAsync(result);
                    Assert.Equal(expected, ReadAll(result.DataStream));
                    Assert.True(fixture.Manager.SmallPoolFreeSize >= body.Length);
                }
                Assert.Equal(0, fixture.Manager.SmallPoolInUseSize);
            }
            Assert.Equal(2, fixture.RequestCount);
        }

        [Fact]
        public async Task Download_PartialStragglerRetryReturnsStagingBeforeNextAttempt()
        {
            byte[] expected = Payload(300_000);
            byte[] body = Compress(expected);
            using var globalCancellation = new CancellationTokenSource();
            using var fixture = new DownloadFixture(_ => new BodyStream(body), stragglerEnabled: true);
            fixture.ResponseFactory = (_, attempt) =>
            {
                Assert.Equal(0, fixture.Manager.SmallPoolInUseSize);
                return new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = new StreamContent(new BodyStream(body, beforeRead: (position, token) =>
                    {
                        if (attempt == 1 && position >= 150_000)
                        {
                            Assert.True(fixture.Manager.SmallPoolInUseSize > 0);
                            fixture.CancelStraggler();
                            token.ThrowIfCancellationRequested();
                        }
                        return Task.CompletedTask;
                    }))
                };
            };
            using DownloadResult result = fixture.CreateResult();

            await fixture.DownloadAsync(result, globalCancellation.Token);

            Assert.False(globalCancellation.IsCancellationRequested);
            Assert.Equal(2, fixture.RequestCount);
            Assert.Equal(expected, ReadAll(result.DataStream));
            result.Dispose();
            Assert.Equal(0, fixture.Manager.SmallPoolInUseSize);
        }

        [Fact]
        public async Task Download_PostEofStragglerCancellationKeepsCompletedBody()
        {
            byte[] expected = Payload(300_000);
            byte[] body = Compress(expected);
            using var globalCancellation = new CancellationTokenSource();
            using var fixture = new DownloadFixture(_ => new BodyStream(body), stragglerEnabled: true);
            fixture.ResponseFactory = (_, _) => new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new StreamContent(new BodyStream(body, onDispose: () =>
                {
                    Assert.True(fixture.Manager.SmallPoolInUseSize >= body.Length);
                    fixture.CancelStraggler().ThrowIfCancellationRequested();
                }))
            };
            using DownloadResult result = fixture.CreateResult();

            await fixture.DownloadAsync(result, globalCancellation.Token);

            Assert.False(globalCancellation.IsCancellationRequested);
            Assert.Equal(1, fixture.RequestCount);
            Assert.Equal(expected, ReadAll(result.DataStream));
            result.Dispose();
            Assert.Equal(0, fixture.Manager.SmallPoolInUseSize);
        }

        [Fact]
        public async Task Download_DisposedClientAfterPartialBodyDoesNotRetryOrRetainStaging()
        {
            byte[] body = Compress(Payload(300_000));
            using var fixture = new DownloadFixture(_ => new BodyStream(body, failAfter: 150_000,
                readFailure: new ObjectDisposedException("HttpClient")));
            using DownloadResult result = fixture.CreateResult();

            InvalidOperationException error = await Assert.ThrowsAsync<InvalidOperationException>(() => fixture.DownloadAsync(result));

            Assert.Contains(nameof(ObjectDisposedException), error.Message);
            Assert.Equal(1, fixture.RequestCount);
            Assert.Equal(0, fixture.Manager.SmallPoolInUseSize);
        }

        [Theory]
        [InlineData(HttpStatusCode.Unauthorized)]
        [InlineData(HttpStatusCode.Forbidden)]
        public async Task Download_RefreshedUrlDecodesCompressedBody(HttpStatusCode status)
        {
            byte[] expected = Payload(300_000);
            byte[] body = Compress(expected);
            using var fixture = new DownloadFixture(_ => new BodyStream(body));
            using DownloadResult refreshed = fixture.CreateResult(url: "https://test.invalid/refreshed");
            fixture.Fetcher.Setup(fetcher => fetcher.RefreshUrlsAsync(0, It.IsAny<CancellationToken>()))
                .ReturnsAsync(new IDownloadResult[] { refreshed });
            fixture.ResponseFactory = (request, attempt) =>
            {
                Assert.Equal(0, fixture.Manager.SmallPoolInUseSize);
                if (attempt == 1) return new HttpResponseMessage(status);
                Assert.Equal(refreshed.FileUrl, request.RequestUri!.AbsoluteUri);
                return new HttpResponseMessage(HttpStatusCode.OK) { Content = new StreamContent(new BodyStream(body)) };
            };
            using DownloadResult result = fixture.CreateResult();

            await fixture.DownloadAsync(result);

            fixture.Fetcher.Verify(fetcher => fetcher.RefreshUrlsAsync(0, It.IsAny<CancellationToken>()), Times.Once);
            Assert.Equal(2, fixture.RequestCount);
            Assert.Equal(expected, ReadAll(result.DataStream));
            result.Dispose();
            Assert.Equal(0, fixture.Manager.SmallPoolInUseSize);
        }

        [Fact]
        public async Task Download_ConcurrentReadersKeepSeparateResponseBuffers()
        {
            const int count = 10;
            byte[][] expected = Enumerable.Range(0, count).Select(index => Payload(300_000, index)).ToArray();
            byte[][] bodies = expected.Select(Compress).ToArray();
            var allStaged = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            int staged = 0;
            using var fixture = new DownloadFixture(_ => throw new InvalidOperationException("A request URL is required"));
            fixture.ResponseFactory = (request, _) =>
            {
                int index = int.Parse(request.RequestUri!.Segments.Last());
                bool waiting = false;
                return new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = new StreamContent(new BodyStream(bodies[index], beforeRead: async (position, _) =>
                    {
                        if (waiting || position < 150_000) return;
                        waiting = true;
                        if (Interlocked.Increment(ref staged) == count) allStaged.TrySetResult(true);
                        await release.Task;
                    }))
                };
            };
            Task[] reads = Enumerable.Range(0, count).Select(async index =>
            {
                using DownloadResult result = fixture.CreateResult(index);
                await fixture.DownloadAsync(result);
                Assert.Equal(expected[index], ReadAll(result.DataStream));
            }).ToArray();
            try
            {
                Assert.Same(allStaged.Task, await Task.WhenAny(allStaged.Task, Task.Delay(TimeSpan.FromSeconds(5))));
                Assert.Equal(count, staged);
                Assert.True(fixture.Manager.SmallPoolInUseSize >= count * 150_000L);
            }
            finally
            {
                release.TrySetResult(true);
                await Task.WhenAll(reads);
            }

            Assert.Equal(count, fixture.RequestCount);
            Assert.Equal(0, fixture.Manager.SmallPoolInUseSize);
        }

        private static byte[] Payload(int length, int seed = 42)
        {
            byte[] payload = new byte[length];
            new Random(seed).NextBytes(payload);
            return payload;
        }

        private static byte[] Compress(byte[] payload)
        {
            using var output = new MemoryStream();
            int[] frameSizes = { 0, 81_920, 0, 131_072, payload.Length - 81_920 - 131_072, 0 };
            int offset = 0;
            foreach (int frameSize in payload.Length > 212_992 ? frameSizes : new[] { payload.Length })
            {
                using (Stream compressor = LZ4Stream.Encode(output, leaveOpen: true))
                {
                    compressor.Write(payload, offset, frameSize);
                }
                offset += frameSize;
            }
            return output.ToArray();
        }

        private static byte[] ReadAll(Stream source)
        {
            using var output = new MemoryStream();
            source.CopyTo(output);
            return output.ToArray();
        }

        private sealed class DownloadFixture : HttpMessageHandler
        {
            private readonly Func<int, Stream> _response;
            private readonly long? _contentLength;
            private readonly HttpClient _client;
            private readonly BlockingCollection<IDownloadResult> _downloads = new();
            private readonly BlockingCollection<IDownloadResult> _results = new();
            private readonly CloudFetchDownloader _downloader;
            private readonly Mock<ICloudFetchMemoryBufferManager> _memory = new();
            private int _requestCount;

            public DownloadFixture(Func<int, Stream> response, long? contentLength = null, bool compressed = true, int retryDelayMs = 1, bool stragglerEnabled = false, bool useFallbackManager = false)
            {
                _response = response;
                _contentLength = contentLength;
                _client = new HttpClient(this, disposeHandler: false);
                var tracer = new Mock<IHiveServer2Statement>();
                tracer.Setup(statement => statement.Trace).Returns(new ActivityTrace("CloudFetchBufferTests"));
                _downloader = new CloudFetchDownloader(tracer.Object, _downloads, _results, _memory.Object,
                    _client, Fetcher.Object, new CloudFetchConfiguration
                    {
                        IsLz4Compressed = compressed,
                        ParallelDownloads = 3,
                        MaxRetries = 2,
                        RetryDelayMs = retryDelayMs,
                        MemoryStreamManager = useFallbackManager ? null : OutputManager,
                        StagingMemoryStreamManager = useFallbackManager ? null : Manager,
                        StragglerMitigationConfig = new CloudFetchStragglerMitigationConfig(enabled: stragglerEnabled),
                        Lz4BufferPool = ArrayPool<byte>.Create(4 * 1024 * 1024, 10)
                    });
                if (useFallbackManager)
                {
                    Manager = (RecyclableMemoryStreamManager)typeof(CloudFetchDownloader)
                        .GetField("_stagingMemoryStreamManager", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(_downloader)!;
                    OutputManager = (RecyclableMemoryStreamManager)typeof(CloudFetchDownloader)
                        .GetField("_memoryStreamManager", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(_downloader)!;
                }
            }

            public RecyclableMemoryStreamManager Manager { get; } = DatabricksDatabase.CreateStagingMemoryStreamManager();
            public RecyclableMemoryStreamManager OutputManager { get; } = new();
            public Mock<ICloudFetchResultFetcher> Fetcher { get; } = new();
            public Func<HttpRequestMessage, int, HttpResponseMessage>? ResponseFactory { get; set; }
            public int RequestCount => _requestCount;

            public DownloadResult CreateResult(int index = 0, string? url = null) => new(index, url ?? $"https://test.invalid/chunk/{index}", index, 1, 300_000,
                DateTime.UtcNow.AddHours(1), _memory.Object);

            public async Task DownloadAsync(DownloadResult result, CancellationToken cancellationToken = default)
            {
                Task task = _downloader.DownloadFileAsync(result, cancellationToken);
                Assert.Same(task, await Task.WhenAny(task, Task.Delay(TimeSpan.FromSeconds(10))));
                await task;
            }

            public CancellationToken CancelStraggler()
            {
                var detector = typeof(CloudFetchDownloader).GetField("_stragglerDetector", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(_downloader)!;
                var sources = (ConcurrentDictionary<long, CancellationTokenSource>)typeof(StragglerDownloadDetector)
                    .GetField("_perFileDownloadCancellationTokens", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(detector)!;
                CancellationToken token = sources[0].Token;
                sources[0].Cancel();
                return token;
            }

            protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
            {
                int attempt = Interlocked.Increment(ref _requestCount);
                if (ResponseFactory != null) return Task.FromResult(ResponseFactory(request, attempt));
                var response = new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = new StreamContent(_response(attempt))
                };
                response.Content.Headers.ContentLength = _contentLength;
                return Task.FromResult(response);
            }

            protected override void Dispose(bool disposing)
            {
                if (disposing)
                {
                    Assert.Equal(0, Manager.SmallPoolInUseSize);
                    Assert.Equal(0, OutputManager.SmallPoolInUseSize);
                    _client.Dispose();
                    _downloads.Dispose();
                    _results.Dispose();
                }
                base.Dispose(disposing);
            }
        }

        private sealed class BodyStream : Stream
        {
            private readonly MemoryStream _source;
            private readonly int _failAfter;
            private readonly int _cancelAfter;
            private readonly CancellationTokenSource? _cancellation;
            private bool _throwOnDispose;
            private readonly Exception? _readFailure;
            private readonly Func<long, CancellationToken, Task>? _beforeRead;
            private Action? _onDispose;

            public BodyStream(byte[] data, int failAfter = int.MaxValue, int cancelAfter = int.MaxValue,
                CancellationTokenSource? cancellation = null, bool throwOnDispose = false, Exception? readFailure = null,
                Func<long, CancellationToken, Task>? beforeRead = null, Action? onDispose = null)
            {
                _source = new MemoryStream(data);
                _failAfter = failAfter;
                _cancelAfter = cancelAfter;
                _cancellation = cancellation;
                _throwOnDispose = throwOnDispose;
                _readFailure = readFailure;
                _beforeRead = beforeRead;
                _onDispose = onDispose;
            }

            public override bool CanRead => true;
            public override bool CanSeek => false;
            public override bool CanWrite => false;
            public override long Length => throw new NotSupportedException();
            public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
            public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
            public override async Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (_beforeRead != null) await _beforeRead(_source.Position, cancellationToken);
                cancellationToken.ThrowIfCancellationRequested();
                if (_source.Position >= _failAfter) throw _readFailure ?? new IOException("Connection lost during body read");
                if (_source.Position >= _cancelAfter)
                {
                    _cancellation!.Cancel();
                    cancellationToken.ThrowIfCancellationRequested();
                }
                return await _source.ReadAsync(buffer, offset, Math.Min(count, 8191), cancellationToken);
            }
            public override void Flush() => throw new NotSupportedException();
            public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
            public override void SetLength(long value) => throw new NotSupportedException();
            public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
            protected override void Dispose(bool disposing)
            {
                if (disposing) _source.Dispose();
                base.Dispose(disposing);
                Action? onDispose = _onDispose;
                _onDispose = null;
                if (disposing) onDispose?.Invoke();
                if (disposing && _throwOnDispose)
                {
                    _throwOnDispose = false;
                    throw new IOException("Body disposal failed");
                }
            }
        }
    }
}
