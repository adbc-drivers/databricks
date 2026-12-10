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
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using AdbcDrivers.Databricks.Http;
using AdbcDrivers.HiveServer2.Hive2;
using AdbcDrivers.HiveServer2.Spark;
using Apache.Arrow.Adbc;
using Apache.Arrow.Adbc.Tracing;
using Xunit;

namespace AdbcDrivers.Databricks.Tests.Unit.Http
{
    public class PooledHttpHandlerCacheTests
    {
        private sealed class TrackingHandler : HttpMessageHandler
        {
            private int _disposedCount;
            private int _sendCount;

            public int DisposedCount => Volatile.Read(ref _disposedCount);
            public int SendCount => Volatile.Read(ref _sendCount);

            protected override Task<HttpResponseMessage> SendAsync(
                HttpRequestMessage request,
                CancellationToken cancellationToken)
            {
                Interlocked.Increment(ref _sendCount);
                return Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK));
            }

            protected override void Dispose(bool disposing)
            {
                if (disposing)
                {
                    Interlocked.Increment(ref _disposedCount);
                }

                base.Dispose(disposing);
            }
        }

        private sealed class DummyTracer : IActivityTracer
        {
            public ActivityTrace Trace => new ActivityTrace("Test", "1.0.0");
            public string? TraceParent => null;
            public string AssemblyVersion => "1.0.0";
            public string AssemblyName => "Test";
        }

        private static HttpMessageHandler UnwrapUnderlyingHandler(HttpMessageHandler handler)
        {
            HttpMessageHandler current = handler;
            if (current is DecompressionDelegatingHandler decompression)
            {
                current = decompression.InnerHandler!;
            }

            PooledHttpHandlerCache.PooledHandlerLease lease = Assert.IsType<PooledHttpHandlerCache.PooledHandlerLease>(current);
            return lease.PooledInnerHandler;
        }

        [Fact]
        public void AcquireHandler_SameTlsAndProxyConfig_SharesUnderlyingTransportAcrossCompressionModes()
        {
            int factoryCalls = 0;
            PooledHttpHandlerCache cache = new PooledHttpHandlerCache(
                handlerFactory: (_, _, _) =>
                {
                    Interlocked.Increment(ref factoryCalls);
                    return new TrackingHandler();
                });

            Dictionary<string, string> propsA = new Dictionary<string, string>
            {
                [SparkParameters.HostName] = "workspace-a.databricks.com",
                [SparkParameters.Token] = "token-1",
            };
            Dictionary<string, string> propsB = new Dictionary<string, string>
            {
                [SparkParameters.HostName] = "workspace-b.databricks.com",
                [SparkParameters.Token] = "token-2",
            };

            using HttpMessageHandler featureFlagHandler = cache.AcquireHandler(propsA, enableResponseCompression: true);
            using HttpMessageHandler seaHandler = cache.AcquireHandler(propsB, enableResponseCompression: false);
            using HttpMessageHandler thriftHandler = cache.AcquireHandler(propsB, enableResponseCompression: true);

            Assert.Equal(1, factoryCalls);
            Assert.Same(UnwrapUnderlyingHandler(featureFlagHandler), UnwrapUnderlyingHandler(seaHandler));
            Assert.Same(UnwrapUnderlyingHandler(seaHandler), UnwrapUnderlyingHandler(thriftHandler));
        }

        [Fact]
        public async Task AcquireHandler_ConcurrentColdBurst_CreatesSingleUnderlyingHandler()
        {
            int factoryCalls = 0;
            PooledHttpHandlerCache cache = new PooledHttpHandlerCache(
                handlerFactory: (_, _, _) =>
                {
                    Interlocked.Increment(ref factoryCalls);
                    return new TrackingHandler();
                });

            Dictionary<string, string> props = new Dictionary<string, string>();
            ManualResetEventSlim gate = new ManualResetEventSlim(false);
            Task<HttpMessageHandler>[] tasks = Enumerable.Range(0, 16)
                .Select(_ => Task.Run(() =>
                {
                    gate.Wait();
                    return cache.AcquireHandler(props, enableResponseCompression: false);
                }))
                .ToArray();

            gate.Set();
            HttpMessageHandler[] handlers = await Task.WhenAll(tasks);
            try
            {
                Assert.Equal(1, factoryCalls);
                HttpMessageHandler expected = UnwrapUnderlyingHandler(handlers[0]);
                foreach (HttpMessageHandler handler in handlers)
                {
                    Assert.Same(expected, UnwrapUnderlyingHandler(handler));
                }
            }
            finally
            {
                foreach (HttpMessageHandler handler in handlers)
                {
                    handler.Dispose();
                }
            }
        }

        public static IEnumerable<object[]> DistinctTransportConfigs()
        {
            yield return new object[]
            {
                "IsTlsEnabled",
                new Dictionary<string, string> { [HttpTlsOptions.IsTlsEnabled] = "false" }
            };
            yield return new object[]
            {
                "DisableServerCertificateValidation",
                new Dictionary<string, string> { [HttpTlsOptions.DisableServerCertificateValidation] = "true" }
            };
            yield return new object[]
            {
                "AllowHostnameMismatch",
                new Dictionary<string, string> { [HttpTlsOptions.AllowHostnameMismatch] = "true" }
            };
            yield return new object[]
            {
                "AllowSelfSigned",
                new Dictionary<string, string> { [HttpTlsOptions.AllowSelfSigned] = "true" }
            };
            yield return new object[]
            {
                "RevocationMode",
                new Dictionary<string, string> { [HttpTlsOptions.RevocationMode] = RevocationModeConstants.NoCheck }
            };
            yield return new object[]
            {
                "ProxyEnabled",
                new Dictionary<string, string>
                {
                    [HttpProxyOptions.UseProxy] = "true",
                    [HttpProxyOptions.ProxyHost] = "proxy.local",
                    [HttpProxyOptions.ProxyPort] = "8080",
                }
            };
        }

        [Theory]
        [MemberData(nameof(DistinctTransportConfigs))]
        public void AcquireHandler_DifferentTlsOrProxyOption_UsesDistinctHandler(
            string scenario,
            Dictionary<string, string> variantProps)
        {
            _ = scenario;
            PooledHttpHandlerCache cache = new PooledHttpHandlerCache(
                handlerFactory: (_, _, _) => new TrackingHandler());

            using HttpMessageHandler baseline = cache.AcquireHandler(new Dictionary<string, string>(), enableResponseCompression: false);
            using HttpMessageHandler variant = cache.AcquireHandler(variantProps, enableResponseCompression: false);

            Assert.NotSame(UnwrapUnderlyingHandler(baseline), UnwrapUnderlyingHandler(variant));
        }

        public static IEnumerable<object[]> DistinctProxyDetails()
        {
            yield return new object[]
            {
                "ProxyHost",
                new Dictionary<string, string>
                {
                    [HttpProxyOptions.UseProxy] = "true",
                    [HttpProxyOptions.ProxyHost] = "proxy-b.local",
                    [HttpProxyOptions.ProxyPort] = "8080",
                }
            };
            yield return new object[]
            {
                "ProxyPort",
                new Dictionary<string, string>
                {
                    [HttpProxyOptions.UseProxy] = "true",
                    [HttpProxyOptions.ProxyHost] = "proxy-a.local",
                    [HttpProxyOptions.ProxyPort] = "8443",
                }
            };
            yield return new object[]
            {
                "ProxyAuthEnabled",
                new Dictionary<string, string>
                {
                    [HttpProxyOptions.UseProxy] = "true",
                    [HttpProxyOptions.ProxyHost] = "proxy-a.local",
                    [HttpProxyOptions.ProxyPort] = "8080",
                    [HttpProxyOptions.ProxyAuth] = "true",
                    [HttpProxyOptions.ProxyUID] = "alice",
                    [HttpProxyOptions.ProxyPWD] = "secret-1",
                }
            };
            yield return new object[]
            {
                "ProxyIgnoreList",
                new Dictionary<string, string>
                {
                    [HttpProxyOptions.UseProxy] = "true",
                    [HttpProxyOptions.ProxyHost] = "proxy-a.local",
                    [HttpProxyOptions.ProxyPort] = "8080",
                    [HttpProxyOptions.ProxyIgnoreList] = "*.internal.local",
                }
            };
        }

        [Theory]
        [MemberData(nameof(DistinctProxyDetails))]
        public void AcquireHandler_DifferentProxyDetails_UsesDistinctHandler(
            string scenario,
            Dictionary<string, string> variantProps)
        {
            _ = scenario;
            PooledHttpHandlerCache cache = new PooledHttpHandlerCache(
                handlerFactory: (_, _, _) => new TrackingHandler());

            Dictionary<string, string> baselineProps = new Dictionary<string, string>
            {
                [HttpProxyOptions.UseProxy] = "true",
                [HttpProxyOptions.ProxyHost] = "proxy-a.local",
                [HttpProxyOptions.ProxyPort] = "8080",
            };

            using HttpMessageHandler baseline = cache.AcquireHandler(baselineProps, enableResponseCompression: false);
            using HttpMessageHandler variant = cache.AcquireHandler(variantProps, enableResponseCompression: false);

            Assert.NotSame(UnwrapUnderlyingHandler(baseline), UnwrapUnderlyingHandler(variant));
        }

        [Fact]
        public void AcquireHandler_DifferentProxyCredentials_UsesDistinctHandler()
        {
            PooledHttpHandlerCache cache = new PooledHttpHandlerCache(
                handlerFactory: (_, _, _) => new TrackingHandler());

            Dictionary<string, string> credsA = new Dictionary<string, string>
            {
                [HttpProxyOptions.UseProxy] = "true",
                [HttpProxyOptions.ProxyHost] = "proxy.local",
                [HttpProxyOptions.ProxyPort] = "8080",
                [HttpProxyOptions.ProxyAuth] = "true",
                [HttpProxyOptions.ProxyUID] = "alice",
                [HttpProxyOptions.ProxyPWD] = "secret-a",
            };
            Dictionary<string, string> credsB = new Dictionary<string, string>(credsA)
            {
                [HttpProxyOptions.ProxyPWD] = "secret-b",
            };
            Dictionary<string, string> credsC = new Dictionary<string, string>(credsA)
            {
                [HttpProxyOptions.ProxyUID] = "bob",
            };

            using HttpMessageHandler hA = cache.AcquireHandler(credsA, enableResponseCompression: false);
            using HttpMessageHandler hB = cache.AcquireHandler(credsB, enableResponseCompression: false);
            using HttpMessageHandler hC = cache.AcquireHandler(credsC, enableResponseCompression: false);

            Assert.NotSame(UnwrapUnderlyingHandler(hA), UnwrapUnderlyingHandler(hB));
            Assert.NotSame(UnwrapUnderlyingHandler(hA), UnwrapUnderlyingHandler(hC));
        }

        [Fact]
        public void AcquireHandler_IgnoredProxyOptionsWhenProxyDisabled_SharesHandler()
        {
            PooledHttpHandlerCache cache = new PooledHttpHandlerCache(
                handlerFactory: (_, _, _) => new TrackingHandler());

            Dictionary<string, string> propsA = new Dictionary<string, string>();
            Dictionary<string, string> propsB = new Dictionary<string, string>
            {
                [HttpProxyOptions.UseProxy] = "false",
                [HttpProxyOptions.ProxyHost] = "unused-proxy.local",
                [HttpProxyOptions.ProxyPort] = "9999",
            };

            using HttpMessageHandler hA = cache.AcquireHandler(propsA, enableResponseCompression: false);
            using HttpMessageHandler hB = cache.AcquireHandler(propsB, enableResponseCompression: false);

            Assert.Same(UnwrapUnderlyingHandler(hA), UnwrapUnderlyingHandler(hB));
        }

        [Fact]
        public void AcquireHandler_TrustedCertificateFileModified_CreatesNewHandler()
        {
            string tempCert = Path.Combine(Path.GetTempPath(), $"adbc-test-cert-{Guid.NewGuid():N}.pem");
            try
            {
                File.WriteAllText(tempCert, "cert-v1");
                PooledHttpHandlerCache cache = new PooledHttpHandlerCache(
                    handlerFactory: (_, _, _) => new TrackingHandler());

                Dictionary<string, string> props = new Dictionary<string, string>
                {
                    [HttpTlsOptions.TrustedCertificatePath] = tempCert,
                };

                using HttpMessageHandler h1 = cache.AcquireHandler(props, enableResponseCompression: false);
                using HttpMessageHandler h1Same = cache.AcquireHandler(props, enableResponseCompression: false);
                Assert.Same(UnwrapUnderlyingHandler(h1), UnwrapUnderlyingHandler(h1Same));

                File.WriteAllText(tempCert, "cert-v2-longer");
                File.SetLastWriteTimeUtc(tempCert, DateTime.UtcNow.AddSeconds(5));

                using HttpMessageHandler h2 = cache.AcquireHandler(props, enableResponseCompression: false);
                Assert.NotSame(UnwrapUnderlyingHandler(h1), UnwrapUnderlyingHandler(h2));
            }
            finally
            {
                if (File.Exists(tempCert))
                {
                    File.Delete(tempCert);
                }
            }
        }

        [Fact]
        public async Task LeaseLifecycle_DisposingLeaseKeepsPoolAlive_RetiringDisposesOnlyAfterAllLeasesClose()
        {
            List<TrackingHandler> created = new List<TrackingHandler>();
            long fakeTicks = 1000;
            PooledHttpHandlerCache cache = new PooledHttpHandlerCache(
                entryLifetime: TimeSpan.FromSeconds(10),
                handlerFactory: (_, _, _) =>
                {
                    TrackingHandler h = new TrackingHandler();
                    created.Add(h);
                    return h;
                },
                timestampProvider: () => Volatile.Read(ref fakeTicks));

            Dictionary<string, string> props = new Dictionary<string, string>();

            // Acquire two leases from entry #1.
            HttpMessageHandler lease1 = cache.AcquireHandler(props, enableResponseCompression: false);
            HttpMessageHandler lease2 = cache.AcquireHandler(props, enableResponseCompression: false);
            Assert.Single(created);

            // Disposing lease1 must NOT dispose the underlying handler while cached and lease2 is active.
            lease1.Dispose();
            Assert.Equal(0, created[0].DisposedCount);

            // Using a disposed lease throws ObjectDisposedException.
            using HttpClient disposedClient = new HttpClient(lease1, disposeHandler: false);
            await Assert.ThrowsAsync<ObjectDisposedException>(() => disposedClient.GetAsync("https://example.com"));

            // Advance monotonic clock past TTL; acquiring a new lease rotates to entry #2.
            Interlocked.Add(ref fakeTicks, Stopwatch.Frequency * 15);
            using HttpMessageHandler lease3 = cache.AcquireHandler(props, enableResponseCompression: false);
            Assert.Equal(2, created.Count);
            Assert.Same(created[1], UnwrapUnderlyingHandler(lease3));

            // Entry #1 is retired, but lease2 still holds a reference so entry #1 must remain usable.
            Assert.Equal(0, created[0].DisposedCount);
            using (HttpClient client2 = new HttpClient(lease2, disposeHandler: false))
            {
                using HttpResponseMessage resp = await client2.GetAsync("https://example.com");
                Assert.Equal(HttpStatusCode.OK, resp.StatusCode);
            }
            Assert.Equal(1, created[0].SendCount);

            // Releasing the final lease on retired entry #1 disposes it exactly once.
            lease2.Dispose();
            lease2.Dispose();
            Assert.Equal(1, created[0].DisposedCount);
            Assert.Equal(0, created[1].DisposedCount);
        }

        [Fact]
        public void CacheEviction_EnforcesMaxEntriesAndDisposesEvictedEntryWhenIdle()
        {
            List<TrackingHandler> created = new List<TrackingHandler>();
            long fakeTicks = 100;
            PooledHttpHandlerCache cache = new PooledHttpHandlerCache(
                maxEntries: 2,
                handlerFactory: (_, _, _) =>
                {
                    TrackingHandler h = new TrackingHandler();
                    created.Add(h);
                    return h;
                },
                timestampProvider: () => Interlocked.Add(ref fakeTicks, 10));

            Dictionary<string, string> p1 = new Dictionary<string, string>
            {
                [HttpProxyOptions.UseProxy] = "true",
                [HttpProxyOptions.ProxyHost] = "proxy-1.local",
                [HttpProxyOptions.ProxyPort] = "8080",
            };
            Dictionary<string, string> p2 = new Dictionary<string, string>
            {
                [HttpProxyOptions.UseProxy] = "true",
                [HttpProxyOptions.ProxyHost] = "proxy-2.local",
                [HttpProxyOptions.ProxyPort] = "8080",
            };
            Dictionary<string, string> p3 = new Dictionary<string, string>
            {
                [HttpProxyOptions.UseProxy] = "true",
                [HttpProxyOptions.ProxyHost] = "proxy-3.local",
                [HttpProxyOptions.ProxyPort] = "8080",
            };

            HttpMessageHandler h1 = cache.AcquireHandler(p1, enableResponseCompression: false);
            using HttpMessageHandler h2 = cache.AcquireHandler(p2, enableResponseCompression: false);
            // Touch p1 so p2 becomes least-recently-used.
            using (cache.AcquireHandler(p1, enableResponseCompression: false)) { }
            h1.Dispose();

            // Adding p3 must evict p2 (LRU); p2 is still leased by h2 so not disposed yet.
            using HttpMessageHandler h3 = cache.AcquireHandler(p3, enableResponseCompression: false);
            Assert.Equal(2, cache.EntryCount);
            Assert.Equal(0, created[0].DisposedCount);
            Assert.Equal(0, created[1].DisposedCount);

            // Releasing h2 now disposes evicted entry p2 immediately.
            h2.Dispose();
            Assert.Equal(1, created[1].DisposedCount);
            Assert.Equal(0, created[0].DisposedCount);
            Assert.Equal(0, created[2].DisposedCount);
        }

        [Fact]
        public void DefaultTransportHandler_DisablesCookiesAndAutomaticDecompression()
        {
            PooledHttpHandlerCache cache = new PooledHttpHandlerCache();
            using HttpMessageHandler lease = cache.AcquireHandler(new Dictionary<string, string>(), enableResponseCompression: false);
            HttpMessageHandler underlying = UnwrapUnderlyingHandler(lease);

#if NET8_0_OR_GREATER
            SocketsHttpHandler socketsHandler = Assert.IsType<SocketsHttpHandler>(underlying);
            Assert.False(socketsHandler.UseCookies);
            Assert.Equal(DecompressionMethods.None, socketsHandler.AutomaticDecompression);
            Assert.Equal(PooledHttpHandlerCache.DefaultConnectionLifetime, socketsHandler.PooledConnectionLifetime);
            Assert.False(socketsHandler.UseProxy);
#else
            HttpClientHandler clientHandler = Assert.IsType<HttpClientHandler>(underlying);
            Assert.False(clientHandler.UseCookies);
            Assert.Equal(DecompressionMethods.None, clientHandler.AutomaticDecompression);
            Assert.False(clientHandler.UseProxy);
#endif
        }

        [Fact]
        public void AcquireHandler_InvalidTlsOrProxyProperties_ThrowsBeforeCaching()
        {
            int factoryCalls = 0;
            PooledHttpHandlerCache cache = new PooledHttpHandlerCache(
                handlerFactory: (_, _, _) =>
                {
                    Interlocked.Increment(ref factoryCalls);
                    return new TrackingHandler();
                });

            Dictionary<string, string> badCert = new Dictionary<string, string>
            {
                [HttpTlsOptions.TrustedCertificatePath] = "/nonexistent/path/ca.pem",
            };
            Assert.Throws<FileNotFoundException>(() => cache.AcquireHandler(badCert));

            Dictionary<string, string> badProxy = new Dictionary<string, string>
            {
                [HttpProxyOptions.UseProxy] = "true",
            };
            Assert.Throws<ArgumentException>(() => cache.AcquireHandler(badProxy));

            Assert.Equal(0, factoryCalls);
            Assert.Equal(0, cache.EntryCount);
        }

        [Fact]
        public void CreateHandlersWithTokenProvider_NonOAuth_DisposesUnusedBaseAuthHandler()
        {
            TrackingHandler baseHandler = new TrackingHandler();
            TrackingHandler baseAuthHandler = new TrackingHandler();

            HttpHandlerFactory.HandlerConfig config = new HttpHandlerFactory.HandlerConfig
            {
                BaseHandler = baseHandler,
                BaseAuthHandler = baseAuthHandler,
                Properties = new Dictionary<string, string>
                {
                    [SparkParameters.Token] = "pat-token",
                },
                Host = "test.databricks.com",
                ActivityTracer = new DummyTracer(),
                TracePropagationEnabled = true,
                TemporarilyUnavailableRetry = true,
                TemporarilyUnavailableRetryTimeout = 30,
                RateLimitRetry = true,
                RateLimitRetryTimeout = 30,
                TransportErrorRetry = true,
                TimeoutMinutes = 1,
                AddThriftErrorHandler = false,
            };

            HttpHandlerFactory.HandlerCreationResult result = HttpHandlerFactory.CreateHandlersWithTokenProvider(config);
            try
            {
                Assert.Null(result.TokenProvider);
                Assert.Equal(1, baseAuthHandler.DisposedCount);
                Assert.Equal(0, baseHandler.DisposedCount);
            }
            finally
            {
                result.Handler.Dispose();
            }

            Assert.Equal(1, baseHandler.DisposedCount);
        }
    }
}
