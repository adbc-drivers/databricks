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
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Net;
using System.Net.Http;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AdbcDrivers.HiveServer2.Hive2;

namespace AdbcDrivers.Databricks.Http
{
    /// <summary>
    /// Bounded, process-wide cache of shared HTTP transport handlers keyed by TLS and proxy
    /// configuration. Sharing the underlying socket pool across feature-flag fetches, SEA and
    /// Thrift connections, and telemetry exports avoids redundant TCP/TLS handshakes to the same
    /// Databricks workspace host.
    /// </summary>
    internal sealed class PooledHttpHandlerCache
    {
        internal const int DefaultMaxEntries = 64;
        internal static readonly TimeSpan DefaultConnectionLifetime = TimeSpan.FromMinutes(2);

        private static readonly PooledHttpHandlerCache s_shared = new PooledHttpHandlerCache();

        private readonly ConcurrentDictionary<TransportPoolKey, PooledEntry> _entries =
            new ConcurrentDictionary<TransportPoolKey, PooledEntry>();
        private readonly object _lock = new object();
        private readonly int _maxEntries;
        private readonly TimeSpan _entryLifetime;
        private readonly Func<TransportPoolKey, TlsProperties, HiveServer2ProxyConfigurator, HttpMessageHandler> _handlerFactory;
        private readonly Func<long> _timestampProvider;

        public static PooledHttpHandlerCache Shared => s_shared;

        internal int EntryCount => _entries.Count;

        internal PooledHttpHandlerCache(
            int maxEntries = DefaultMaxEntries,
            TimeSpan? entryLifetime = null,
            Func<TransportPoolKey, TlsProperties, HiveServer2ProxyConfigurator, HttpMessageHandler>? handlerFactory = null,
            Func<long>? timestampProvider = null)
        {
            if (maxEntries <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(maxEntries), "Max entries must be positive.");
            }

            _maxEntries = maxEntries;
#if NET8_0_OR_GREATER
            // SocketsHttpHandler rotates connections natively via PooledConnectionLifetime, so the
            // cache entry itself does not need periodic handler churn unless overridden in tests.
            _entryLifetime = entryLifetime ?? Timeout.InfiniteTimeSpan;
#else
            _entryLifetime = entryLifetime ?? DefaultConnectionLifetime;
#endif
            _handlerFactory = handlerFactory ?? CreateDefaultTransportHandler;
            _timestampProvider = timestampProvider ?? Stopwatch.GetTimestamp;
        }

        /// <summary>
        /// Acquires a leased <see cref="HttpMessageHandler"/> backed by a pooled transport for the
        /// given TLS and proxy properties. Disposing the returned handler releases the lease without
        /// closing the shared socket pool.
        /// </summary>
        public HttpMessageHandler AcquireHandler(
            IReadOnlyDictionary<string, string> properties,
            bool enableResponseCompression = true)
        {
            // Validate TLS and proxy properties before touching the cache so invalid settings fail
            // identically to unpooled creation and no disk I/O happens under _lock.
            TlsProperties tlsOptions = HiveServer2TlsImpl.GetHttpTlsOptions(properties);
            HiveServer2ProxyConfigurator proxyConfigurator = HiveServer2ProxyConfigurator.FromProperties(properties);
            TransportPoolKey key = TransportPoolKey.Create(tlsOptions, properties);

            PooledHandlerLease lease = AcquireLease(key, tlsOptions, proxyConfigurator);
            return enableResponseCompression
                ? new DecompressionDelegatingHandler(lease)
                : (HttpMessageHandler)lease;
        }

        private PooledHandlerLease AcquireLease(
            TransportPoolKey key,
            TlsProperties tlsOptions,
            HiveServer2ProxyConfigurator proxyConfigurator)
        {
            long now = _timestampProvider();

            // Lock-free fast path for cache hits.
            if (_entries.TryGetValue(key, out PooledEntry? existing) && !IsExpired(existing, now))
            {
                existing.Touch(now);
                PooledHandlerLease? fastLease = existing.TryAcquireLease();
                if (fastLease != null)
                {
                    return fastLease;
                }
            }

            PooledEntry? retiredExisting = null;
            PooledEntry? evictedEntry = null;
            PooledHandlerLease? lease = null;

            lock (_lock)
            {
                now = _timestampProvider();

                if (_entries.TryGetValue(key, out PooledEntry? current) && !IsExpired(current, now))
                {
                    current.Touch(now);
                    lease = current.TryAcquireLease();
                    if (lease != null)
                    {
                        return lease;
                    }
                }
                else if (current != null)
                {
                    retiredExisting = current;
                }

                HttpMessageHandler innerHandler = _handlerFactory(key, tlsOptions, proxyConfigurator);
                if (retiredExisting == null && _entries.Count >= _maxEntries)
                {
                    evictedEntry = EvictLeastRecentlyUsedLocked();
                }

                PooledEntry newEntry = new PooledEntry(innerHandler, now);
                lease = newEntry.TryAcquireLease()!;
                _entries[key] = newEntry;
            }

            // Retire replaced/evicted entries outside _lock so handler disposal never runs under the lock.
            retiredExisting?.Retire();
            evictedEntry?.Retire();

            return lease;
        }

        private PooledEntry? EvictLeastRecentlyUsedLocked()
        {
            bool found = false;
            TransportPoolKey oldestKey = default;
            long oldestTimestamp = long.MaxValue;

            foreach (KeyValuePair<TransportPoolKey, PooledEntry> kvp in _entries)
            {
                long lastUsed = kvp.Value.LastUsedTimestamp;
                if (!found || lastUsed < oldestTimestamp)
                {
                    found = true;
                    oldestKey = kvp.Key;
                    oldestTimestamp = lastUsed;
                }
            }

            if (found && _entries.TryRemove(oldestKey, out PooledEntry? removed))
            {
                return removed;
            }

            return null;
        }

        private bool IsExpired(PooledEntry entry, long nowTimestamp)
        {
            if (_entryLifetime == Timeout.InfiniteTimeSpan)
            {
                return false;
            }

            double elapsedSeconds = (nowTimestamp - entry.CreatedTimestamp) / (double)Stopwatch.Frequency;
            return elapsedSeconds >= _entryLifetime.TotalSeconds;
        }

        /// <summary>
        /// Clears and retires all cached entries. Primarily intended for testing.
        /// </summary>
        internal void Clear()
        {
            List<PooledEntry> retired = new List<PooledEntry>();
            lock (_lock)
            {
                foreach (KeyValuePair<TransportPoolKey, PooledEntry> kvp in _entries)
                {
                    retired.Add(kvp.Value);
                }
                _entries.Clear();
            }

            foreach (PooledEntry entry in retired)
            {
                entry.Retire();
            }
        }

        private static HttpMessageHandler CreateDefaultTransportHandler(
            TransportPoolKey key,
            TlsProperties tlsOptions,
            HiveServer2ProxyConfigurator proxyConfigurator)
        {
#if NET8_0_OR_GREATER
            SocketsHttpHandler handler = new SocketsHttpHandler
            {
                PooledConnectionLifetime = DefaultConnectionLifetime,
                PooledConnectionIdleTimeout = DefaultConnectionLifetime,
                AutomaticDecompression = DecompressionMethods.None,
                UseCookies = false,
            };

            if (tlsOptions.IsTlsEnabled)
            {
                handler.SslOptions.RemoteCertificateValidationCallback =
                    (_, cert, _, errors) => HiveServer2TlsImpl.ValidateCertificate(cert, errors, tlsOptions);
            }

            if (key.UseProxy)
            {
                // Reuse HiveServer2ProxyConfigurator's exact WebProxy and BypassList construction
                // once per distinct proxy configuration so proxy semantics stay identical.
                using HttpClientHandler temp = new HttpClientHandler();
                proxyConfigurator.ConfigureProxy(temp);
                handler.UseProxy = temp.UseProxy;
                handler.Proxy = temp.Proxy;
            }
            else
            {
                handler.UseProxy = false;
            }

            return handler;
#else
            HttpClientHandler handler = HiveServer2TlsImpl.NewHttpClientHandler(tlsOptions, proxyConfigurator);
            handler.AutomaticDecompression = DecompressionMethods.None;
            handler.UseCookies = false;
            return handler;
#endif
        }

        internal sealed class PooledEntry
        {
            private readonly HttpMessageHandler _handler;
            private int _refCount;
            private int _retired;
            private long _lastUsedTimestamp;

            public PooledEntry(HttpMessageHandler handler, long createdTimestamp)
            {
                _handler = handler;
                CreatedTimestamp = createdTimestamp;
                _lastUsedTimestamp = createdTimestamp;
                // Starts at 1 for the cache's own ownership reference.
                _refCount = 1;
            }

            public HttpMessageHandler Handler => _handler;
            public long CreatedTimestamp { get; }
            public long LastUsedTimestamp => Volatile.Read(ref _lastUsedTimestamp);

            public void Touch(long timestamp) => Volatile.Write(ref _lastUsedTimestamp, timestamp);

            public PooledHandlerLease? TryAcquireLease()
            {
                while (true)
                {
                    int current = Volatile.Read(ref _refCount);
                    if (current <= 0)
                    {
                        return null;
                    }

                    if (Interlocked.CompareExchange(ref _refCount, current + 1, current) == current)
                    {
                        return new PooledHandlerLease(this);
                    }
                }
            }

            public void Retire()
            {
                if (Interlocked.Exchange(ref _retired, 1) == 0)
                {
                    Release();
                }
            }

            public void Release()
            {
                if (Interlocked.Decrement(ref _refCount) == 0)
                {
                    try
                    {
                        _handler.Dispose();
                    }
                    catch
                    {
                        // Disposal of retired handlers must never throw into callers or finalizers.
                    }
                }
            }
        }

        internal sealed class PooledHandlerLease : DelegatingHandler
        {
            private PooledEntry? _entry;

            public PooledHandlerLease(PooledEntry entry)
                : base(entry.Handler)
            {
                _entry = entry;
            }

            internal HttpMessageHandler PooledInnerHandler => InnerHandler!;

            protected override Task<HttpResponseMessage> SendAsync(
                HttpRequestMessage request,
                CancellationToken cancellationToken)
            {
                if (Volatile.Read(ref _entry) == null)
                {
                    throw new ObjectDisposedException(nameof(PooledHandlerLease));
                }

                return base.SendAsync(request, cancellationToken);
            }

            protected override void Dispose(bool disposing)
            {
                // Intentionally do not call base.Dispose(disposing): the underlying handler is owned
                // by PooledEntry and disposed only when the cache retires it and all leases finish.
                Interlocked.Exchange(ref _entry, null)?.Release();
            }

            ~PooledHandlerLease()
            {
                Dispose(disposing: false);
            }
        }

        internal readonly struct TransportPoolKey : IEquatable<TransportPoolKey>
        {
            public bool IsTlsEnabled { get; }
            public bool DisableServerCertificateValidation { get; }
            public bool AllowHostnameMismatch { get; }
            public bool AllowSelfSigned { get; }
            public X509RevocationMode RevocationMode { get; }
            public string? TrustedCertificatePath { get; }
            public long TrustedCertificateLastWriteTicks { get; }
            public long TrustedCertificateLength { get; }
            public bool UseProxy { get; }
            public string? ProxyHost { get; }
            public int ProxyPort { get; }
            public bool ProxyAuth { get; }
            public string? ProxyUid { get; }
            public string? ProxyPwdHash { get; }
            public string? ProxyIgnoreList { get; }

            private TransportPoolKey(
                bool isTlsEnabled,
                bool disableServerCertificateValidation,
                bool allowHostnameMismatch,
                bool allowSelfSigned,
                X509RevocationMode revocationMode,
                string? trustedCertificatePath,
                long trustedCertificateLastWriteTicks,
                long trustedCertificateLength,
                bool useProxy,
                string? proxyHost,
                int proxyPort,
                bool proxyAuth,
                string? proxyUid,
                string? proxyPwdHash,
                string? proxyIgnoreList)
            {
                IsTlsEnabled = isTlsEnabled;
                DisableServerCertificateValidation = disableServerCertificateValidation;
                AllowHostnameMismatch = allowHostnameMismatch;
                AllowSelfSigned = allowSelfSigned;
                RevocationMode = revocationMode;
                TrustedCertificatePath = trustedCertificatePath;
                TrustedCertificateLastWriteTicks = trustedCertificateLastWriteTicks;
                TrustedCertificateLength = trustedCertificateLength;
                UseProxy = useProxy;
                ProxyHost = proxyHost;
                ProxyPort = proxyPort;
                ProxyAuth = proxyAuth;
                ProxyUid = proxyUid;
                ProxyPwdHash = proxyPwdHash;
                ProxyIgnoreList = proxyIgnoreList;
            }

            public static TransportPoolKey Create(
                TlsProperties tlsOptions,
                IReadOnlyDictionary<string, string> properties)
            {
                long certLastWriteTicks = 0;
                long certLength = 0;
                if (!string.IsNullOrEmpty(tlsOptions.TrustedCertificatePath))
                {
                    FileInfo info = new FileInfo(tlsOptions.TrustedCertificatePath);
                    if (info.Exists)
                    {
                        certLastWriteTicks = info.LastWriteTimeUtc.Ticks;
                        certLength = info.Length;
                    }
                }

                bool useProxy = properties.TryGetValue(HttpProxyOptions.UseProxy, out string? useProxyStr)
                    && bool.TryParse(useProxyStr, out bool useProxyBool)
                    && useProxyBool;

                string? proxyHost = null;
                int proxyPort = 0;
                bool proxyAuth = false;
                string? proxyUid = null;
                string? proxyPwdHash = null;
                string? proxyIgnoreList = null;

                if (useProxy)
                {
                    properties.TryGetValue(HttpProxyOptions.ProxyHost, out proxyHost);
                    if (properties.TryGetValue(HttpProxyOptions.ProxyPort, out string? proxyPortStr))
                    {
                        int.TryParse(proxyPortStr, out proxyPort);
                    }

                    proxyAuth = properties.TryGetValue(HttpProxyOptions.ProxyAuth, out string? proxyAuthStr)
                        && bool.TryParse(proxyAuthStr, out bool proxyAuthBool)
                        && proxyAuthBool;

                    if (proxyAuth)
                    {
                        properties.TryGetValue(HttpProxyOptions.ProxyUID, out proxyUid);
                        if (properties.TryGetValue(HttpProxyOptions.ProxyPWD, out string? proxyPwd)
                            && !string.IsNullOrEmpty(proxyPwd))
                        {
                            proxyPwdHash = ComputeSha256Hex(proxyPwd);
                        }
                    }

                    properties.TryGetValue(HttpProxyOptions.ProxyIgnoreList, out proxyIgnoreList);
                }

                return new TransportPoolKey(
                    tlsOptions.IsTlsEnabled,
                    tlsOptions.DisableServerCertificateValidation,
                    tlsOptions.AllowHostnameMismatch,
                    tlsOptions.AllowSelfSigned,
                    tlsOptions.RevocationMode,
                    tlsOptions.TrustedCertificatePath,
                    certLastWriteTicks,
                    certLength,
                    useProxy,
                    proxyHost,
                    proxyPort,
                    proxyAuth,
                    proxyUid,
                    proxyPwdHash,
                    proxyIgnoreList);
            }

            private static string ComputeSha256Hex(string value)
            {
                using SHA256 sha = SHA256.Create();
                byte[] hash = sha.ComputeHash(Encoding.UTF8.GetBytes(value));
                return BitConverter.ToString(hash);
            }

            public bool Equals(TransportPoolKey other)
            {
                return IsTlsEnabled == other.IsTlsEnabled
                    && DisableServerCertificateValidation == other.DisableServerCertificateValidation
                    && AllowHostnameMismatch == other.AllowHostnameMismatch
                    && AllowSelfSigned == other.AllowSelfSigned
                    && RevocationMode == other.RevocationMode
                    && string.Equals(TrustedCertificatePath, other.TrustedCertificatePath, StringComparison.Ordinal)
                    && TrustedCertificateLastWriteTicks == other.TrustedCertificateLastWriteTicks
                    && TrustedCertificateLength == other.TrustedCertificateLength
                    && UseProxy == other.UseProxy
                    && string.Equals(ProxyHost, other.ProxyHost, StringComparison.Ordinal)
                    && ProxyPort == other.ProxyPort
                    && ProxyAuth == other.ProxyAuth
                    && string.Equals(ProxyUid, other.ProxyUid, StringComparison.Ordinal)
                    && string.Equals(ProxyPwdHash, other.ProxyPwdHash, StringComparison.Ordinal)
                    && string.Equals(ProxyIgnoreList, other.ProxyIgnoreList, StringComparison.Ordinal);
            }

            public override bool Equals(object? obj) => obj is TransportPoolKey other && Equals(other);

            public override int GetHashCode()
            {
                unchecked
                {
                    int hash = 17;
                    hash = hash * 31 + IsTlsEnabled.GetHashCode();
                    hash = hash * 31 + DisableServerCertificateValidation.GetHashCode();
                    hash = hash * 31 + AllowHostnameMismatch.GetHashCode();
                    hash = hash * 31 + AllowSelfSigned.GetHashCode();
                    hash = hash * 31 + RevocationMode.GetHashCode();
                    hash = hash * 31 + (TrustedCertificatePath != null ? StringComparer.Ordinal.GetHashCode(TrustedCertificatePath) : 0);
                    hash = hash * 31 + TrustedCertificateLastWriteTicks.GetHashCode();
                    hash = hash * 31 + TrustedCertificateLength.GetHashCode();
                    hash = hash * 31 + UseProxy.GetHashCode();
                    hash = hash * 31 + (ProxyHost != null ? StringComparer.Ordinal.GetHashCode(ProxyHost) : 0);
                    hash = hash * 31 + ProxyPort.GetHashCode();
                    hash = hash * 31 + ProxyAuth.GetHashCode();
                    hash = hash * 31 + (ProxyUid != null ? StringComparer.Ordinal.GetHashCode(ProxyUid) : 0);
                    hash = hash * 31 + (ProxyPwdHash != null ? StringComparer.Ordinal.GetHashCode(ProxyPwdHash) : 0);
                    hash = hash * 31 + (ProxyIgnoreList != null ? StringComparer.Ordinal.GetHashCode(ProxyIgnoreList) : 0);
                    return hash;
                }
            }
        }
    }
}
