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
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using AdbcDrivers.HiveServer2;
using AdbcDrivers.HiveServer2.Spark;
using Microsoft.Extensions.Caching.Memory;

namespace AdbcDrivers.Databricks
{
    /// <summary>
    /// Singleton that manages feature flag cache per host using IMemoryCache.
    /// Prevents rate limiting by caching feature flag responses with TTL-based expiration.
    /// </summary>
    /// <remarks>
    /// <para>
    /// This class implements a per-host caching pattern:
    /// - Feature flags are cached by host to prevent rate limiting
    /// - TTL-based expiration using server's ttl_seconds
    /// - Background refresh task runs based on TTL within each FeatureFlagContext
    /// - Automatic cleanup via IMemoryCache eviction
    /// - Thread-safe using IMemoryCache and SemaphoreSlim for async locking
    /// - The first call to get feature flags is blocking (waits for initial fetch to complete)
    /// </para>
    /// <para>
    /// Note: This singleton is designed to live for the lifetime of the application.
    /// Individual FeatureFlagContext instances are disposed when evicted from the cache.
    /// </para>
    /// <para>
    /// JDBC Reference: DatabricksDriverFeatureFlagsContextFactory.java
    /// </para>
    /// </remarks>
    internal class FeatureFlagCache : IDisposable
    {
        private static readonly FeatureFlagCache s_instance = new FeatureFlagCache();

        /// <summary>
        /// Activity source for feature flag tracing.
        /// </summary>
        private static readonly ActivitySource s_activitySource = new ActivitySource("AdbcDrivers.Databricks.FeatureFlagCache");

        /// <summary>
        /// Default cache TTL (15 minutes) for sliding expiration.
        /// </summary>
        public static readonly TimeSpan DefaultCacheTtl = TimeSpan.FromMinutes(15);

        private readonly IMemoryCache _cache;

        /// <summary>
        /// Per-host locks that serialize context creation for a single host (preventing duplicate
        /// fetches) without serializing across hosts. Keyed by the same cache key as the entries in
        /// <see cref="_cache"/>. A single shared lock would make concurrent first-time connects to
        /// different cold hosts queue behind one another, inflating worst-case connect latency to
        /// roughly N × the fetch timeout.
        /// </summary>
        private readonly ConcurrentDictionary<string, SemaphoreSlim> _createLocks = new ConcurrentDictionary<string, SemaphoreSlim>();

        private bool _disposed;

        /// <summary>
        /// Gets the singleton instance of the FeatureFlagCache.
        /// </summary>
        public static FeatureFlagCache GetInstance() => s_instance;

        /// <summary>
        /// Creates a new FeatureFlagCache with default MemoryCache.
        /// </summary>
        internal FeatureFlagCache() : this(new MemoryCache(new MemoryCacheOptions()))
        {
        }

        /// <summary>
        /// Creates a new FeatureFlagCache with custom IMemoryCache (for testing).
        /// </summary>
        /// <param name="cache">The memory cache to use.</param>
        internal FeatureFlagCache(IMemoryCache cache)
        {
            _cache = cache ?? throw new ArgumentNullException(nameof(cache));
        }

        /// <summary>
        /// Gets or creates a feature flag context for the host asynchronously.
        /// HttpClient is only created on cache miss (lazy creation for performance).
        /// </summary>
        /// <param name="host">The host (Databricks workspace URL) to get or create a context for.</param>
        /// <param name="properties">Connection properties for creating HttpClient on cache miss.</param>
        /// <param name="driverVersion">The driver version for the API endpoint.</param>
        /// <param name="endpointFormat">Optional custom endpoint format. If null, uses the default endpoint.</param>
        /// <param name="cacheTtl">Optional cache TTL for sliding expiration. If null, uses DefaultCacheTtl.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The feature flag context for the host.</returns>
        /// <exception cref="ArgumentException">Thrown when host is null or whitespace.</exception>
        private async Task<FeatureFlagContext> GetOrCreateContextAsync(
            string host,
            IReadOnlyDictionary<string, string> properties,
            string driverVersion,
            string? endpointFormat = null,
            TimeSpan? cacheTtl = null,
            CancellationToken cancellationToken = default)
        {
            if (string.IsNullOrWhiteSpace(host))
            {
                throw new ArgumentException("Host cannot be null or whitespace.", nameof(host));
            }

            var cacheKey = GetCacheKey(host);
            var effectiveCacheTtl = cacheTtl ?? DefaultCacheTtl;

            // Try to get existing context (fast path - no HttpClient created)
            if (_cache.TryGetValue(cacheKey, out FeatureFlagContext? context) && context != null)
            {
                Activity.Current?.AddEvent(new ActivityEvent("feature_flags.cache_hit",
                    tags: new ActivityTagsCollection { { "host", host } }));

                return context;
            }

            // Cache miss - create new context under a PER-HOST lock. This dedups concurrent
            // first-time creations for the same host (only one fetch) without serializing
            // creations for different hosts behind a single process-wide lock.
            var createLock = _createLocks.GetOrAdd(cacheKey, _ => new SemaphoreSlim(1, 1));
            await createLock.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                // Double-check after acquiring lock
                if (_cache.TryGetValue(cacheKey, out context) && context != null)
                {
                    return context;
                }

                // Create the context (network fetch) only on cache miss. Extracted into a virtual
                // method so tests can override the fetch without any test-only branching here.
                context = await CreateContextAsync(
                    host,
                    properties,
                    driverVersion,
                    endpointFormat,
                    cancellationToken).ConfigureAwait(false);

                // Choose cache expiration based on the fetch outcome:
                // - Healthy: sliding TTL so active use keeps flags warm.
                // - Failed: short fixed ABSOLUTE negative TTL so a slow/erroring
                //   connector-service is retried soon via recreation instead of on every
                //   connection, and a transient failure is not pinned for the full positive TTL.
                MemoryCacheEntryOptions cacheOptions;
                if (context.LastFetchStatus == FeatureFlagFetchStatus.Failed)
                {
                    cacheOptions = new MemoryCacheEntryOptions()
                        .SetAbsoluteExpiration(FeatureFlagContext.DefaultNegativeTtl)
                        .RegisterPostEvictionCallback(OnCacheEntryEvicted);
                }
                else
                {
                    cacheOptions = new MemoryCacheEntryOptions()
                        .SetSlidingExpiration(effectiveCacheTtl)
                        .RegisterPostEvictionCallback(OnCacheEntryEvicted);
                }

                _cache.Set(cacheKey, context, cacheOptions);

                Activity.Current?.AddEvent(new ActivityEvent("feature_flags.context_created",
                    tags: new ActivityTagsCollection
                    {
                        { "host", host },
                        { "cache_ttl_seconds", effectiveCacheTtl.TotalSeconds }
                    }));

                return context;
            }
            finally
            {
                createLock.Release();
            }
        }

        /// <summary>
        /// Creates a feature flag context on cache miss. The default (production) implementation
        /// builds an HttpClient and fetches feature flags from the connector service, waiting for
        /// the initial fetch to complete. Overridden in tests to supply a context without network
        /// I/O, keeping the fetch seam out of the production code path.
        /// </summary>
        /// <param name="host">The host to create a context for.</param>
        /// <param name="properties">Connection properties used to build the HttpClient.</param>
        /// <param name="driverVersion">The driver version for the API endpoint.</param>
        /// <param name="endpointFormat">Optional custom endpoint format. If null, uses the default endpoint.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The newly created feature flag context.</returns>
        internal virtual async Task<FeatureFlagContext> CreateContextAsync(
            string host,
            IReadOnlyDictionary<string, string> properties,
            string driverVersion,
            string? endpointFormat,
            CancellationToken cancellationToken)
        {
            // Create HttpClient only on cache miss (lazy creation). The context owns it from here:
            // its background refresh keeps using it until the context is disposed.
            HttpClient httpClient = CreateHttpClient(properties, host, driverVersion);
            try
            {
                // Create context asynchronously - this waits for initial fetch to complete
                return await FeatureFlagContext.CreateAsync(
                    host,
                    httpClient,
                    driverVersion,
                    endpointFormat,
                    cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                httpClient.Dispose();
                throw;
            }
        }

        internal virtual HttpClient CreateHttpClient(IReadOnlyDictionary<string, string> properties, string host, string driverVersion)
            => Http.HttpClientFactory.CreateFeatureFlagHttpClient(properties, host, driverVersion);

        /// <summary>
        /// Callback invoked when a cache entry is evicted.
        /// Disposes the context to clean up resources (stops background refresh task) and drops the
        /// host's per-host create lock so <see cref="_createLocks"/> does not grow unbounded over
        /// the process lifetime as connections are made to many distinct hosts.
        /// </summary>
        private void OnCacheEntryEvicted(object key, object? value, EvictionReason reason, object? state)
        {
            // Drop the per-host create lock for this evicted entry. We only remove it from the map
            // (and let the GC reclaim it) rather than disposing it: a concurrent GetOrCreateContextAsync
            // for the same host may already hold this semaphore, and disposing it out from under that
            // caller would throw ObjectDisposedException on WaitAsync/Release. A SemaphoreSlim that has
            // never had its AvailableWaitHandle accessed (as here) holds no OS handle, so dropping the
            // reference leaks nothing. If a create is racing this eviction it may briefly create a
            // fresh lock for the same key; that only weakens dedup for one window, never correctness.
            if (key is string cacheKey)
            {
                _createLocks.TryRemove(cacheKey, out _);
            }

            if (value is FeatureFlagContext context)
            {
                context.Dispose();

                Activity.Current?.AddEvent(new ActivityEvent("feature_flags.context_evicted",
                    tags: new ActivityTagsCollection
                    {
                        { "host", context.Host },
                        { "reason", reason.ToString() }
                    }));
            }
        }

        /// <summary>
        /// Gets the cache key for a host.
        /// </summary>
        private static string GetCacheKey(string host)
        {
            return $"feature_flags:{host.ToLowerInvariant()}";
        }

        /// <summary>
        /// Gets the number of hosts currently cached.
        /// Note: IMemoryCache doesn't expose count directly, so this returns -1 if not available.
        /// </summary>
        internal int CachedHostCount
        {
            get
            {
                if (_cache is MemoryCache memoryCache)
                {
                    return memoryCache.Count;
                }
                return -1;
            }
        }

        /// <summary>
        /// Checks if a context exists for the specified host.
        /// </summary>
        /// <param name="host">The host to check.</param>
        /// <returns>True if a context exists, false otherwise.</returns>
        internal bool HasContext(string host)
        {
            if (string.IsNullOrWhiteSpace(host))
            {
                return false;
            }

            return _cache.TryGetValue(GetCacheKey(host), out _);
        }

        /// <summary>
        /// Gets the context for the specified host, if it exists.
        /// Does not create a new context.
        /// </summary>
        /// <param name="host">The host to get the context for.</param>
        /// <param name="context">The context if found, null otherwise.</param>
        /// <returns>True if the context was found, false otherwise.</returns>
        internal bool TryGetContext(string host, out FeatureFlagContext? context)
        {
            context = null;

            if (string.IsNullOrWhiteSpace(host))
            {
                return false;
            }

            return _cache.TryGetValue(GetCacheKey(host), out context);
        }

        /// <summary>
        /// Removes a context from the cache.
        /// </summary>
        /// <param name="host">The host to remove.</param>
        internal void RemoveContext(string host)
        {
            if (!string.IsNullOrWhiteSpace(host))
            {
                _cache.Remove(GetCacheKey(host));
            }
        }

        /// <summary>
        /// Clears all cached contexts.
        /// This is primarily for testing purposes.
        /// </summary>
        internal void Clear()
        {
            if (_cache is MemoryCache memoryCache)
            {
                memoryCache.Compact(1.0); // Remove all entries
            }
        }

        /// <summary>
        /// Disposes the cache and all cached contexts.
        /// </summary>
        public void Dispose()
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;

            foreach (var kvp in _createLocks)
            {
                kvp.Value.Dispose();
            }
            _createLocks.Clear();

            if (_cache is IDisposable disposableCache)
            {
                disposableCache.Dispose();
            }
        }

        /// <summary>
        /// Merges feature flags from server into properties asynchronously.
        /// Feature flags (remote properties) have lower priority than user-specified properties (local properties).
        /// Priority: Local Properties > Remote Properties (Feature Flags) > Driver Defaults
        /// </summary>
        /// <param name="localProperties">Local properties from user configuration and environment.</param>
        /// <param name="assemblyVersion">The driver version for the API endpoint.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>Properties with remote feature flags merged in (local properties take precedence).</returns>
        public async Task<IReadOnlyDictionary<string, string>> MergePropertiesWithFeatureFlagsAsync(
            IReadOnlyDictionary<string, string> localProperties,
            string assemblyVersion,
            CancellationToken cancellationToken = default)
        {
            using var activity = s_activitySource.StartActivity("MergePropertiesWithFeatureFlags");

            try
            {
                // Check if feature flag cache is enabled (default: true).
                if (!IsCacheEnabled(localProperties))
                {
                    activity?.AddEvent(new ActivityEvent("feature_flags.skipped",
                        tags: new ActivityTagsCollection { { "reason", "disabled_by_config" } }));
                    return localProperties;
                }

                // Extract host from local properties
                var host = TryGetHost(localProperties);
                if (string.IsNullOrEmpty(host))
                {
                    activity?.AddEvent(new ActivityEvent("feature_flags.skipped",
                        tags: new ActivityTagsCollection { { "reason", "no_host" } }));
                    return localProperties;
                }

                activity?.SetTag("feature_flags.host", host);

                // Extract cache TTL from properties (if configured)
                TimeSpan? cacheTtl = null;
                if (localProperties.TryGetValue(DatabricksParameters.FeatureFlagCacheTtlSeconds, out string? cacheTtlSecondsStr) &&
                    int.TryParse(cacheTtlSecondsStr, out int cacheTtlSeconds) &&
                    cacheTtlSeconds > 0)
                {
                    cacheTtl = TimeSpan.FromSeconds(cacheTtlSeconds);
                }

                // Get or create feature flag context asynchronously
                // HttpClient is only created on cache miss (lazy creation for performance)
                var context = await GetOrCreateContextAsync(
                    host,
                    localProperties,
                    assemblyVersion,
                    cacheTtl: cacheTtl,
                    cancellationToken: cancellationToken).ConfigureAwait(false);

                // Get all flags from cache (remote properties)
                var remoteProperties = context.GetAllFlags();

                if (remoteProperties.Count == 0)
                {
                    activity?.AddEvent(new ActivityEvent("feature_flags.skipped",
                        tags: new ActivityTagsCollection { { "reason", "no_flags_returned" } }));
                    return localProperties;
                }

                activity?.SetTag("feature_flags.count", remoteProperties.Count);
                activity?.AddEvent(new ActivityEvent("feature_flags.merging",
                    tags: new ActivityTagsCollection { { "flags_count", remoteProperties.Count } }));

                // Merge: remote properties (feature flags) as base, local properties override
                // This ensures local properties take precedence over remote flags
                return MergeProperties(remoteProperties, localProperties);
            }
            catch (Exception ex)
            {
                // Feature flag failures should never break the connection
                activity?.SetStatus(ActivityStatusCode.Error, ex.Message);
                activity?.AddEvent(new ActivityEvent("feature_flags.error",
                    tags: new ActivityTagsCollection
                    {
                        { "error.type", ex.GetType().Name },
                        { "error.message", ex.Message }
                    }));
                return localProperties;
            }
        }

        /// <summary>
        /// Synchronous wrapper for MergePropertiesWithFeatureFlagsAsync.
        /// Used for backward compatibility with synchronous callers.
        /// </summary>
        public IReadOnlyDictionary<string, string> MergePropertiesWithFeatureFlags(
            IReadOnlyDictionary<string, string> localProperties,
            string assemblyVersion)
        {
            return MergePropertiesWithFeatureFlagsAsync(localProperties, assemblyVersion)
                .ConfigureAwait(false)
                .GetAwaiter()
                .GetResult();
        }

        /// <summary>
        /// Whether the feature-flag cache is enabled for the given properties. Enabled by default;
        /// only an explicit, parseable <c>"false"</c> for
        /// <see cref="DatabricksParameters.FeatureFlagCacheEnabled"/> disables it. An absent or
        /// unparsable value keeps the default (enabled).
        /// </summary>
        private static bool IsCacheEnabled(IReadOnlyDictionary<string, string> localProperties)
        {
            bool enabled = true;
            if (localProperties.TryGetValue(DatabricksParameters.FeatureFlagCacheEnabled, out string? enabledStr) &&
                bool.TryParse(enabledStr, out bool parsedEnabled))
            {
                enabled = parsedEnabled;
            }

            return enabled;
        }

        /// <summary>
        /// Tries to extract the host from properties without throwing.
        /// Handles cases where user puts protocol in host (e.g., "https://myhost.databricks.com").
        /// </summary>
        /// <param name="properties">Connection properties.</param>
        /// <returns>The host (without protocol), or null if not found.</returns>
        internal static string? TryGetHost(IReadOnlyDictionary<string, string> properties)
        {
            if (properties.TryGetValue(SparkParameters.HostName, out string? host) && !string.IsNullOrEmpty(host))
            {
                // Handle case where user puts protocol in host
                return StripProtocol(host);
            }

            if (properties.TryGetValue(Apache.Arrow.Adbc.AdbcOptions.Uri, out string? uri) && !string.IsNullOrEmpty(uri))
            {
                if (Uri.TryCreate(uri, UriKind.Absolute, out Uri? parsedUri))
                {
                    return parsedUri.Host;
                }
            }

            return null;
        }

        /// <summary>
        /// Strips protocol prefix from a host string if present.
        /// </summary>
        /// <param name="host">The host string that may contain a protocol.</param>
        /// <returns>The host without protocol prefix.</returns>
        private static string StripProtocol(string host)
        {
            // Try to parse as URI first to handle full URLs
            if (Uri.TryCreate(host, UriKind.Absolute, out Uri? parsedUri) &&
                (parsedUri.Scheme == Uri.UriSchemeHttp || parsedUri.Scheme == Uri.UriSchemeHttps))
            {
                return parsedUri.Host;
            }

            // Fallback: strip common protocol prefixes manually
            if (host.StartsWith("https://", StringComparison.OrdinalIgnoreCase))
            {
                return host.Substring(8);
            }
            if (host.StartsWith("http://", StringComparison.OrdinalIgnoreCase))
            {
                return host.Substring(7);
            }

            return host;
        }

        /// <summary>
        /// Merges two property dictionaries. Additional properties override base properties.
        /// </summary>
        /// <param name="baseProperties">Base properties (lower priority).</param>
        /// <param name="additionalProperties">Additional properties (higher priority).</param>
        /// <returns>Merged properties.</returns>
        private static IReadOnlyDictionary<string, string> MergeProperties(
            IReadOnlyDictionary<string, string> baseProperties,
            IReadOnlyDictionary<string, string> additionalProperties)
        {
            var merged = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

            // Add base properties first
            foreach (var kvp in baseProperties)
            {
                merged[kvp.Key] = kvp.Value;
            }

            // Additional properties override base properties
            foreach (var kvp in additionalProperties)
            {
                merged[kvp.Key] = kvp.Value;
            }

            return merged;
        }
    }
}
