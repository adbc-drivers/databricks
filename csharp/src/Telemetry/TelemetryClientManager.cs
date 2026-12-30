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

using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace AdbcDrivers.Databricks.Telemetry
{
    /// <summary>
    /// Singleton factory that manages one telemetry client per host.
    /// Prevents rate limiting by sharing clients across concurrent connections to the same host.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Large customers (e.g., Celonis) open many parallel connections to the same host.
    /// Without per-host client sharing, each connection would create its own telemetry client,
    /// resulting in multiple concurrent flush operations that could trigger rate limiting.
    /// </para>
    /// <para>
    /// This manager maintains a single ITelemetryClient per host, shared across all connections
    /// to that host. Reference counting ensures proper cleanup: the client is only closed and
    /// removed when the last connection to that host is closed.
    /// </para>
    /// <para>
    /// Thread Safety: All methods are thread-safe and can be called concurrently from multiple
    /// connections. Uses a lock to ensure atomicity of reference count operations.
    /// </para>
    /// </remarks>
    internal sealed class TelemetryClientManager
    {
        private static readonly TelemetryClientManager s_instance = new TelemetryClientManager();

        private readonly Dictionary<string, TelemetryClientHolder> _clients = new Dictionary<string, TelemetryClientHolder>();
        private readonly object _lock = new object();

        private static readonly AsyncLocal<ITelemetryExporter?> s_exporterOverride = new AsyncLocal<ITelemetryExporter?>();

        /// <summary>
        /// Optional exporter override for testing. Uses AsyncLocal so the override is scoped
        /// to the current async context and does not leak to concurrent test classes.
        /// Must be set before connections are opened and cleared after tests complete.
        /// </summary>
        internal static ITelemetryExporter? ExporterOverride
        {
            get => s_exporterOverride.Value;
            set => s_exporterOverride.Value = value;
        }

        /// <summary>
        /// Internal constructor. Public API uses GetInstance() for the singleton.
        /// Internal visibility allows creating non-singleton instances for testing.
        /// </summary>
        internal TelemetryClientManager()
        {
        }

        /// <summary>
        /// Gets the singleton instance of TelemetryClientManager.
        /// </summary>
        /// <returns>The singleton TelemetryClientManager instance.</returns>
        public static TelemetryClientManager GetInstance() => s_instance;

        /// <summary>
        /// Gets or creates a telemetry client for the specified host.
        /// Increments the reference count if the client already exists.
        /// </summary>
        /// <param name="host">The host identifier (e.g., "databricks-workspace.cloud.databricks.com").</param>
        /// <param name="httpClient">HTTP client whose ownership is transferred here. Disposed if unused or initialization fails.</param>
        /// <param name="isAuthenticated">Whether the connection is authenticated (determines telemetry endpoint).</param>
        /// <param name="config">Telemetry configuration for the client.</param>
        /// <returns>The telemetry client for the specified host.</returns>
        /// <remarks>
        /// <para>
        /// Thread Safety: This method is thread-safe. Uses a lock to ensure atomicity of
        /// the lookup-or-create and reference count increment operations, preventing race
        /// conditions with concurrent ReleaseClientAsync calls.
        /// </para>
        /// <para>
        /// Reference Counting: The first call creates a client with RefCount=1. Subsequent calls
        /// for the same host return the existing client and increment the reference count.
        /// </para>
        /// <para>
        /// A new client adopts httpClient; an existing client retains its original transport.
        /// The unused httpClient is disposed before returning the existing client.
        /// </para>
        /// </remarks>
        public ITelemetryClient GetOrCreateClient(
            string host,
            System.Net.Http.HttpClient httpClient,
            bool isAuthenticated,
            TelemetryConfiguration config)
        {
            if (httpClient == null)
            {
                throw new System.ArgumentNullException(nameof(httpClient));
            }

            try
            {
                if (string.IsNullOrWhiteSpace(host))
                {
                    throw new System.ArgumentException("Host cannot be null or whitespace.", nameof(host));
                }
                if (config == null)
                {
                    throw new System.ArgumentNullException(nameof(config));
                }

                // Override clients are independent of the host's shared client.
                if (ExporterOverride != null)
                {
                    return new TelemetryClient(host, httpClient, isAuthenticated, config, ExporterOverride);
                }

                lock (_lock)
                {
                    if (_clients.TryGetValue(host, out TelemetryClientHolder? existing))
                    {
                        httpClient.Dispose();
                        existing.AddRef();
                        return existing.Client;
                    }

                    TelemetryClientHolder holder = new TelemetryClientHolder(new TelemetryClient(host, httpClient, isAuthenticated, config));
                    _clients[host] = holder;
                    return holder.Client;
                }
            }
            catch
            {
                httpClient.Dispose();
                throw;
            }
        }

        /// <summary>
        /// Decrements the reference count for the specified host's telemetry client.
        /// Closes and removes the client when the reference count reaches zero.
        /// </summary>
        /// <param name="host">The host identifier.</param>
        /// <param name="client">The client held by the releasing connection.</param>
        /// <returns>A task that completes when the operation finishes.</returns>
        /// <remarks>
        /// <para>
        /// Thread Safety: This method is thread-safe. Uses a lock to ensure atomicity of
        /// the decrement and conditional removal, preventing race conditions with concurrent
        /// GetOrCreateClient calls.
        /// </para>
        /// <para>
        /// Cleanup: When the reference count reaches zero (last connection closes), the client
        /// is removed from the dictionary and CloseAsync() is called outside the lock to flush
        /// any pending telemetry events and dispose resources.
        /// </para>
        /// <para>
        /// An unregistered client is closed directly without changing a shared client's reference count.
        /// </para>
        /// </remarks>
        public async Task ReleaseClientAsync(string host, ITelemetryClient client)
        {
            bool removedSharedClient = false;
            lock (_lock)
            {
                if (_clients.TryGetValue(host, out TelemetryClientHolder? holder) &&
                    ReferenceEquals(holder.Client, client))
                {
                    if (holder.Release() > 0)
                    {
                        return;
                    }
                    _clients.Remove(host);
                    removedSharedClient = true;
                }
            }

            await client.CloseAsync().ConfigureAwait(false);
            if (removedSharedClient)
            {
                // A client registered during the drain shares this host's breaker.
                lock (_lock)
                {
                    if (!_clients.ContainsKey(host))
                    {
                        CircuitBreakerManager.GetInstance().RemoveCircuitBreaker(host);
                    }
                }
            }
        }
    }
}
