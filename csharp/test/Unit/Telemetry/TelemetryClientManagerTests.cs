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
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using AdbcDrivers.Databricks.Telemetry;
using AdbcDrivers.Databricks.Telemetry.Models;
using Xunit;

namespace AdbcDrivers.Databricks.Tests.Unit.Telemetry
{
    /// <summary>
    /// Tests for TelemetryClientManager class.
    /// </summary>
    public class TelemetryClientManagerTests
    {
        /// <summary>
        /// Mock telemetry client for testing.
        /// </summary>
        private sealed class MockTelemetryClient : ITelemetryClient
        {
            public int EnqueueCount { get; private set; }
            public int FlushCount { get; private set; }
            public int CloseCount { get; private set; }
            public bool IsDisposed { get; private set; }

            public void Enqueue(TelemetryFrontendLog log)
            {
                EnqueueCount++;
            }

            public Task FlushAsync(CancellationToken ct = default)
            {
                FlushCount++;
                return Task.CompletedTask;
            }

            public Task CloseAsync()
            {
                CloseCount++;
                IsDisposed = true;
                return Task.CompletedTask;
            }

            public ValueTask DisposeAsync()
            {
                IsDisposed = true;
                return default;
            }
        }

        /// <summary>
        /// Mock telemetry exporter for testing.
        /// </summary>
        private sealed class MockTelemetryExporter : ITelemetryExporter
        {
            public Task<bool> ExportAsync(IReadOnlyList<TelemetryFrontendLog> logs, CancellationToken ct = default)
            {
                return Task.FromResult(true);
            }
        }

        private sealed class TrackingHttpMessageHandler : HttpMessageHandler
        {
            public ConcurrentQueue<string> Events { get; } = new ConcurrentQueue<string>();
            public TaskCompletionSource<bool> SendStarted { get; } = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            public TaskCompletionSource<bool>? SendGate { get; set; }

            protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
            {
                Events.Enqueue("send");
                SendStarted.TrySetResult(true);
                if (SendGate != null)
                {
                    Task gate = SendGate.Task;
                    if (await Task.WhenAny(gate, Task.Delay(TimeSpan.FromSeconds(10))) != gate)
                    {
                        throw new TimeoutException("Telemetry send gate did not open.");
                    }
                    await gate;
                }
                Events.Enqueue("sent");
                return new HttpResponseMessage(HttpStatusCode.OK);
            }

            protected override void Dispose(bool disposing)
            {
                if (disposing) Events.Enqueue("dispose");
                base.Dispose(disposing);
            }
        }

        private static Dictionary<string, TelemetryClientHolder> GetClients(TelemetryClientManager manager)
        {
            System.Reflection.FieldInfo? clientsField = typeof(TelemetryClientManager)
                .GetField("_clients", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
            Assert.NotNull(clientsField);
            Dictionary<string, TelemetryClientHolder>? clients =
                clientsField.GetValue(manager) as Dictionary<string, TelemetryClientHolder>;
            Assert.NotNull(clients);
            return clients;
        }

        [Fact]
        public void GetInstance_ReturnsSingleton()
        {
            // Act
            TelemetryClientManager instance1 = TelemetryClientManager.GetInstance();
            TelemetryClientManager instance2 = TelemetryClientManager.GetInstance();

            // Assert
            Assert.NotNull(instance1);
            Assert.NotNull(instance2);
            Assert.Same(instance1, instance2);
        }

        [Fact]
        public async Task GetOrCreateClient_NewHost_CreatesClient()
        {
            // Arrange - use test instance to avoid singleton pollution
            TelemetryClientManager manager = new TelemetryClientManager();
            string host = "test-host.databricks.com";
            TelemetryConfiguration config = new TelemetryConfiguration();
            Dictionary<string, TelemetryClientHolder> clients = GetClients(manager);

            // Act
            using HttpClient httpClient = new HttpClient();
            ITelemetryClient client = manager.GetOrCreateClient(
                host,
                httpClient,
                true,
                config);

            try
            {
                // Assert
                Assert.NotNull(client);
                Assert.True(clients.ContainsKey(host));
                Assert.True(clients.TryGetValue(host, out TelemetryClientHolder? holder));
                Assert.NotNull(holder);
                Assert.Equal(1, holder.RefCount);
            }
            finally
            {
                await manager.ReleaseClientAsync(host, client);
            }
        }

        [Fact]
        public async Task GetOrCreateClient_ExistingHost_ReturnsSameClient()
        {
            // Arrange
            TelemetryClientManager manager = new TelemetryClientManager();
            string host = "test-host.databricks.com";
            TelemetryConfiguration config = new TelemetryConfiguration();
            Dictionary<string, TelemetryClientHolder> clients = GetClients(manager);

            // Act
            using HttpClient httpClient = new HttpClient();
            ITelemetryClient client1 = manager.GetOrCreateClient(
                host,
                httpClient,
                true,
                config);
            ITelemetryClient client2 = manager.GetOrCreateClient(
                host,
                new HttpClient(),
                true,
                config);

            try
            {
                // Assert
                Assert.NotNull(client1);
                Assert.NotNull(client2);
                Assert.Same(client1, client2);
                Assert.True(clients.TryGetValue(host, out TelemetryClientHolder? holder));
                Assert.NotNull(holder);
                Assert.Equal(2, holder.RefCount);
            }
            finally
            {
                await manager.ReleaseClientAsync(host, client1);
                await manager.ReleaseClientAsync(host, client2);
            }
        }

        [Fact]
        public async Task GetOrCreateClient_DisposesUnusedAndFailedTransfers()
        {
            TelemetryClientManager manager = new TelemetryClientManager();
            string host = $"ownership-{Guid.NewGuid():N}.databricks.com";
            TelemetryConfiguration config = new TelemetryConfiguration
            {
                Enabled = true, BatchSize = 1000, FlushIntervalMs = 3_600_000, MaxRetries = 0
            };
            TrackingHttpMessageHandler adopted = new TrackingHttpMessageHandler();
            TrackingHttpMessageHandler unused = new TrackingHttpMessageHandler();
            TrackingHttpMessageHandler failed = new TrackingHttpMessageHandler();
            using HttpClient adoptedHttpClient = new HttpClient(adopted);
            using HttpClient unusedHttpClient = new HttpClient(unused);
            using HttpClient failedHttpClient = new HttpClient(failed);
            ITelemetryClient? first = null;
            ITelemetryClient? shared = null;
            try
            {
                first = manager.GetOrCreateClient(host, adoptedHttpClient, true, config);
                shared = manager.GetOrCreateClient(host, unusedHttpClient, true, config);
                Assert.Same(first, shared);
                Assert.Equal(new[] { "dispose" }, unused.Events);
                Assert.Empty(adopted.Events);

                ArgumentNullException error = Assert.Throws<ArgumentNullException>(() =>
                    manager.GetOrCreateClient(host, failedHttpClient, true, null!));
                Assert.Equal("config", error.ParamName);
                Assert.Equal(new[] { "dispose" }, failed.Events);
                Assert.Empty(adopted.Events);
            }
            finally
            {
                Task cleanup = Task.WhenAll(
                    first == null ? Task.CompletedTask : manager.ReleaseClientAsync(host, first),
                    shared == null ? Task.CompletedTask : manager.ReleaseClientAsync(host, shared));
                Assert.Same(cleanup, await Task.WhenAny(cleanup, Task.Delay(TimeSpan.FromSeconds(10))));
                await cleanup;
            }
        }

        [Fact]
        public async Task ReleaseClientAsync_DrainsBeforeDisposalAndPreservesReplacementBreaker()
        {
            TelemetryClientManager manager = new TelemetryClientManager();
            string host = $"drain-{Guid.NewGuid():N}.databricks.com";
            TelemetryConfiguration config = new TelemetryConfiguration
            {
                Enabled = true, BatchSize = 1000, FlushIntervalMs = 3_600_000, MaxRetries = 0
            };
            TaskCompletionSource<bool> sendGate = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            TrackingHttpMessageHandler adopted = new TrackingHttpMessageHandler { SendGate = sendGate };
            TrackingHttpMessageHandler replacement = new TrackingHttpMessageHandler();
            using HttpClient adoptedHttpClient = new HttpClient(adopted);
            using HttpClient replacementHttpClient = new HttpClient(replacement);
            ITelemetryClient? first = null;
            ITelemetryClient? next = null;
            Task? release = null;
            try
            {
                first = manager.GetOrCreateClient(host, adoptedHttpClient, true, config);
                first.Enqueue(new TelemetryFrontendLog { FrontendLogEventId = "final-drain" });
                release = manager.ReleaseClientAsync(host, first);
                Task timeout = Task.Delay(TimeSpan.FromSeconds(10));
                Assert.NotSame(timeout, await Task.WhenAny(adopted.SendStarted.Task, release, timeout));
                Assert.Equal(new[] { "send" }, adopted.Events);
                Assert.False(release.IsCompleted);

                CircuitBreaker breaker = CircuitBreakerManager.GetInstance().GetCircuitBreaker(host);
                next = manager.GetOrCreateClient(host, replacementHttpClient, true, config);
                Assert.NotSame(first, next);
                sendGate.TrySetResult(true);
                Assert.Same(release, await Task.WhenAny(release, Task.Delay(TimeSpan.FromSeconds(10))));
                await release;

                Assert.Equal(new[] { "send", "sent", "dispose" }, adopted.Events);
                Assert.Same(breaker, CircuitBreakerManager.GetInstance().GetCircuitBreaker(host));
                Assert.Empty(replacement.Events);
            }
            finally
            {
                sendGate.TrySetResult(true);
                Task cleanup = Task.WhenAll(
                    release ?? (first == null ? Task.CompletedTask : manager.ReleaseClientAsync(host, first)),
                    next == null ? Task.CompletedTask : manager.ReleaseClientAsync(host, next));
                Assert.Same(cleanup, await Task.WhenAny(cleanup, Task.Delay(TimeSpan.FromSeconds(10))));
                await cleanup;
            }
        }

        [Fact]
        public async Task ReleaseClientAsync_LastReference_ClosesClient()
        {
            // Arrange
            TelemetryClientManager manager = new TelemetryClientManager();
            string host = "test-host.databricks.com";
            MockTelemetryClient mockClient = new MockTelemetryClient();
            Dictionary<string, TelemetryClientHolder> clients = GetClients(manager);

            // Add mock client directly to dictionary
            TelemetryClientHolder holder = new TelemetryClientHolder(mockClient);
            clients[host] = holder;

            // Act
            await manager.ReleaseClientAsync(host, mockClient);

            // Assert
            Assert.Equal(0, holder.RefCount);
            Assert.False(clients.ContainsKey(host));
            Assert.Equal(1, mockClient.CloseCount);
            Assert.True(mockClient.IsDisposed);
        }

        [Fact]
        public async Task ConnectionRelease_NonFinalDoesNotFlushAndFinalCloses()
        {
            TelemetryClientManager manager = TelemetryClientManager.GetInstance();
            string host = $"release-{Guid.NewGuid():N}.databricks.com";
            MockTelemetryClient mockClient = new MockTelemetryClient();
            Dictionary<string, TelemetryClientHolder> clients = GetClients(manager);
            TelemetryClientHolder holder = new TelemetryClientHolder(mockClient);
            holder.AddRef();
            clients[host] = holder;
            var first = new ConnectionTelemetry(host, mockClient, new TelemetrySessionContext { TelemetryClient = mockClient });
            var last = new ConnectionTelemetry(host, mockClient, new TelemetrySessionContext { TelemetryClient = mockClient });
            try
            {
                await first.DisposeAsync();
                Assert.Equal(0, mockClient.FlushCount);
                Assert.Equal(0, mockClient.CloseCount);
                Assert.Equal(1, holder.RefCount);
                Assert.Same(holder, clients[host]);

                await last.DisposeAsync();
                Assert.Equal(0, mockClient.FlushCount);
                Assert.Equal(1, mockClient.CloseCount);
                Assert.Equal(0, holder.RefCount);
                Assert.False(clients.ContainsKey(host));
            }
            finally
            {
                await first.DisposeAsync();
                await last.DisposeAsync();
            }
        }

        [Fact]
        public async Task GetOrCreateClient_ThreadSafe_NoDuplicates()
        {
            // Arrange
            TelemetryClientManager manager = new TelemetryClientManager();
            string host = "test-host.databricks.com";
            TelemetryConfiguration config = new TelemetryConfiguration();
            int threadCount = 10;
            List<ITelemetryClient> clientsList = new List<ITelemetryClient>();
            object lockObj = new object();
            Dictionary<string, TelemetryClientHolder> clients = GetClients(manager);

            // Act - create clients concurrently from multiple threads
            Task[] tasks = Enumerable.Range(0, threadCount).Select(_ => Task.Run(() =>
            {
                ITelemetryClient client = manager.GetOrCreateClient(
                    host,
                    new HttpClient(),
                    true,
                    config);
                lock (lockObj)
                {
                    clientsList.Add(client);
                }
            })).ToArray();

            await Task.WhenAll(tasks);

            try
            {
                // Assert - all clients should be the same instance
                Assert.Equal(threadCount, clientsList.Count);
                ITelemetryClient firstClient = clientsList[0];
                foreach (ITelemetryClient client in clientsList)
                {
                    Assert.Same(firstClient, client);
                }

                // Assert - ref count should be incremented correctly
                Assert.True(clients.TryGetValue(host, out TelemetryClientHolder? holder));
                Assert.NotNull(holder);
                Assert.Equal(threadCount, holder.RefCount);
            }
            finally
            {
                // Cleanup - release all references
                for (int i = 0; i < threadCount; i++)
                {
                    await manager.ReleaseClientAsync(host, clientsList[i]);
                }
            }
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task ReleaseClientAsync_UnregisteredClient_ClosesOnlyThatClient(bool hasSharedClient)
        {
            TelemetryClientManager manager = new TelemetryClientManager();
            const string host = "test-host.databricks.com";
            var shared = new MockTelemetryClient();
            var unregistered = new MockTelemetryClient();
            var holder = new TelemetryClientHolder(shared);
            if (hasSharedClient) GetClients(manager)[host] = holder;

            await manager.ReleaseClientAsync(host, unregistered);

            Assert.Equal(1, unregistered.CloseCount);
            Assert.Equal(0, shared.CloseCount);
            Assert.Equal(1, holder.RefCount);
            if (hasSharedClient) await manager.ReleaseClientAsync(host, shared);
        }

        [Fact]
        public async Task GetOrCreateClient_ThenRelease_MultipleHosts()
        {
            // Arrange
            TelemetryClientManager manager = new TelemetryClientManager();
            string host1 = "test-host1.databricks.com";
            string host2 = "test-host2.databricks.com";
            TelemetryConfiguration config = new TelemetryConfiguration();
            Dictionary<string, TelemetryClientHolder> clients = GetClients(manager);

            // Act - create clients for two different hosts
            using HttpClient httpClient1 = new HttpClient();
            using HttpClient httpClient2 = new HttpClient();
            ITelemetryClient client1 = manager.GetOrCreateClient(
                host1,
                httpClient1,
                true,
                config);
            ITelemetryClient client2 = manager.GetOrCreateClient(
                host2,
                httpClient2,
                true,
                config);

            // Assert - should have separate clients
            Assert.NotSame(client1, client2);
            Assert.True(clients.ContainsKey(host1));
            Assert.True(clients.ContainsKey(host2));

            // Act - release both clients
            await manager.ReleaseClientAsync(host1, client1);
            await manager.ReleaseClientAsync(host2, client2);

            // Assert - both clients should be removed
            Assert.False(clients.ContainsKey(host1));
            Assert.False(clients.ContainsKey(host2));
        }

    }
}
