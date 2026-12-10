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

using System.Net.Http;
using System.Threading;

namespace AdbcDrivers.Databricks.Http
{
    internal sealed class SharedHttpMessageHandler
    {
        private readonly HttpMessageHandler _inner;
        private readonly object _lock = new object();
        private int _leaseCount;
        private bool _disposed;

        public SharedHttpMessageHandler(HttpMessageHandler inner) => _inner = inner;

        public HttpMessageHandler? TryAcquire()
        {
            lock (_lock)
            {
                if (_disposed) return null;
                _leaseCount++;
                return new Lease(this);
            }
        }

        private void Release()
        {
            lock (_lock)
            {
                if (--_leaseCount != 0) return;
                _disposed = true;
            }
            _inner.Dispose();
        }

        private sealed class Lease : DelegatingHandler
        {
            private SharedHttpMessageHandler? _owner;

            public Lease(SharedHttpMessageHandler owner) : base(owner._inner) => _owner = owner;

            protected override void Dispose(bool disposing)
            {
                // Only the final lease may dispose the shared transport.
                if (disposing) Interlocked.Exchange(ref _owner, null)?.Release();
            }
        }
    }
}
