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
using System.Threading;
using System.Threading.Tasks;

namespace AdbcDrivers.Databricks.Reader.CloudFetch
{
    /// <summary>
    /// Manages memory allocation for prefetched files.
    ///
    /// This manager tracks in-flight download memory based on the compressed file sizes
    /// received from the server. It does NOT track the decompressed data size, as that
    /// memory is naturally bounded by the result queue capacity and batch processing flow.
    ///
    /// The memory limit controls how many concurrent downloads can be in-flight at once,
    /// preventing unbounded parallel downloads from exhausting system resources.
    /// </summary>
    internal sealed class CloudFetchMemoryBufferManager : ICloudFetchMemoryBufferManager
    {
        private static readonly Action<object?> s_cancelCallback = static state =>
        {
            MemoryWaiter waiter = (MemoryWaiter)state!;
            waiter.Manager.CancelWaiter(waiter);
        };

        private readonly long _maxMemory;
        private readonly object _syncRoot = new object();
        private MemoryWaiter? _waiterHead;
        private MemoryWaiter? _waiterTail;
        private long _usedMemory;

        /// <summary>
        /// Initializes a new instance of the <see cref="CloudFetchMemoryBufferManager"/> class.
        /// </summary>
        /// <param name="maxMemoryMB">The maximum memory allowed for buffering in megabytes.</param>
        public CloudFetchMemoryBufferManager(int maxMemoryMB = CloudFetchConfiguration.DefaultMemoryBufferSizeMB)
        {
            if (maxMemoryMB <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(maxMemoryMB), "Memory buffer size must be positive.");
            }

            // Convert MB to bytes
            _maxMemory = maxMemoryMB * 1024L * 1024L;
            _usedMemory = 0;
        }

        /// <inheritdoc />
        public long MaxMemory => _maxMemory;

        /// <inheritdoc />
        public long UsedMemory
        {
            get
            {
                lock (_syncRoot)
                {
                    return _usedMemory;
                }
            }
        }

        /// <inheritdoc />
        public bool TryAcquireMemory(long size)
        {
            if (size <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(size), "Size must be positive.");
            }

            lock (_syncRoot)
            {
                // Preserve FIFO fairness when async waiters are already queued.
                if (_waiterHead != null || size > _maxMemory - _usedMemory)
                {
                    return false;
                }

                _usedMemory += size;
                return true;
            }
        }

        /// <inheritdoc />
        public Task AcquireMemoryAsync(long size, CancellationToken cancellationToken)
        {
            if (size <= 0)
            {
                return Task.FromException(new ArgumentOutOfRangeException(nameof(size), "Size must be positive."));
            }

            // Special case: if size is greater than max memory, we'll never be able to acquire it
            // Note: size is the compressed file size from the server
            if (size > _maxMemory)
            {
                return Task.FromException(new ArgumentOutOfRangeException(nameof(size), $"Requested size ({size} bytes) exceeds maximum memory ({_maxMemory} bytes)."));
            }

            if (cancellationToken.IsCancellationRequested)
            {
                return Task.FromCanceled(cancellationToken);
            }

            MemoryWaiter waiter;
            lock (_syncRoot)
            {
                if (_waiterHead == null && size <= _maxMemory - _usedMemory)
                {
                    _usedMemory += size;
                    return Task.CompletedTask;
                }

                waiter = new MemoryWaiter(this, size, cancellationToken);
                EnqueueWaiterLocked(waiter);
            }

            if (cancellationToken.CanBeCanceled)
            {
                // Register and dispose outside _syncRoot so cancellation callbacks never deadlock with lock holders.
                CancellationTokenRegistration registration = cancellationToken.Register(s_cancelCallback, waiter);

                bool disposeRegistration;
                lock (_syncRoot)
                {
                    if (waiter.IsResolved)
                    {
                        disposeRegistration = true;
                    }
                    else
                    {
                        waiter.Registration = registration;
                        disposeRegistration = false;
                    }
                }

                if (disposeRegistration)
                {
                    registration.Dispose();
                }
            }

            return waiter.Task;
        }

        /// <inheritdoc />
        public void ReleaseMemory(long size)
        {
            if (size <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(size), "Size must be positive.");
            }

            ResolvedWaiters resolved = default;
            bool underflow = false;

            lock (_syncRoot)
            {
                long newValue = _usedMemory - size;
                if (newValue < 0)
                {
                    _usedMemory = 0;
                    underflow = true;
                }
                else
                {
                    _usedMemory = newValue;
                }

                DrainWaitersLocked(ref resolved);
            }

            resolved.CompleteAll();

            if (underflow)
            {
                throw new InvalidOperationException("Memory buffer manager released more memory than was acquired.");
            }
        }

        private void CancelWaiter(MemoryWaiter waiter)
        {
            ResolvedWaiters resolved = default;
            bool canceledThisWaiter = false;

            lock (_syncRoot)
            {
                if (!waiter.IsResolved)
                {
                    RemoveWaiterLocked(waiter);
                    waiter.IsResolved = true;
                    waiter.WasCanceled = true;
                    waiter.Registration = default;
                    canceledThisWaiter = true;

                    // Removing a head waiter may unblock smaller waiters behind it.
                    DrainWaitersLocked(ref resolved);
                }
            }

            if (canceledThisWaiter)
            {
                waiter.TrySetCanceled(waiter.CancellationToken);
            }

            resolved.CompleteAll();
        }

        private void DrainWaitersLocked(ref ResolvedWaiters resolved)
        {
            while (_waiterHead != null)
            {
                MemoryWaiter head = _waiterHead;

                if (head.CancellationToken.IsCancellationRequested)
                {
                    RemoveWaiterLocked(head);
                    head.IsResolved = true;
                    head.WasCanceled = true;
                    head.Registration = default;
                    resolved.Add(head, default);
                    continue;
                }

                if (head.Size > _maxMemory - _usedMemory)
                {
                    break;
                }

                RemoveWaiterLocked(head);
                _usedMemory += head.Size;
                head.IsResolved = true;
                CancellationTokenRegistration registration = head.Registration;
                head.Registration = default;
                resolved.Add(head, registration);
            }
        }

        private void EnqueueWaiterLocked(MemoryWaiter waiter)
        {
            waiter.Prev = _waiterTail;
            if (_waiterTail != null)
            {
                _waiterTail.Next = waiter;
            }
            else
            {
                _waiterHead = waiter;
            }

            _waiterTail = waiter;
        }

        private void RemoveWaiterLocked(MemoryWaiter waiter)
        {
            if (waiter.Prev != null)
            {
                waiter.Prev.Next = waiter.Next;
            }
            else if (_waiterHead == waiter)
            {
                _waiterHead = waiter.Next;
            }

            if (waiter.Next != null)
            {
                waiter.Next.Prev = waiter.Prev;
            }
            else if (_waiterTail == waiter)
            {
                _waiterTail = waiter.Prev;
            }

            waiter.Prev = null;
            waiter.Next = null;
        }

        private sealed class MemoryWaiter : TaskCompletionSource<bool>
        {
            public readonly CloudFetchMemoryBufferManager Manager;
            public readonly long Size;
            public readonly CancellationToken CancellationToken;
            public MemoryWaiter? Prev;
            public MemoryWaiter? Next;
            public CancellationTokenRegistration Registration;
            public bool IsResolved;
            public bool WasCanceled;

            public MemoryWaiter(CloudFetchMemoryBufferManager manager, long size, CancellationToken cancellationToken)
                : base(TaskCreationOptions.RunContinuationsAsynchronously)
            {
                Manager = manager;
                Size = size;
                CancellationToken = cancellationToken;
            }
        }

        private struct ResolvedWaiters
        {
            private MemoryWaiter? _first;
            private CancellationTokenRegistration _firstRegistration;
            private List<(MemoryWaiter Waiter, CancellationTokenRegistration Registration)>? _rest;

            public void Add(MemoryWaiter waiter, CancellationTokenRegistration registration)
            {
                if (_first == null)
                {
                    _first = waiter;
                    _firstRegistration = registration;
                }
                else
                {
                    _rest ??= new List<(MemoryWaiter, CancellationTokenRegistration)>(4);
                    _rest.Add((waiter, registration));
                }
            }

            public void CompleteAll()
            {
                if (_first != null)
                {
                    CompleteSingle(_first, _firstRegistration);
                }

                if (_rest != null)
                {
                    for (int i = 0; i < _rest.Count; i++)
                    {
                        (MemoryWaiter waiter, CancellationTokenRegistration registration) = _rest[i];
                        CompleteSingle(waiter, registration);
                    }
                }
            }

            private static void CompleteSingle(MemoryWaiter waiter, CancellationTokenRegistration registration)
            {
                if (waiter.WasCanceled)
                {
                    waiter.TrySetCanceled(waiter.CancellationToken);
                }
                else
                {
                    registration.Dispose();
                    waiter.TrySetResult(true);
                }
            }
        }
    }
}
