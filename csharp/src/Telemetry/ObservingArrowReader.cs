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
using System.Threading;
using System.Threading.Tasks;
using Apache.Arrow;
using Apache.Arrow.Ipc;

namespace AdbcDrivers.Databricks.Telemetry
{
    internal sealed class ObservingArrowReader : IArrowArrayStream
    {
        private readonly IArrowArrayStream _inner;
        private readonly IStatementOperationObserver _observer;
        private bool _firstBatchReady;

        internal ObservingArrowReader(IArrowArrayStream inner, IStatementOperationObserver observer)
        {
            _inner = inner;
            _observer = observer;
        }

        public Schema Schema => _inner.Schema;

        public async ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default)
        {
            try
            {
                RecordBatch? batch = await _inner.ReadNextRecordBatchAsync(cancellationToken).ConfigureAwait(false);
                if (batch == null)
                {
                    if (!cancellationToken.IsCancellationRequested)
                    {
                        _observer.OnConsumed();
                    }
                    _observer.OnFinalized();
                }
                else if (!_firstBatchReady)
                {
                    _firstBatchReady = true;
                    _observer.OnFirstBatchReady();
                }
                return batch;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                _observer.OnFinalized();
                throw;
            }
            catch (Exception error)
            {
                _observer.OnError(error);
                _observer.OnFinalized();
                throw;
            }
        }

        public void Dispose()
        {
            _observer.OnFinalized();
            _inner.Dispose();
        }
    }
}
