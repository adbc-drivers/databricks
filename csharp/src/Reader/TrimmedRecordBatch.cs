/*
* Copyright (c) 2025 ADBC Drivers Contributors
*
* Licensed under the Apache License, Version 2.0 (the "License");
* you may not use this file except in compliance with the License.
* You may obtain a copy of the License at
*
*    http://www.apache.org/licenses/LICENSE-2.0
*
* Unless required by applicable law or agreed to in writing, software
* distributed under the License is distributed on an "AS IS" BASIS,
* WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
* See the License for the specific language governing permissions and
* limitations under the License.
*/

using System.Linq;
using Apache.Arrow;

namespace AdbcDrivers.Databricks.Reader
{
    /// <summary>
    /// The first rows of a batch, without copying. Takes ownership of the source batch: the caller must not
    /// dispose the source, which is disposed together with this batch.
    /// </summary>
    /// <remarks>
    /// <see cref="RecordBatch.Slice"/> does not keep the source's memory alive once the source is disposed. Neither
    /// does <see cref="RecordBatch.SliceShared"/> in Apache.Arrow 23.0.0 when the source was read from a stream by
    /// ArrowStreamReader: the batch itself owns the message body, and its column buffers hold no reference to it.
    /// </remarks>
    internal sealed class TrimmedRecordBatch : RecordBatch
    {
        private readonly RecordBatch _source;

        public TrimmedRecordBatch(RecordBatch source, int length)
            : base(source.Schema, source.Arrays.Select(array => ArrowArrayFactory.Slice(array, 0, length)), length)
        {
            _source = source;
        }

        protected override void Dispose(bool disposing)
        {
            // The sliced columns use the source's buffers, so disposing the source releases everything.
            if (disposing) _source.Dispose();
        }
    }
}
