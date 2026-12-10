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
using System.Threading;
using Apache.Arrow;

namespace AdbcDrivers.Databricks.Reader
{
    /// <summary>
    /// A zero-copy sliced view over a <see cref="RecordBatch"/> that takes ownership of the source
    /// batch and disposes it when the slice is disposed.
    /// </summary>
    /// <remarks>
    /// Neither <see cref="RecordBatch.Slice"/> nor <see cref="RecordBatch.SliceShared"/> preserves
    /// the source batch's internal <c>IMemoryOwner&lt;byte&gt;</c> (used by
    /// <see cref="Apache.Arrow.Ipc.ArrowStreamReader"/> to own the native IPC message body buffer).
    /// Disposing the source batch after slicing therefore frees the native memory backing the sliced
    /// arrays. Keeping the source batch owned here preserves buffer validity without copying data and
    /// releases all backing memory deterministically on <see cref="Dispose(bool)"/>.
    /// </remarks>
    internal sealed class OwnedSlicedRecordBatch : RecordBatch
    {
        private RecordBatch? _owner;

        private OwnedSlicedRecordBatch(RecordBatch owner, IArrowArray[] slicedArrays, int length)
            : base(owner.Schema, slicedArrays, length)
        {
            _owner = owner;
        }

        /// <summary>
        /// Creates a zero-copy slice of <paramref name="batch"/> starting at <paramref name="offset"/>
        /// with at most <paramref name="length"/> rows, transferring ownership of <paramref name="batch"/>
        /// to the returned <see cref="RecordBatch"/>. Callers must not dispose <paramref name="batch"/>
        /// after this method succeeds.
        /// </summary>
        public static RecordBatch Slice(RecordBatch batch, int offset, int length)
        {
            if (batch == null)
            {
                throw new ArgumentNullException(nameof(batch));
            }

            if (offset < 0 || offset > batch.Length)
            {
                throw new ArgumentOutOfRangeException(nameof(offset), offset, $"Offset must be between 0 and {batch.Length}.");
            }

            if (length < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(length), length, "Length cannot be negative.");
            }

            int clampedLength = Math.Min(batch.Length - offset, length);
            if (offset == 0 && clampedLength == batch.Length)
            {
                return batch;
            }

            int columnCount = batch.ColumnCount;
            IArrowArray[] slicedArrays = columnCount == 0
                ? System.Array.Empty<IArrowArray>()
                : new IArrowArray[columnCount];
            int slicedCount = 0;

            try
            {
                for (int i = 0; i < columnCount; i++)
                {
                    slicedArrays[i] = ArrowArrayFactory.SliceShared(batch.Column(i), offset, clampedLength);
                    slicedCount++;
                }

                return new OwnedSlicedRecordBatch(batch, slicedArrays, clampedLength);
            }
            catch
            {
                for (int i = 0; i < slicedCount; i++)
                {
                    slicedArrays[i].Dispose();
                }

                throw;
            }
        }

        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                try
                {
                    base.Dispose(disposing);
                }
                finally
                {
                    Interlocked.Exchange(ref _owner, null)?.Dispose();
                }
            }
            else
            {
                base.Dispose(disposing);
            }
        }
    }
}
