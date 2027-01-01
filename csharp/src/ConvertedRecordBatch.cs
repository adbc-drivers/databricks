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

using System.Collections.Generic;
using Apache.Arrow;

namespace AdbcDrivers.Databricks
{
    /// <summary>
    /// A batch built from another batch by replacing some of its columns. Takes ownership of the source batch: the
    /// caller must not dispose the source, which is disposed together with this batch.
    /// </summary>
    /// <remarks>
    /// Disposing only the columns would leave the source's memory to the garbage collector. The replaced columns are
    /// not part of this batch, and a batch read by ArrowStreamReader owns its message body itself rather than through
    /// its columns (Apache.Arrow 23.0.0).
    /// </remarks>
    internal sealed class ConvertedRecordBatch : RecordBatch
    {
        private readonly RecordBatch _source;

        public ConvertedRecordBatch(Schema schema, IEnumerable<IArrowArray> columns, RecordBatch source)
            : base(schema, columns, source.Length)
        {
            _source = source;
        }

        protected override void Dispose(bool disposing)
        {
            // Columns shared with the source are disposed twice, which has no effect the second time.
            base.Dispose(disposing);
            if (disposing) _source.Dispose();
        }
    }
}
