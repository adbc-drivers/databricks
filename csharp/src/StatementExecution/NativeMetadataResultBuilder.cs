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
using System.Collections.Generic;
using System.Text;
using AdbcDrivers.HiveServer2;
using AdbcDrivers.HiveServer2.Hive2;
using Apache.Arrow;
using Apache.Arrow.Adbc;
using Apache.Arrow.Types;

namespace AdbcDrivers.Databricks.StatementExecution
{
    internal static class NativeMetadataResultBuilder
    {
        private readonly struct BatchSlice
        {
            internal BatchSlice(NativeMetadataColumns columns, string? sourceCatalog, int[]? keptIndices, int rowCount)
            {
                Columns = columns;
                SourceCatalog = sourceCatalog;
                KeptIndices = keptIndices;
                RowCount = rowCount;
            }

            internal NativeMetadataColumns Columns { get; }
            internal string? SourceCatalog { get; }
            internal int[]? KeptIndices { get; }
            internal int RowCount { get; }
        }

        internal static QueryResult Build(
            MetadataBatches result, Schema schema, MetadataOperation operation,
            IReadOnlyCollection<string>? tableTypes = null,
            string? parentCatalog = null, string? parentSchema = null, string? parentTable = null)
            => Build(new[] { result }, schema, operation, tableTypes, parentCatalog, parentSchema, parentTable);

        internal static QueryResult Build(
            IReadOnlyList<MetadataBatches> results, Schema schema, MetadataOperation operation,
            IReadOnlyCollection<string>? tableTypes = null,
            string? parentCatalog = null, string? parentSchema = null, string? parentTable = null)
        {
            if (operation == MetadataOperation.GetColumns)
            {
                return BuildColumns(results, schema);
            }

            List<NativeMetadataRow> rows = MetadataRowReader.NativeRows(
                results, schema, operation, tableTypes, parentCatalog, parentSchema, parentTable);
            List<IArrowArray> arrays = new List<IArrowArray>(schema.FieldsList.Count);
            foreach (Field field in schema.FieldsList)
            {
                switch (field.DataType.TypeId)
                {
                    case ArrowTypeId.String:
                        StringArray.Builder strings = new StringArray.Builder();
                        foreach (NativeMetadataRow row in rows)
                        {
                            string? value = row.String(field.Name);
                            if ((field.Name == "TABLE_CATALOG" && operation == MetadataOperation.GetSchemas) ||
                                (field.Name == "TABLE_CAT" && operation == MetadataOperation.GetTables))
                                value ??= row.SourceCatalog ?? "";
                            if (field.Name == "TABLE_TYPE" && operation == MetadataOperation.GetTables)
                                value = MetadataRowReader.DefaultTableType(value);
                            if (value == null) strings.AppendNull(); else strings.Append(value);
                        }
                        arrays.Add(strings.Build());
                        break;

                    case ArrowTypeId.Int8:
                        Int8Array.Builder int8 = new Int8Array.Builder();
                        arrays.Add(BuildIntegers(rows, field.Name,
                            value => int8.Append(value.HasValue ? checked((sbyte)value.Value) : (sbyte?)null),
                            () => int8.Build()));
                        break;

                    case ArrowTypeId.Int16:
                        Int16Array.Builder int16 = new Int16Array.Builder();
                        arrays.Add(BuildIntegers(rows, field.Name,
                            value => int16.Append(value.HasValue ? checked((short)value.Value) : (short?)null),
                            () => int16.Build()));
                        break;

                    case ArrowTypeId.Int32:
                        Int32Array.Builder int32 = new Int32Array.Builder();
                        arrays.Add(BuildIntegers(rows, field.Name,
                            value => int32.Append(value.HasValue ? checked((int)value.Value) : (int?)null),
                            () => int32.Build()));
                        break;

                    case ArrowTypeId.Int64:
                        Int64Array.Builder int64 = new Int64Array.Builder();
                        arrays.Add(BuildIntegers(rows, field.Name,
                            value => int64.Append(value), () => int64.Build()));
                        break;

                    default:
                        throw new DatabricksException($"Unsupported native metadata field type: {field.DataType}");
                }
            }

            return new QueryResult(rows.Count, new HiveInfoArrowStream(schema, arrays.ToArray()));
        }

        private static IArrowArray BuildIntegers(
            IReadOnlyList<NativeMetadataRow> rows, string field,
            Action<long?> append, Func<IArrowArray> build)
        {
            foreach (NativeMetadataRow row in rows)
                append(row.Integer(field));
            return build();
        }

        private static QueryResult BuildColumns(IReadOnlyList<MetadataBatches> results, Schema schema)
        {
            List<BatchSlice> slices = CollectColumnSlices(results, schema, out int totalRows);
            IReadOnlyList<Field> fields = schema.FieldsList;
            IArrowArray[] arrays = new IArrowArray[fields.Count];

            if (totalRows == 0)
            {
                for (int fieldIndex = 0; fieldIndex < fields.Count; fieldIndex++)
                    arrays[fieldIndex] = CreateEmptyArray(fields[fieldIndex].DataType);
                return new QueryResult(0, new HiveInfoArrowStream(schema, arrays));
            }

            int typeNameIndex = -1;
            int baseTypeNameIndex = -1;
            int columnSizeIndex = -1;
            int decimalDigitsIndex = -1;

            for (int i = 0; i < fields.Count; i++)
            {
                Field field = fields[i];
                if (field.Name == "TYPE_NAME")
                    typeNameIndex = i;
                else if (field.Name == "BASE_TYPE_NAME" && field.DataType.TypeId == ArrowTypeId.String)
                    baseTypeNameIndex = i;
                else if (field.Name == "COLUMN_SIZE" && IsIntegerType(field.DataType.TypeId))
                    columnSizeIndex = i;
                else if (field.Name == "DECIMAL_DIGITS" && IsIntegerType(field.DataType.TypeId))
                    decimalDigitsIndex = i;
            }

            if (typeNameIndex >= 0 && (baseTypeNameIndex >= 0 || columnSizeIndex >= 0 || decimalDigitsIndex >= 0))
            {
                BuildColumnsDerivedArrays(
                    slices, fields, totalRows,
                    typeNameIndex, baseTypeNameIndex, columnSizeIndex, decimalDigitsIndex,
                    arrays);
            }

            for (int fieldIndex = 0; fieldIndex < fields.Count; fieldIndex++)
            {
                if (arrays[fieldIndex] != null)
                    continue;

                Field field = fields[fieldIndex];
                switch (field.DataType.TypeId)
                {
                    case ArrowTypeId.String:
                        bool applyCatalogFallback = field.Name == "TABLE_CAT" && HasAnyNull(slices, fieldIndex);
                        arrays[fieldIndex] = BuildStringArray(slices, fieldIndex, totalRows, applyCatalogFallback);
                        break;

                    case ArrowTypeId.Int8:
                        arrays[fieldIndex] = BuildIntegerArray<sbyte, Int8Array>(
                            slices, fieldIndex, totalRows,
                            static v => checked((sbyte)v),
                            static (vals, nulls, len, nullCount) => new Int8Array(vals, nulls, len, nullCount, 0));
                        break;

                    case ArrowTypeId.Int16:
                        arrays[fieldIndex] = BuildIntegerArray<short, Int16Array>(
                            slices, fieldIndex, totalRows,
                            static v => checked((short)v),
                            static (vals, nulls, len, nullCount) => new Int16Array(vals, nulls, len, nullCount, 0));
                        break;

                    case ArrowTypeId.Int32:
                        arrays[fieldIndex] = BuildIntegerArray<int, Int32Array>(
                            slices, fieldIndex, totalRows,
                            static v => checked((int)v),
                            static (vals, nulls, len, nullCount) => new Int32Array(vals, nulls, len, nullCount, 0));
                        break;

                    case ArrowTypeId.Int64:
                        arrays[fieldIndex] = BuildIntegerArray<long, Int64Array>(
                            slices, fieldIndex, totalRows,
                            static v => v,
                            static (vals, nulls, len, nullCount) => new Int64Array(vals, nulls, len, nullCount, 0));
                        break;

                    default:
                        throw new DatabricksException($"Unsupported native metadata field type: {field.DataType}");
                }
            }

            return new QueryResult(totalRows, new HiveInfoArrowStream(schema, arrays));
        }

        private static List<BatchSlice> CollectColumnSlices(
            IReadOnlyList<MetadataBatches> results, Schema schema, out int totalRows)
        {
            int catalogFieldIndex = FindFieldIndex(schema.FieldsList, "TABLE_CAT");
            List<BatchSlice> slices = new List<BatchSlice>();
            totalRows = 0;

            for (int r = 0; r < results.Count; r++)
            {
                MetadataBatches result = results[r];
                string? sourceCatalog = result.CatalogFilter.IsPattern
                    ? MetadataRowReader.LiteralCatalog(result.SourceCatalog)
                    : result.SourceCatalog;
                bool filterCatalog = catalogFieldIndex >= 0 && result.CatalogFilter.Value != null;

                List<RecordBatch> batches = result.Batches;
                for (int b = 0; b < batches.Count; b++)
                {
                    RecordBatch batch = batches[b];
                    NativeMetadataColumns columns = new NativeMetadataColumns(batch, schema, MetadataOperation.GetColumns);
                    int length = batch.Length;
                    if (length == 0)
                        continue;

                    if (!filterCatalog)
                    {
                        slices.Add(new BatchSlice(columns, sourceCatalog, null, length));
                        totalRows += length;
                        continue;
                    }

                    StringArray catalogArray = (StringArray)columns.Column(catalogFieldIndex)!;
                    int[] kept = new int[length];
                    int keptCount = 0;
                    for (int row = 0; row < length; row++)
                    {
                        string? actualCatalog = catalogArray.IsNull(row) ? sourceCatalog : catalogArray.GetString(row);
                        if (MetadataRowReader.MatchesCatalog(result.CatalogFilter, actualCatalog))
                            kept[keptCount++] = row;
                    }

                    if (keptCount == 0)
                        continue;

                    slices.Add(new BatchSlice(columns, sourceCatalog, keptCount == length ? null : kept, keptCount));
                    totalRows += keptCount;
                }
            }

            return slices;
        }

        private static void BuildColumnsDerivedArrays(
            List<BatchSlice> slices, IReadOnlyList<Field> fields, int totalRows,
            int typeNameIndex, int baseTypeNameIndex, int columnSizeIndex, int decimalDigitsIndex,
            IArrowArray[] arrays)
        {
            ColumnTypeCache typeCache = new ColumnTypeCache();

            ArrowBuffer.Builder<int>? baseOffsetsBuilder = null;
            ArrowBuffer.Builder<byte>? baseValuesBuilder = null;
            ArrowBuffer.BitmapBuilder? baseValidity = null;
            Span<int> baseOffsets = Span<int>.Empty;
            bool baseHasNulls = false;
            if (baseTypeNameIndex >= 0)
            {
                baseOffsetsBuilder = new ArrowBuffer.Builder<int>(totalRows + 1);
                baseOffsetsBuilder.Resize(totalRows + 1);
                baseOffsets = baseOffsetsBuilder.Span;
                baseValuesBuilder = new ArrowBuffer.Builder<byte>(checked(totalRows * 8));
            }

            NonNullIntegerWriter colSizeWriter = columnSizeIndex >= 0
                ? new NonNullIntegerWriter(fields[columnSizeIndex].DataType.TypeId, totalRows)
                : default;
            NonNullIntegerWriter decDigitsWriter = decimalDigitsIndex >= 0
                ? new NonNullIntegerWriter(fields[decimalDigitsIndex].DataType.TypeId, totalRows)
                : default;

            Span<int> colSizeInt32 = colSizeWriter.Int32Span;
            Span<int> decDigitsInt32 = decDigitsWriter.Int32Span;
            bool colSizeIsInt32 = !colSizeInt32.IsEmpty;
            bool decDigitsIsInt32 = !decDigitsInt32.IsEmpty;

            int dstRow = 0;
            int baseBytePos = 0;

            for (int s = 0; s < slices.Count; s++)
            {
                BatchSlice slice = slices[s];
                StringArray typeNames = (StringArray)slice.Columns.Column(typeNameIndex)!;
                bool typeNamesHaveNulls = typeNames.NullCount > 0;
                ReadOnlySpan<int> typeOffsets = typeNames.ValueOffsets;
                ReadOnlySpan<byte> typeBytes = typeNames.ValueBuffer.Span;

                IntegerColumnReader colSizeReader = columnSizeIndex >= 0
                    ? new IntegerColumnReader(slice.Columns.Column(columnSizeIndex)!)
                    : default;
                IntegerColumnReader decDigitsReader = decimalDigitsIndex >= 0
                    ? new IntegerColumnReader(slice.Columns.Column(decimalDigitsIndex)!)
                    : default;

                int[]? kept = slice.KeptIndices;
                int count = slice.RowCount;

                for (int i = 0; i < count; i++)
                {
                    int srcRow = kept == null ? i : kept[i];
                    bool typeIsNull = typeNamesHaveNulls && typeNames.IsNull(srcRow);

                    if (typeIsNull)
                    {
                        if (baseOffsetsBuilder != null)
                        {
                            if (!baseHasNulls)
                            {
                                baseHasNulls = true;
                                baseValidity = new ArrowBuffer.BitmapBuilder(totalRows);
                                if (dstRow > 0)
                                    baseValidity.AppendRange(true, dstRow);
                            }
                            baseOffsets[dstRow] = baseBytePos;
                            baseValidity!.Append(false);
                        }
                        if (columnSizeIndex >= 0)
                        {
                            long size = colSizeReader.ReadOrZero(srcRow);
                            if (colSizeIsInt32) colSizeInt32[dstRow] = checked((int)size);
                            else colSizeWriter.Write(dstRow, size);
                        }
                        if (decimalDigitsIndex >= 0)
                        {
                            long scale = decDigitsReader.ReadOrZero(srcRow);
                            if (decDigitsIsInt32) decDigitsInt32[dstRow] = checked((int)scale);
                            else decDigitsWriter.Write(dstRow, scale);
                        }
                    }
                    else
                    {
                        int start = typeOffsets[srcRow];
                        ReadOnlySpan<byte> utf8Type = typeBytes.Slice(start, typeOffsets[srcRow + 1] - start);
                        ColumnMetadataHelper.ResolvedColumnType resolved = typeCache.GetOrAdd(utf8Type, typeNames, srcRow);

                        if (baseOffsetsBuilder != null)
                        {
                            baseOffsets[dstRow] = baseBytePos;
                            if (baseHasNulls)
                                baseValidity!.Append(true);
                            byte[] baseUtf8 = resolved.BaseTypeNameUtf8;
                            if (baseUtf8.Length > 0)
                            {
                                baseValuesBuilder!.Append((ReadOnlySpan<byte>)baseUtf8);
                                baseBytePos += baseUtf8.Length;
                            }
                        }

                        if (columnSizeIndex >= 0)
                        {
                            long size = resolved.ColumnSizeOverride ?? colSizeReader.ReadOrZero(srcRow);
                            if (colSizeIsInt32) colSizeInt32[dstRow] = checked((int)size);
                            else colSizeWriter.Write(dstRow, size);
                        }

                        if (decimalDigitsIndex >= 0)
                        {
                            long scale = resolved.DecimalDigitsOverride ?? decDigitsReader.ReadOrZero(srcRow);
                            if (decDigitsIsInt32) decDigitsInt32[dstRow] = checked((int)scale);
                            else decDigitsWriter.Write(dstRow, scale);
                        }
                    }

                    dstRow++;
                }
            }

            if (baseTypeNameIndex >= 0)
            {
                baseOffsets[totalRows] = baseBytePos;
                ArrowBuffer nullBuffer = baseHasNulls ? baseValidity!.Build() : ArrowBuffer.Empty;
                int nullCount = baseHasNulls ? baseValidity!.UnsetBitCount : 0;
                arrays[baseTypeNameIndex] = new StringArray(
                    totalRows, baseOffsetsBuilder!.Build(), baseValuesBuilder!.Build(), nullBuffer, nullCount);
            }

            if (columnSizeIndex >= 0)
                arrays[columnSizeIndex] = colSizeWriter.Build();

            if (decimalDigitsIndex >= 0)
                arrays[decimalDigitsIndex] = decDigitsWriter.Build();
        }

        private static bool HasAnyNull(List<BatchSlice> slices, int fieldIndex)
        {
            for (int s = 0; s < slices.Count; s++)
            {
                BatchSlice slice = slices[s];
                IArrowArray array = slice.Columns.Column(fieldIndex)!;
                if (array.NullCount == 0)
                    continue;
                if (slice.KeptIndices == null)
                    return true;
                int[] kept = slice.KeptIndices;
                int count = slice.RowCount;
                for (int i = 0; i < count; i++)
                {
                    if (array.IsNull(kept[i]))
                        return true;
                }
            }
            return false;
        }

        private static StringArray BuildStringArray(
            List<BatchSlice> slices, int fieldIndex, int totalRows, bool applyCatalogFallback)
        {
            byte[][]? fallbacks = applyCatalogFallback ? new byte[slices.Count][] : null;
            int totalBytes = 0;
            bool anyNulls = false;

            for (int s = 0; s < slices.Count; s++)
            {
                BatchSlice slice = slices[s];
                StringArray src = (StringArray)slice.Columns.Column(fieldIndex)!;
                ReadOnlySpan<int> srcOffsets = src.ValueOffsets;
                byte[] fallback = System.Array.Empty<byte>();
                if (fallbacks != null)
                {
                    fallback = string.IsNullOrEmpty(slice.SourceCatalog)
                        ? System.Array.Empty<byte>()
                        : Encoding.UTF8.GetBytes(slice.SourceCatalog!);
                    fallbacks[s] = fallback;
                }

                if (slice.KeptIndices == null && (!applyCatalogFallback || src.NullCount == 0))
                {
                    if (!applyCatalogFallback && src.NullCount > 0)
                        anyNulls = true;
                    totalBytes = checked(totalBytes + (srcOffsets[slice.RowCount] - srcOffsets[0]));
                    continue;
                }

                int[]? kept = slice.KeptIndices;
                int count = slice.RowCount;
                bool srcHasNulls = src.NullCount > 0;
                for (int i = 0; i < count; i++)
                {
                    int r = kept == null ? i : kept[i];
                    if (srcHasNulls && src.IsNull(r))
                    {
                        if (applyCatalogFallback)
                            totalBytes = checked(totalBytes + fallback.Length);
                        else
                            anyNulls = true;
                        continue;
                    }
                    totalBytes = checked(totalBytes + (srcOffsets[r + 1] - srcOffsets[r]));
                }
            }

            ArrowBuffer.Builder<int> offsetsBuilder = new ArrowBuffer.Builder<int>(totalRows + 1);
            offsetsBuilder.Resize(totalRows + 1);
            Span<int> dstOffsets = offsetsBuilder.Span;

            ArrowBuffer.Builder<byte> valuesBuilder = new ArrowBuffer.Builder<byte>(totalBytes);
            if (totalBytes > 0)
                valuesBuilder.Resize(totalBytes);
            Span<byte> dstValues = totalBytes > 0 ? valuesBuilder.Span : Span<byte>.Empty;

            ArrowBuffer.BitmapBuilder? validity = anyNulls ? new ArrowBuffer.BitmapBuilder(totalRows) : null;

            int dstRow = 0;
            int bytePos = 0;
            for (int s = 0; s < slices.Count; s++)
            {
                BatchSlice slice = slices[s];
                StringArray src = (StringArray)slice.Columns.Column(fieldIndex)!;
                ReadOnlySpan<int> srcOffsets = src.ValueOffsets;
                ReadOnlySpan<byte> srcBytes = src.ValueBuffer.Span;

                if (slice.KeptIndices == null && (!applyCatalogFallback || src.NullCount == 0))
                {
                    int count = slice.RowCount;
                    int startByte = srcOffsets[0];
                    int sliceBytes = srcOffsets[count] - startByte;
                    if (sliceBytes > 0)
                        srcBytes.Slice(startByte, sliceBytes).CopyTo(dstValues.Slice(bytePos, sliceBytes));
                    int offsetDelta = bytePos - startByte;
                    for (int i = 0; i < count; i++)
                        dstOffsets[dstRow + i] = srcOffsets[i] + offsetDelta;
                    bytePos += sliceBytes;
                    dstRow += count;

                    if (validity != null)
                        AppendUnfilteredValidity(validity, src, count);
                    continue;
                }

                byte[] fallback = fallbacks != null ? fallbacks[s] : System.Array.Empty<byte>();
                int[]? kept = slice.KeptIndices;
                int countRows = slice.RowCount;
                bool srcHasNulls = src.NullCount > 0;
                for (int i = 0; i < countRows; i++)
                {
                    int r = kept == null ? i : kept[i];
                    dstOffsets[dstRow++] = bytePos;
                    if (srcHasNulls && src.IsNull(r))
                    {
                        if (applyCatalogFallback)
                        {
                            if (fallback.Length > 0)
                            {
                                fallback.AsSpan().CopyTo(dstValues.Slice(bytePos, fallback.Length));
                                bytePos += fallback.Length;
                            }
                        }
                        else
                        {
                            validity!.Append(false);
                        }
                        continue;
                    }
                    if (validity != null)
                        validity.Append(true);
                    int start = srcOffsets[r];
                    int len = srcOffsets[r + 1] - start;
                    if (len > 0)
                    {
                        srcBytes.Slice(start, len).CopyTo(dstValues.Slice(bytePos, len));
                        bytePos += len;
                    }
                }
            }
            dstOffsets[totalRows] = bytePos;

            ArrowBuffer nullBuffer = validity != null ? validity.Build() : ArrowBuffer.Empty;
            int nullCount = validity != null ? validity.UnsetBitCount : 0;
            return new StringArray(totalRows, offsetsBuilder.Build(), valuesBuilder.Build(), nullBuffer, nullCount);
        }

        private static TArray BuildIntegerArray<T, TArray>(
            List<BatchSlice> slices, int fieldIndex, int totalRows,
            Func<long, T> narrow,
            Func<ArrowBuffer, ArrowBuffer, int, int, TArray> createArray)
            where T : struct, IEquatable<T>
            where TArray : PrimitiveArray<T>
        {
            bool anyNulls = HasAnyNull(slices, fieldIndex);
            ArrowBuffer.Builder<T> valuesBuilder = new ArrowBuffer.Builder<T>(totalRows);
            valuesBuilder.Resize(totalRows);
            Span<T> dst = valuesBuilder.Span;
            ArrowBuffer.BitmapBuilder? validity = anyNulls ? new ArrowBuffer.BitmapBuilder(totalRows) : null;

            int dstRow = 0;
            for (int s = 0; s < slices.Count; s++)
            {
                BatchSlice slice = slices[s];
                IArrowArray src = slice.Columns.Column(fieldIndex)!;
                int count = slice.RowCount;
                if (slice.KeptIndices == null && src is TArray exact)
                {
                    exact.Values.Slice(0, count).CopyTo(dst.Slice(dstRow, count));
                    dstRow += count;
                    if (validity != null)
                        AppendUnfilteredValidity(validity, exact, count);
                    continue;
                }

                IntegerColumnReader reader = new IntegerColumnReader(src);
                int[]? kept = slice.KeptIndices;
                bool srcHasNulls = src.NullCount > 0;
                for (int i = 0; i < count; i++)
                {
                    int r = kept == null ? i : kept[i];
                    if (srcHasNulls && src.IsNull(r))
                    {
                        dst[dstRow++] = default;
                        validity!.Append(false);
                    }
                    else
                    {
                        dst[dstRow++] = narrow(reader.ReadNonNull(r));
                        if (validity != null)
                            validity.Append(true);
                    }
                }
            }

            ArrowBuffer nullBuffer = validity != null ? validity.Build() : ArrowBuffer.Empty;
            int nullCount = validity != null ? validity.UnsetBitCount : 0;
            return createArray(valuesBuilder.Build(), nullBuffer, totalRows, nullCount);
        }

        private static void AppendUnfilteredValidity(ArrowBuffer.BitmapBuilder validity, IArrowArray src, int count)
        {
            if (src.NullCount == 0)
            {
                validity.AppendRange(true, count);
                return;
            }

            if (src.Offset == 0 && src is Apache.Arrow.Array arrowArray)
            {
                validity.Append(arrowArray.NullBitmapBuffer.Span, count);
                return;
            }

            for (int i = 0; i < count; i++)
                validity.Append(!src.IsNull(i));
        }

        private static IArrowArray CreateEmptyArray(IArrowType dataType)
        {
            return dataType.TypeId switch
            {
                ArrowTypeId.String => new StringArray.Builder().Build(),
                ArrowTypeId.Int8 => new Int8Array.Builder().Build(),
                ArrowTypeId.Int16 => new Int16Array.Builder().Build(),
                ArrowTypeId.Int32 => new Int32Array.Builder().Build(),
                ArrowTypeId.Int64 => new Int64Array.Builder().Build(),
                _ => throw new DatabricksException($"Unsupported native metadata field type: {dataType}"),
            };
        }

        private static int FindFieldIndex(IReadOnlyList<Field> fields, string name)
        {
            for (int i = 0; i < fields.Count; i++)
            {
                if (fields[i].Name == name)
                    return i;
            }
            return -1;
        }

        private static bool IsIntegerType(ArrowTypeId typeId)
            => typeId is ArrowTypeId.Int8 or ArrowTypeId.Int16 or ArrowTypeId.Int32 or ArrowTypeId.Int64;

        private readonly struct IntegerColumnReader
        {
            private readonly IArrowArray _array;
            private readonly Int8Array? _int8;
            private readonly Int16Array? _int16;
            private readonly Int32Array? _int32;
            private readonly Int64Array? _int64;
            private readonly bool _hasNulls;

            internal IntegerColumnReader(IArrowArray array)
            {
                _array = array;
                _int8 = array as Int8Array;
                _int16 = array as Int16Array;
                _int32 = array as Int32Array;
                _int64 = array as Int64Array;
                _hasNulls = array.NullCount > 0;
                if (_int8 == null && _int16 == null && _int32 == null && _int64 == null)
                    throw new DatabricksException($"Expected a native metadata integer, found {array.GetType().Name}");
            }

            internal long ReadNonNull(int row)
            {
                if (_int32 != null) return _int32.Values[row];
                if (_int64 != null) return _int64.Values[row];
                if (_int16 != null) return _int16.Values[row];
                return _int8!.Values[row];
            }

            internal long ReadOrZero(int row)
            {
                if (_hasNulls && _array.IsNull(row))
                    return 0;
                return ReadNonNull(row);
            }
        }

        private readonly struct NonNullIntegerWriter
        {
            private readonly ArrowTypeId _typeId;
            private readonly int _totalRows;
            private readonly ArrowBuffer.Builder<sbyte>? _int8;
            private readonly ArrowBuffer.Builder<short>? _int16;
            private readonly ArrowBuffer.Builder<int>? _int32;
            private readonly ArrowBuffer.Builder<long>? _int64;

            internal NonNullIntegerWriter(ArrowTypeId typeId, int totalRows)
            {
                _typeId = typeId;
                _totalRows = totalRows;
                _int8 = null;
                _int16 = null;
                _int32 = null;
                _int64 = null;

                switch (typeId)
                {
                    case ArrowTypeId.Int8:
                        _int8 = new ArrowBuffer.Builder<sbyte>(totalRows);
                        _int8.Resize(totalRows);
                        break;
                    case ArrowTypeId.Int16:
                        _int16 = new ArrowBuffer.Builder<short>(totalRows);
                        _int16.Resize(totalRows);
                        break;
                    case ArrowTypeId.Int32:
                        _int32 = new ArrowBuffer.Builder<int>(totalRows);
                        _int32.Resize(totalRows);
                        break;
                    case ArrowTypeId.Int64:
                        _int64 = new ArrowBuffer.Builder<long>(totalRows);
                        _int64.Resize(totalRows);
                        break;
                    default:
                        throw new DatabricksException($"Unsupported native metadata field type: {typeId}");
                }
            }

            internal Span<int> Int32Span => _int32 != null ? _int32.Span : Span<int>.Empty;

            internal void Write(int row, long value)
            {
                if (_int32 != null) _int32.Span[row] = checked((int)value);
                else if (_int64 != null) _int64.Span[row] = value;
                else if (_int16 != null) _int16.Span[row] = checked((short)value);
                else _int8!.Span[row] = checked((sbyte)value);
            }

            internal IArrowArray Build()
            {
                return _typeId switch
                {
                    ArrowTypeId.Int8 => new Int8Array(_int8!.Build(), ArrowBuffer.Empty, _totalRows, 0, 0),
                    ArrowTypeId.Int16 => new Int16Array(_int16!.Build(), ArrowBuffer.Empty, _totalRows, 0, 0),
                    ArrowTypeId.Int32 => new Int32Array(_int32!.Build(), ArrowBuffer.Empty, _totalRows, 0, 0),
                    ArrowTypeId.Int64 => new Int64Array(_int64!.Build(), ArrowBuffer.Empty, _totalRows, 0, 0),
                    _ => throw new DatabricksException($"Unsupported native metadata field type: {_typeId}"),
                };
            }
        }

        private sealed class ColumnTypeCache
        {
            private const int TableSize = 64;
            private const int TableMask = TableSize - 1;
            private const int MaxTableEntries = 48;

            private struct Slot
            {
                internal int Hash;
                internal byte[]? Utf8;
                internal ColumnMetadataHelper.ResolvedColumnType Value;
            }

            private readonly Slot[] _slots = new Slot[TableSize];
            private int _count;
            private Dictionary<string, ColumnMetadataHelper.ResolvedColumnType>? _overflow;

            internal ColumnMetadataHelper.ResolvedColumnType GetOrAdd(
                ReadOnlySpan<byte> utf8, StringArray source, int row)
            {
                int hash = HashBytes(utf8);
                int idx = hash & TableMask;
                for (int probe = 0; probe < 8; probe++)
                {
                    ref Slot slot = ref _slots[(idx + probe) & TableMask];
                    if (slot.Utf8 == null)
                    {
                        string typeName = source.GetString(row);
                        if (_count < MaxTableEntries)
                        {
                            ColumnMetadataHelper.ResolvedColumnType resolved = ColumnMetadataHelper.ResolveColumnType(typeName);
                            slot.Hash = hash;
                            slot.Utf8 = utf8.ToArray();
                            slot.Value = resolved;
                            _count++;
                            return resolved;
                        }
                        return GetOrAddOverflow(typeName);
                    }
                    if (slot.Hash == hash && utf8.SequenceEqual(slot.Utf8))
                        return slot.Value;
                }

                return GetOrAddOverflow(source.GetString(row));
            }

            private ColumnMetadataHelper.ResolvedColumnType GetOrAddOverflow(string key)
            {
                _overflow ??= new Dictionary<string, ColumnMetadataHelper.ResolvedColumnType>(StringComparer.Ordinal);
                if (!_overflow.TryGetValue(key, out ColumnMetadataHelper.ResolvedColumnType cached))
                {
                    cached = ColumnMetadataHelper.ResolveColumnType(key);
                    _overflow[key] = cached;
                }
                return cached;
            }

            private static int HashBytes(ReadOnlySpan<byte> bytes)
            {
                unchecked
                {
                    uint hash = 2166136261u;
                    for (int i = 0; i < bytes.Length; i++)
                    {
                        hash ^= bytes[i];
                        hash *= 16777619u;
                    }
                    return (int)hash;
                }
            }
        }
    }
}
