// Copyright (c) 2025 ADBC Drivers Contributors
//
// This file has been modified from its original version, which is
// under the Apache License:
//
// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

// This file tests internal IPC reader implementation.
// It uses package databricks (not databricks_test) to access unexported functions.
// For public API tests, see ipc_public_test.go and other *_test.go files.

package databricks

import (
	"bytes"
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"testing"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	dbsqlrows "github.com/databricks/databricks-sql-go/rows"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// mockIPCStreamIterator implements dbsqlrows.ArrowIPCStreamIterator for testing
type mockIPCStreamIterator struct {
	streams [][]byte
	index   int
	schema  []byte
	err     error // returned once the streams run out
}

func (m *mockIPCStreamIterator) Next() (io.Reader, error) {
	if m.index >= len(m.streams) && m.err != nil {
		return nil, m.err
	}
	if m.index >= len(m.streams) {
		return nil, io.EOF
	}
	stream := m.streams[m.index]
	m.index++
	return bytes.NewReader(stream), nil
}

func (m *mockIPCStreamIterator) HasNext() bool {
	return m.index < len(m.streams) || m.err != nil
}

func (m *mockIPCStreamIterator) Close() {
	// Nothing to close
}

func (m *mockIPCStreamIterator) SchemaBytes() ([]byte, error) {
	return m.schema, nil
}

// mockRows implements the subset of dbsqlrows.Rows needed for testing
type mockRows struct {
	iterator dbsqlrows.ArrowIPCStreamIterator
}

func (m *mockRows) GetArrowIPCStreams(ctx context.Context) (dbsqlrows.ArrowIPCStreamIterator, error) {
	return m.iterator, nil
}

func (m *mockRows) GetArrowBatches(ctx context.Context) (dbsqlrows.ArrowBatchIterator, error) {
	return nil, nil // Not used in our tests
}

func (m *mockRows) Columns() []string {
	panic("not implemented")
}

func (m *mockRows) Next(dest []driver.Value) error {
	panic("not implemented")
}

func (m *mockRows) Close() error {
	return nil
}

// TestIPCReaderAdapter tests the IPC reader adapter with mock data
func TestIPCReaderAdapter(t *testing.T) {
	mem := memory.NewGoAllocator()

	// Create a simple schema
	schema := arrow.NewSchema(
		[]arrow.Field{
			{Name: "id", Type: arrow.PrimitiveTypes.Int64},
			{Name: "name", Type: arrow.BinaryTypes.String},
		},
		nil,
	)

	// Create test data
	builder := array.NewRecordBuilder(mem, schema)
	defer builder.Release()

	builder.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}, nil)
	builder.Field(1).(*array.StringBuilder).AppendValues([]string{"alice", "bob", "charlie"}, nil)

	record := builder.NewRecordBatch()
	defer record.Release()

	// Serialize to IPC format
	var buf bytes.Buffer
	writer := ipc.NewWriter(&buf, ipc.WithSchema(schema))
	err := writer.Write(record)
	require.NoError(t, err)
	err = writer.Close()
	require.NoError(t, err)

	ipcData := buf.Bytes()

	// Create schema bytes
	var schemaBuf bytes.Buffer
	schemaWriter := ipc.NewWriter(&schemaBuf, ipc.WithSchema(schema))
	err = schemaWriter.Close()
	require.NoError(t, err)
	schemaBytes := schemaBuf.Bytes()

	// Create mock iterator
	mockIterator := &mockIPCStreamIterator{
		streams: [][]byte{ipcData},
		schema:  schemaBytes,
	}

	// Create mock rows
	mockRows := &mockRows{
		iterator: mockIterator,
	}

	// Test the IPC reader adapter
	ctx := context.Background()
	reader, err := newIPCReaderAdapter(ctx, mockRows, driverbase.ErrorHelper{}, "")
	require.NoError(t, err)
	defer reader.Release()

	// Verify schema
	readerSchema := reader.Schema()
	assert.Equal(t, 2, len(readerSchema.Fields()))
	assert.Equal(t, "id", readerSchema.Field(0).Name)
	assert.Equal(t, "name", readerSchema.Field(1).Name)

	// Read data
	hasData := reader.Next()
	assert.True(t, hasData)

	readRecord := reader.RecordBatch()
	assert.Equal(t, int64(3), readRecord.NumRows())

	// Verify values
	idCol := readRecord.Column(0).(*array.Int64)
	nameCol := readRecord.Column(1).(*array.String)

	assert.Equal(t, int64(1), idCol.Value(0))
	assert.Equal(t, int64(2), idCol.Value(1))
	assert.Equal(t, int64(3), idCol.Value(2))

	assert.Equal(t, "alice", nameCol.Value(0))
	assert.Equal(t, "bob", nameCol.Value(1))
	assert.Equal(t, "charlie", nameCol.Value(2))

	// No more data
	hasData = reader.Next()
	assert.False(t, hasData)
}

// TestIPCReaderAdapterMultipleStreams tests handling multiple IPC streams
func TestIPCReaderAdapterMultipleStreams(t *testing.T) {
	mem := memory.NewGoAllocator()

	// Create schema
	schema := arrow.NewSchema(
		[]arrow.Field{
			{Name: "value", Type: arrow.PrimitiveTypes.Int32},
		},
		nil,
	)

	// Create multiple batches
	var streams [][]byte
	totalRows := 0

	for i := range 3 {
		builder := array.NewRecordBuilder(mem, schema)

		// Each batch has different data
		start := i * 100
		values := make([]int32, 100)
		for j := range 100 {
			values[j] = int32(start + j)
		}
		builder.Field(0).(*array.Int32Builder).AppendValues(values, nil)

		record := builder.NewRecordBatch()

		// Serialize to IPC
		var buf bytes.Buffer
		writer := ipc.NewWriter(&buf, ipc.WithSchema(schema))
		err := writer.Write(record)
		require.NoError(t, err)
		err = writer.Close()
		require.NoError(t, err)

		streams = append(streams, buf.Bytes())
		totalRows += 100

		record.Release()
		builder.Release()
	}

	var schemaBuf bytes.Buffer
	schemaWriter := ipc.NewWriter(&schemaBuf, ipc.WithSchema(schema))
	err := schemaWriter.Close()
	require.NoError(t, err)
	schemaBytes := schemaBuf.Bytes()

	// Create mock iterator
	mockIterator := &mockIPCStreamIterator{
		streams: streams,
		schema:  schemaBytes,
	}

	// Create mock rows
	mockRows := &mockRows{
		iterator: mockIterator,
	}

	// Test the adapter
	ctx := context.Background()
	reader, err := newIPCReaderAdapter(ctx, mockRows, driverbase.ErrorHelper{}, "")
	require.NoError(t, err)
	defer reader.Release()

	// Read all batches
	rowCount := 0
	batchCount := 0

	for reader.Next() {
		record := reader.RecordBatch()
		rowCount += int(record.NumRows())
		batchCount++

		// Verify first value of each batch
		valueCol := record.Column(0).(*array.Int32)
		expectedFirst := int32((batchCount - 1) * 100)
		assert.Equal(t, expectedFirst, valueCol.Value(0))
	}

	assert.Equal(t, 3, batchCount)
	assert.Equal(t, 300, rowCount)
}

func TestIPCReaderAdapterInspectsFetchErrors(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int32}}, nil)
	var stream bytes.Buffer
	writer := ipc.NewWriter(&stream, ipc.WithSchema(schema))
	builder := array.NewRecordBuilder(memory.NewGoAllocator(), schema)
	builder.Field(0).(*array.Int32Builder).Append(1)
	record := builder.NewRecordBatch()
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Close())
	record.Release()
	builder.Release()

	errorHelper := driverbase.ErrorHelper{ErrorInspector: DatabricksErrorInspector{}}
	status := func(err error) adbc.Status {
		var adbcErr adbc.Error
		require.True(t, errors.As(err, &adbcErr), "not an ADBC error: %v", err)
		return adbcErr.Code
	}

	t.Run("first batch", func(t *testing.T) {
		rows := &mockRows{iterator: &mockIPCStreamIterator{err: context.Canceled}}
		_, err := newIPCReaderAdapter(context.Background(), rows, errorHelper, "")
		assert.Equal(t, adbc.StatusCancelled, status(err))
	})

	t.Run("later batch", func(t *testing.T) {
		iterator := &mockIPCStreamIterator{streams: [][]byte{stream.Bytes()}, err: context.DeadlineExceeded}
		reader, err := newIPCReaderAdapter(context.Background(), &mockRows{iterator: iterator}, errorHelper, "")
		require.NoError(t, err)
		defer reader.Release()
		for reader.Next() {
		}
		assert.Equal(t, adbc.StatusTimeout, status(reader.Err()))
	})
}

// TestIPCReaderAdapterStreamErrors checks that a stream that fails part way
// reports an error instead of ending the results early, and that an empty
// stream does not end them either.
func TestIPCReaderAdapterStreamErrors(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int32}}, nil)
	writeStream := func(values ...int32) []byte {
		var stream bytes.Buffer
		writer := ipc.NewWriter(&stream, ipc.WithSchema(schema))
		for _, v := range values {
			builder := array.NewRecordBuilder(memory.NewGoAllocator(), schema)
			builder.Field(0).(*array.Int32Builder).Append(v)
			record := builder.NewRecordBatch()
			require.NoError(t, writer.Write(record))
			record.Release()
			builder.Release()
		}
		require.NoError(t, writer.Close())
		return stream.Bytes()
	}
	read := func(streams ...[]byte) ([]int32, error) {
		iterator := &mockIPCStreamIterator{streams: streams}
		reader, err := newIPCReaderAdapter(context.Background(), &mockRows{iterator: iterator}, driverbase.ErrorHelper{}, "")
		require.NoError(t, err)
		defer reader.Release()
		var values []int32
		for reader.Next() {
			col := reader.RecordBatch().Column(0).(*array.Int32)
			for i := range col.Len() {
				values = append(values, col.Value(i))
			}
		}
		return values, reader.Err()
	}

	t.Run("truncated stream", func(t *testing.T) {
		full := writeStream(1, 2)
		// Cut the stream inside its second batch.
		truncated := full[:len(full)-20]
		values, err := read(truncated, writeStream(3))
		require.Error(t, err)
		assert.Equal(t, []int32{1}, values)
	})

	t.Run("empty stream", func(t *testing.T) {
		values, err := read(writeStream(1), writeStream(), writeStream(2))
		require.NoError(t, err)
		assert.Equal(t, []int32{1, 2}, values)
	})
}
