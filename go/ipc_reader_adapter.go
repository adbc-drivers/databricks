// Copyright (c) 2025-2026 ADBC Drivers Contributors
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

package databricks

import (
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"sync/atomic"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	dbsqlrows "github.com/databricks/databricks-sql-go/v2/rows"
)

// MetadataKeyDatabricksQueryID is the result schema metadata key holding the ID
// Databricks assigned to the query, as listed in system.query.history.
const MetadataKeyDatabricksQueryID = "DATABRICKS:query_id"

// arrowReaderAdapter reads Arrow batches from both the Thrift and kernel backends.
type arrowReaderAdapter struct {
	rows          driver.Rows
	batches       dbsqlrows.ArrowBatchIterator
	pending       arrow.RecordBatch
	currentRecord arrow.RecordBatch
	schema        *arrow.Schema
	refCount      atomic.Int64
	err           error
	errorHelper   driverbase.ErrorHelper
	done          bool
	closed        bool
}

var _ array.RecordReader = (*arrowReaderAdapter)(nil)

func newArrowReaderAdapter(ctx context.Context, rows driver.Rows, errorHelper driverbase.ErrorHelper, queryID string) (array.RecordReader, error) {
	arrowRows, ok := rows.(dbsqlrows.Rows)
	if !ok {
		return nil, errorHelper.Errorf(adbc.StatusInternal, "rows do not support Arrow results")
	}

	batches, err := arrowRows.GetArrowBatches(ctx)
	if err != nil {
		return nil, errorHelper.WrapInternal(err, "failed to get Arrow batches")
	}
	reader := &arrowReaderAdapter{batches: batches, errorHelper: errorHelper}
	reader.refCount.Store(1)

	// Prefer the actual batch schema over inferred result metadata. Keep the
	// first batch pending so Schema is available before the caller invokes Next.
	if reader.Next() {
		reader.schema = reader.currentRecord.Schema()
		reader.pending, reader.currentRecord = reader.currentRecord, nil
	} else if reader.err != nil {
		err = reader.err
	} else {
		reader.schema, err = batches.Schema()
	}
	if err == nil && reader.schema == nil {
		err = errors.New("arrow batch iterator returned a nil schema")
	}
	if err != nil {
		// The caller still owns rows if construction fails.
		reader.Release()
		return nil, errorHelper.WrapInternal(err, "failed to initialize Arrow batch reader")
	}
	if queryID != "" {
		meta := reader.schema.Metadata().ToMap()
		meta[MetadataKeyDatabricksQueryID] = queryID
		md := arrow.MetadataFrom(meta)
		reader.schema = arrow.NewSchema(reader.schema.Fields(), &md)
	}
	reader.rows = rows
	return reader, nil
}

func (r *arrowReaderAdapter) Schema() *arrow.Schema {
	return r.schema
}

func (r *arrowReaderAdapter) Next() bool {
	if r.currentRecord != nil {
		r.currentRecord.Release()
		r.currentRecord = nil
	}
	if r.closed || r.done {
		return false
	}
	if r.pending != nil {
		r.currentRecord, r.pending = r.pending, nil
		return true
	}
	for r.batches.HasNext() {
		record, err := r.batches.Next()
		if err == nil && record == nil {
			err = errors.New("arrow batch iterator returned a nil record")
		}
		if err != nil {
			if record != nil {
				record.Release()
			}
			if errors.Is(err, io.EOF) {
				// Thrift can exhaust an empty IPC batch while later batches remain.
				continue
			}
			r.err = r.errorHelper.WrapInternal(err, "failed to fetch the next batch")
			r.done = true
			return false
		}

		// Thrift's record wrapper clears itself on Release, even after Retain.
		// Own a record wrapper so callers can retain batches across Next/Release.
		// NewRecordBatch shares the arrays without copying their buffers.
		r.currentRecord = array.NewRecordBatch(record.Schema(), record.Columns(), record.NumRows())
		record.Release()
		return true
	}
	r.done = true
	return false
}

func (r *arrowReaderAdapter) Record() arrow.RecordBatch {
	return r.currentRecord
}

func (r *arrowReaderAdapter) RecordBatch() arrow.RecordBatch {
	return r.currentRecord
}

func (r *arrowReaderAdapter) Retain() {
	r.refCount.Add(1)
}

func (r *arrowReaderAdapter) Release() {
	if r.refCount.Add(-1) == 0 {
		r.closed = true
		if r.currentRecord != nil {
			r.currentRecord.Release()
			r.currentRecord = nil
		}
		if r.pending != nil {
			r.pending.Release()
			r.pending = nil
		}
		r.batches.Close()
		r.batches = nil
		// Thrift requires rows to be closed separately. Kernel's iterator also
		// closes its rows, whose Close method is idempotent.
		if r.rows != nil {
			r.err = errors.Join(r.err, r.rows.Close())
			r.rows = nil
		}
	}
}

func (r *arrowReaderAdapter) Err() error {
	return r.err
}
