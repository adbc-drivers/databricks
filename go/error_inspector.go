// Copyright (c) 2026 ADBC Drivers Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//         http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package databricks

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"slices"
	"strings"

	"github.com/apache/arrow-adbc/go/adbc"
	dbsqlerr "github.com/databricks/databricks-sql-go/v2/errors"
)

// sqlStateStatuses maps the SQLSTATEs that identify a missing or existing object to ADBC statuses.
var sqlStateStatuses = map[string]adbc.Status{
	"42P01": adbc.StatusNotFound,      // TABLE_OR_VIEW_NOT_FOUND
	"42704": adbc.StatusNotFound,      // SCHEMA_NOT_FOUND, NO_SUCH_CATALOG_EXCEPTION
	"42883": adbc.StatusNotFound,      // UNRESOLVED_ROUTINE
	"42P07": adbc.StatusAlreadyExists, // TABLE_OR_VIEW_ALREADY_EXISTS
}

// lostSessionMarkers are the Thrift and error-class forms of a session the server no longer knows,
// as after a cluster restart. A missing operation alone leaves the session usable, so it is not one:
// https://docs.databricks.com/aws/en/error-messages/invalid-handle-error-class
var lostSessionMarkers = []string{
	"Invalid SessionHandle",
	// databricks-sql-go's form of TStatusCode_INVALID_HANDLE_STATUS. It drops the server message,
	// so a lost session that fails at the Thrift status has no other form.
	"thrift: invalid handle",
	"[INVALID_HANDLE.SESSION_",
}

type DatabricksErrorInspector struct {
	ingest bool
}

// InspectError maps Databricks execution errors to ADBC errors and preserves SQLSTATE.
func (d DatabricksErrorInspector) InspectError(err error, defaultStatus adbc.Status) adbc.Error {
	adbcErr := adbc.Error{Code: defaultStatus, Msg: err.Error()}
	// database/sql closes a Conn whose Raw call returns ErrBadConn, so later calls get ErrConnDone.
	lostSession := errors.Is(err, driver.ErrBadConn) || errors.Is(err, sql.ErrConnDone) || slices.ContainsFunc(lostSessionMarkers,
		func(marker string) bool { return strings.Contains(adbcErr.Msg, marker) })
	switch {
	case errors.Is(err, context.Canceled):
		adbcErr.Code = adbc.StatusCancelled
	case errors.Is(err, context.DeadlineExceeded):
		adbcErr.Code = adbc.StatusTimeout
	}
	var executionErr dbsqlerr.DBExecutionError
	for errors.As(err, &executionErr) {
		if sqlState := executionErr.SqlState(); sqlState != "" {
			copy(adbcErr.SqlState[:], sqlState)
			if status, ok := sqlStateStatuses[sqlState]; ok {
				adbcErr.Code = status
			}
			if sqlState == "42703" { // UNRESOLVED_COLUMN
				adbcErr.Code = adbc.StatusInvalidArgument
				if d.ingest {
					// A missing destination column means the existing table's
					// schema conflicts with the ingest input.
					adbcErr.Code = adbc.StatusAlreadyExists
				}
			}
			break
		}
		// A wrapper may have no SQLSTATE even when its cause has one.
		err = errors.Unwrap(executionErr)
	}
	// A lost session fails every later query on this connection, so 08003 tells the caller to open
	// a new one. The server reports it as HY000 or not at all; a cancel or a specific SQLSTATE wins.
	generic := adbcErr.SqlState == [5]byte{} || string(adbcErr.SqlState[:]) == "HY000"
	if lostSession && generic && adbcErr.Code != adbc.StatusCancelled && adbcErr.Code != adbc.StatusTimeout {
		adbcErr.Code = adbc.StatusIO
		copy(adbcErr.SqlState[:], "08003")
	}
	return adbcErr
}
