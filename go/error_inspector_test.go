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
	"fmt"
	"testing"
	"time"

	"github.com/apache/arrow-adbc/go/adbc"
	dbsqlerr "github.com/databricks/databricks-sql-go/v2/errors"
	pkgerrors "github.com/pkg/errors"
	"github.com/stretchr/testify/require"
)

// testExecutionError implements dbsqlerr.DBExecutionError. The real error type
// is private in databricks-sql-go, so it cannot be constructed here.
type testExecutionError struct {
	sqlState string
	cause    error
}

var _ dbsqlerr.DBExecutionError = testExecutionError{}

func (e testExecutionError) Error() string                    { return "test execution error" }
func (e testExecutionError) CorrelationId() string            { return "" }
func (e testExecutionError) ConnectionId() string             { return "" }
func (e testExecutionError) StackTrace() pkgerrors.StackTrace { return nil }
func (e testExecutionError) Cause() error                     { return e.cause }
func (e testExecutionError) Unwrap() error                    { return e.cause }
func (e testExecutionError) IsRetryable() bool                { return false }
func (e testExecutionError) RetryAfter() time.Duration        { return 0 }
func (e testExecutionError) QueryId() string                  { return "" }
func (e testExecutionError) SqlState() string                 { return e.sqlState }

func TestInspectErrorMappedSQLState(t *testing.T) {
	got := DatabricksErrorInspector{}.InspectError(testExecutionError{sqlState: "42P01"}, adbc.StatusInternal)
	require.Equal(t, adbc.StatusNotFound, got.Code)
	require.Equal(t, [5]byte{'4', '2', 'P', '0', '1'}, got.SqlState)
	require.Equal(t, "test execution error", got.Msg)
}

func TestInspectErrorUnresolvedColumn(t *testing.T) {
	err := testExecutionError{sqlState: "42703"}
	require.Equal(t, adbc.StatusInvalidArgument,
		DatabricksErrorInspector{}.InspectError(err, adbc.StatusInternal).Code)
	require.Equal(t, adbc.StatusAlreadyExists,
		DatabricksErrorInspector{ingest: true}.InspectError(err, adbc.StatusInternal).Code)
}

func TestInspectErrorUnmappedSQLStateKeepsDefault(t *testing.T) {
	got := DatabricksErrorInspector{}.InspectError(testExecutionError{sqlState: "22012"}, adbc.StatusInternal)
	require.Equal(t, adbc.StatusInternal, got.Code)
	require.Equal(t, [5]byte{'2', '2', '0', '1', '2'}, got.SqlState)
}

func TestInspectErrorNoSQLStateKeepsDefault(t *testing.T) {
	got := DatabricksErrorInspector{}.InspectError(testExecutionError{}, adbc.StatusInternal)
	require.Equal(t, adbc.StatusInternal, got.Code)
	require.Equal(t, [5]byte{}, got.SqlState)

	got = DatabricksErrorInspector{}.InspectError(errors.New("plain"), adbc.StatusInternal)
	require.Equal(t, adbc.StatusInternal, got.Code)
}

func TestInspectErrorWrapperWithoutSQLState(t *testing.T) {
	wrapped := fmt.Errorf("outer: %w", testExecutionError{cause: testExecutionError{sqlState: "42P01"}})
	got := DatabricksErrorInspector{}.InspectError(wrapped, adbc.StatusInternal)
	require.Equal(t, adbc.StatusNotFound, got.Code)
	require.Equal(t, [5]byte{'4', '2', 'P', '0', '1'}, got.SqlState)
}

// databricks-sql-go returns an execution error without a SQLSTATE whose cause is
// the context error.
func TestInspectErrorContextDone(t *testing.T) {
	got := DatabricksErrorInspector{}.InspectError(testExecutionError{cause: context.Canceled}, adbc.StatusInternal)
	require.Equal(t, adbc.StatusCancelled, got.Code)

	got = DatabricksErrorInspector{}.InspectError(fmt.Errorf("poll: %w", context.DeadlineExceeded), adbc.StatusInternal)
	require.Equal(t, adbc.StatusTimeout, got.Code)
}

func TestInspectErrorLostSession(t *testing.T) {
	for _, msg := range []string{
		"failed to execute query: Invalid SessionHandle: SessionHandle [064d3405]",
		"[INVALID_HANDLE.SESSION_CHANGED] The existing Spark server driver instance has restarted.",
	} {
		t.Run(msg, func(t *testing.T) {
			err := fmt.Errorf("%s: %w", msg, testExecutionError{sqlState: "HY000"})
			got := DatabricksErrorInspector{}.InspectError(err, adbc.StatusInternal)
			require.Equal(t, adbc.StatusIO, got.Code)
			require.Equal(t, [5]byte{'0', '8', '0', '0', '3'}, got.SqlState)
			require.Contains(t, got.Msg, msg)
		})
	}
}

// databricks-sql-go reports INVALID_HANDLE_STATUS as a plain error and wraps a
// lost session in driver.ErrBadConn, both without a SQLSTATE. database/sql then
// closes the Conn, so the next call on it returns sql.ErrConnDone.
func TestInspectErrorLostSessionWithoutSQLState(t *testing.T) {
	for _, err := range []error{
		errors.New("thrift: invalid handle"),
		fmt.Errorf("failed to fetch results: %w", driver.ErrBadConn),
		fmt.Errorf("failed to execute query: %w", sql.ErrConnDone),
	} {
		got := DatabricksErrorInspector{}.InspectError(err, adbc.StatusInternal)
		require.Equal(t, adbc.StatusIO, got.Code, err.Error())
		require.Equal(t, [5]byte{'0', '8', '0', '0', '3'}, got.SqlState, err.Error())
	}
}

// A missing operation leaves the session usable, so it keeps its own status.
func TestInspectErrorLostOperationIsNotLostSession(t *testing.T) {
	for _, msg := range []string{
		"failed to fetch results: Invalid OperationHandle: OperationHandle [01f0]",
		"[INVALID_HANDLE.OPERATION_NOT_FOUND] The operation was not found.",
	} {
		got := DatabricksErrorInspector{}.InspectError(
			fmt.Errorf("%s: %w", msg, testExecutionError{sqlState: "HY000"}), adbc.StatusInternal)
		require.Equal(t, adbc.StatusInternal, got.Code, msg)
		require.Equal(t, [5]byte{'H', 'Y', '0', '0', '0'}, got.SqlState, msg)
	}
}

// A cancel or a specific SQLSTATE is kept even when the message mentions a
// handle, for example a query or table name that contains the text.
func TestInspectErrorLostSessionDoesNotOverride(t *testing.T) {
	marker := "Invalid SessionHandle"
	got := DatabricksErrorInspector{}.InspectError(
		fmt.Errorf("%s: %w", marker, testExecutionError{sqlState: "42P01"}), adbc.StatusInternal)
	require.Equal(t, adbc.StatusNotFound, got.Code)
	require.Equal(t, [5]byte{'4', '2', 'P', '0', '1'}, got.SqlState)

	got = DatabricksErrorInspector{}.InspectError(
		fmt.Errorf("%s: %w", marker, testExecutionError{cause: context.Canceled}), adbc.StatusInternal)
	require.Equal(t, adbc.StatusCancelled, got.Code)
}
