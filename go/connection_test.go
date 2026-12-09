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
	"io"
	"testing"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/stretchr/testify/require"
)

// failingConn is a session on which every call fails with err.
type failingConn struct{ err error }

func (c failingConn) Connect(context.Context) (driver.Conn, error) { return c, nil }
func (c failingConn) Driver() driver.Driver                        { return nil }
func (c failingConn) Prepare(string) (driver.Stmt, error)          { return nil, c.err }
func (c failingConn) Close() error                                 { return nil }
func (c failingConn) Begin() (driver.Tx, error)                    { return nil, c.err }
func (c failingConn) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	return nil, c.err
}

var testErrorHelper = driverbase.ErrorHelper{DriverName: "Databricks", ErrorInspector: DatabricksErrorInspector{}}

func TestSetCurrentCatalogKeepsSQLState(t *testing.T) {
	ctx := context.Background()
	db := sql.OpenDB(failingConn{err: testExecutionError{sqlState: "42704"}})
	defer func() { require.NoError(t, db.Close()) }()
	sqlConn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer func() { require.NoError(t, sqlConn.Close()) }()
	c := &connectionImpl{ConnectionImplBase: driverbase.ConnectionImplBase{ErrorHelper: testErrorHelper}, conn: sqlConn}

	var adbcErr adbc.Error
	require.ErrorAs(t, c.SetCurrentCatalog(ctx, "missing"), &adbcErr)
	require.Equal(t, adbc.StatusNotFound, adbcErr.Code)
	require.Equal(t, [5]byte{'4', '2', '7', '0', '4'}, adbcErr.SqlState)
	require.Contains(t, adbcErr.Msg, "failed to set catalog")
}

// catalogsConn is a session whose queries return the given catalogs.
type catalogsConn struct {
	failingConn

	catalogs []string
}

func (c catalogsConn) Connect(context.Context) (driver.Conn, error) { return c, nil }
func (c catalogsConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return &catalogRows{catalogs: c.catalogs}, nil
}

type catalogRows struct{ catalogs []string }

func (r *catalogRows) Columns() []string { return []string{"catalog"} }
func (r *catalogRows) Close() error      { return nil }
func (r *catalogRows) Next(dest []driver.Value) error {
	if len(r.catalogs) == 0 {
		return io.EOF
	}
	dest[0], r.catalogs = r.catalogs[0], r.catalogs[1:]
	return nil
}

func TestGetCatalogsSucceeds(t *testing.T) {
	ctx := context.Background()
	db := sql.OpenDB(catalogsConn{catalogs: []string{"main", "samples"}})
	defer func() { require.NoError(t, db.Close()) }()
	sqlConn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer func() { require.NoError(t, sqlConn.Close()) }()
	c := &connectionImpl{ConnectionImplBase: driverbase.ConnectionImplBase{ErrorHelper: testErrorHelper}, conn: sqlConn}

	catalogs, err := c.GetCatalogs(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, []string{"main", "samples"}, catalogs)
}
