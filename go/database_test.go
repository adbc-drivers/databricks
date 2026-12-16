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
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-adbc/go/adbc"
	dbsql "github.com/databricks/databricks-sql-go/v2"
	"github.com/stretchr/testify/require"
)

func TestResolveConnectionDSN(t *testing.T) {
	tests := []struct {
		name, dsn, expected string
	}{
		{
			name:     "preserve kernel selection",
			dsn:      "localhost:443/sql/1.0/warehouses/test?useKernel=true",
			expected: "https://localhost:443/sql/1.0/warehouses/test?useArrowNativeDecimal=true&useKernel=true",
		},
		{
			name:     "native decimals by default",
			dsn:      "localhost:443/sql/1.0/warehouses/test",
			expected: "https://localhost:443/sql/1.0/warehouses/test?useArrowNativeDecimal=true",
		},
		{
			name:     "preserve explicit disabled option",
			dsn:      "https://localhost:443/sql/1.0/warehouses/test?useArrowNativeDecimal=false",
			expected: "https://localhost:443/sql/1.0/warehouses/test?useArrowNativeDecimal=false",
		},
		{
			name:     "preserve explicit enabled option and HTTP",
			dsn:      "http://localhost:80/sql/1.0/warehouses/test?useArrowNativeDecimal=true",
			expected: "http://localhost:80/sql/1.0/warehouses/test?useArrowNativeDecimal=true",
		},
		{
			name:     "preserve authentication and encoded parameters",
			dsn:      "token:test-token@localhost:443/sql/1.0/warehouses/test?schema=a%2Bb&catalog=main",
			expected: "https://token:test-token@localhost:443/sql/1.0/warehouses/test?catalog=main&schema=a%2Bb&useArrowNativeDecimal=true",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			database := &databaseImpl{uri: test.dsn}
			dsn, err := database.resolveConnectionDSN()
			require.NoError(t, err)
			require.Equal(t, test.expected, dsn)
			require.Equal(t, test.dsn, database.uri)
		})
	}
}

func TestUseKernelOption(t *testing.T) {
	ctx := context.Background()
	db := &databaseImpl{}
	value, err := db.GetOption(ctx, OptionUseKernel)
	require.NoError(t, err)
	require.Equal(t, "false", value)
	require.NoError(t, db.SetOption(ctx, OptionUseKernel, "true"))
	value, err = db.GetOption(ctx, OptionUseKernel)
	require.NoError(t, err)
	require.Equal(t, "true", value)
	requireADBCStatus(t, db.SetOption(ctx, OptionUseKernel, "invalid"), adbc.StatusInvalidArgument)
	require.True(t, db.useKernel)
	require.NoError(t, db.SetOption(ctx, OptionUseKernel, "false"))
	require.False(t, db.useKernel)
}

func TestResolveConnectionDSNRejectsInvalidURIs(t *testing.T) {
	for _, dsn := range []string{
		"localhost:443/%zz",
		"localhost:443/sql/1.0/warehouses/test?schema=%zz",
	} {
		t.Run(dsn, func(t *testing.T) {
			database := &databaseImpl{uri: dsn}
			_, err := database.resolveConnectionDSN()
			requireADBCStatus(t, err, adbc.StatusInvalidArgument)
		})
	}
}

// Without databricks.query.retry_count the driver adds no retry option, so
// databricks-sql-go keeps its default retries; 0 turns them off.
func TestQueryRetryCountUnsetKeepsSDKDefault(t *testing.T) {
	newDB := func() *databaseImpl {
		return &databaseImpl{
			serverHostname: "example.cloud.databricks.com",
			httpPath:       "/sql/1.0/warehouses/abc",
			accessToken:    "token",
		}
	}

	unset, err := newDB().resolveConnectionOptions()
	require.NoError(t, err)

	got, err := newDB().GetOption(context.Background(), OptionQueryRetryCount)
	require.NoError(t, err)
	require.Equal(t, "4", got)

	db := newDB()
	require.NoError(t, db.SetOption(context.Background(), OptionQueryRetryCount, "0"))
	explicit, err := db.resolveConnectionOptions()
	require.NoError(t, err)
	got, err = db.GetOption(context.Background(), OptionQueryRetryCount)
	require.NoError(t, err)
	require.Equal(t, "0", got)

	require.Len(t, explicit, len(unset)+1)
}

func TestUserAgentOption(t *testing.T) {
	ctx := context.Background()
	newDB := func() *databaseImpl {
		return &databaseImpl{
			serverHostname: "example.cloud.databricks.com",
			httpPath:       "/sql/1.0/warehouses/abc",
			accessToken:    "token",
		}
	}

	without, err := newDB().resolveConnectionOptions()
	require.NoError(t, err)
	require.False(t, hasConnOption(without, dbsql.WithUserAgentEntry("")))

	db := newDB()
	require.NoError(t, db.SetOption(ctx, OptionUserAgent, "dbt"))
	got, err := db.GetOption(ctx, OptionUserAgent)
	require.NoError(t, err)
	require.Equal(t, "dbt", got)

	with, err := db.resolveConnectionOptions()
	require.NoError(t, err)
	require.True(t, hasConnOption(with, dbsql.WithUserAgentEntry("")))
}

// hasConnOption reports whether opts holds an option built by the same
// databricks-sql-go constructor as want: options from one constructor share
// its code pointer, whatever value they carry.
func hasConnOption(opts []dbsql.ConnOption, want dbsql.ConnOption) bool {
	target := reflect.ValueOf(want).Pointer()
	for _, opt := range opts {
		if reflect.ValueOf(opt).Pointer() == target {
			return true
		}
	}
	return false
}

func newSessionParamDatabase() *databaseImpl {
	return &databaseImpl{
		serverHostname: "example.cloud.databricks.com",
		httpPath:       "/sql/1.0/warehouses/abc",
		accessToken:    "token",
	}
}

func TestSessionParamOptions(t *testing.T) {
	ctx := context.Background()
	db := newSessionParamDatabase()

	require.NoError(t, db.SetOption(ctx, OptionSessionParamPrefix+"ansi_mode", "false"))
	got, err := db.GetOption(ctx, OptionSessionParamPrefix+"ansi_mode")
	require.NoError(t, err)
	require.Equal(t, "false", got)

	_, err = db.GetOption(ctx, OptionSessionParamPrefix+"timezone")
	requireADBCStatus(t, err, adbc.StatusNotFound)

	err = db.SetOption(ctx, OptionSessionParamPrefix, "x")
	requireADBCStatus(t, err, adbc.StatusInvalidArgument)

	err = db.SetOption(ctx, OptionSessionParamPrefix+"ANSI_MODE", "true")
	requireADBCStatus(t, err, adbc.StatusInvalidArgument)
	require.NoError(t, db.SetOption(ctx, OptionSessionParamPrefix+"ansi_mode", "true"))
}

// Query tags replace a QUERY_TAGS session parameter whatever its case, and
// building the connector does not change the parameters that are set.
func TestSessionParamsWithQueryTags(t *testing.T) {
	ctx := context.Background()
	db := newSessionParamDatabase()
	require.NoError(t, db.SetOption(ctx, OptionSessionParamPrefix+"ansi_mode", "false"))
	require.NoError(t, db.SetOption(ctx, OptionSessionParamPrefix+"query_tags", "team:raw"))
	require.NoError(t, db.SetOption(ctx, OptionQueryTagPrefix+"team", "data"))

	require.Equal(t, map[string]string{"ansi_mode": "false"}, db.resolveSessionParams())

	opts, err := db.resolveConnectionOptions()
	require.NoError(t, err)
	connector, err := dbsql.NewConnector(opts...)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"ansi_mode": "false", "QUERY_TAGS": "team:data"}, connectorSessionParams(connector))
	_, err = db.GetOption(ctx, OptionSessionParamPrefix+"QUERY_TAGS")
	requireADBCStatus(t, err, adbc.StatusNotFound)
	got, err := db.GetOption(ctx, OptionSessionParamPrefix+"query_tags")
	require.NoError(t, err)
	require.Equal(t, "team:raw", got)
}

// connectorSessionParams reads the session parameters a connector will send.
// databricks-sql-go keeps its config in an internal package, so read it by
// reflection.
func connectorSessionParams(c driver.Connector) map[string]string {
	params := reflect.ValueOf(c).Elem().FieldByName("cfg").Elem().FieldByName("SessionParams")
	out := make(map[string]string, params.Len())
	for it := params.MapRange(); it.Next(); {
		out[it.Key().String()] = it.Value().String()
	}
	return out
}

// newPoolTestDatabase sets the options for a pool that can be created without
// a workspace; the tests replace the ping, which is where the login happens.
func newPoolTestDatabase(t *testing.T) *databaseImpl {
	db := &databaseImpl{}
	require.NoError(t, db.SetOptions(context.Background(), map[string]string{
		OptionServerHostname: "example.cloud.databricks.com",
		OptionHTTPPath:       "/sql/1.0/warehouses/abc",
		OptionAccessToken:    "token",
	}))
	return db
}

// Concurrent callers share one start-up, and the pool is reused until an
// option changes.
func TestGetOrCreatePoolStartsOnce(t *testing.T) {
	ctx := context.Background()
	db := newPoolTestDatabase(t)
	t.Cleanup(func() { _ = db.Close(ctx) })

	var pings atomic.Int32
	release := make(chan struct{})
	ping := func(*sql.DB, context.Context) error {
		pings.Add(1)
		<-release
		return nil
	}

	const callers = 5
	pools := make([]*sql.DB, callers)
	errs := make([]error, callers)
	var wg sync.WaitGroup
	for i := range callers {
		wg.Go(func() {
			var done func()
			pools[i], done, errs[i] = db.getOrCreatePool(ctx, ping)
			if done != nil {
				done()
			}
		})
	}
	// Let the callers reach the start-up before it ends.
	time.Sleep(50 * time.Millisecond)
	close(release)
	wg.Wait()

	for i := range callers {
		require.NoError(t, errs[i])
		require.Same(t, pools[0], pools[i])
	}
	require.EqualValues(t, 1, pings.Load())

	again, done, err := db.getOrCreatePool(ctx, ping)
	require.NoError(t, err)
	done()
	require.Same(t, pools[0], again)
	require.EqualValues(t, 1, pings.Load())

	require.NoError(t, db.SetOption(ctx, OptionCatalog, "main"))
	next, done, err := db.getOrCreatePool(ctx, ping)
	require.NoError(t, err)
	done()
	require.NotSame(t, pools[0], next)
	require.EqualValues(t, 2, pings.Load())
}

// A start-up in progress does not block the options. A caller waiting for it,
// or a Close, gives up when its context ends, and a Close after it ends closes
// the new pool.
func TestGetOrCreatePoolWhileStarting(t *testing.T) {
	ctx := context.Background()
	db := newPoolTestDatabase(t)

	started := make(chan struct{})
	release := make(chan struct{})
	ping := func(*sql.DB, context.Context) error {
		close(started)
		<-release
		return nil
	}
	first := make(chan error, 1)
	go func() {
		_, done, err := db.getOrCreatePool(ctx, ping)
		if done != nil {
			done()
		}
		first <- err
	}()
	<-started

	require.NoError(t, db.SetOption(ctx, OptionCatalog, "main"))
	got, err := db.GetOption(ctx, OptionCatalog)
	require.NoError(t, err)
	require.Equal(t, "main", got)

	waitCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	_, _, err = db.getOrCreatePool(waitCtx, ping)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorIs(t, db.Close(waitCtx), context.DeadlineExceeded)

	close(release)
	require.NoError(t, <-first)
	require.NoError(t, db.Close(ctx))
	require.Nil(t, db.pool.db)
}

// A pool replaced after an option change is closed only once the callers that
// got it have their connections, so an Open in progress never gets a closed
// pool.
func TestGetOrCreatePoolKeepsReplacedPoolForCallers(t *testing.T) {
	ctx := context.Background()
	db := newPoolTestDatabase(t)
	t.Cleanup(func() { _ = db.Close(ctx) })
	ping := func(*sql.DB, context.Context) error { return nil }

	_, releaseFirst, err := db.getOrCreatePool(ctx, ping)
	require.NoError(t, err)

	require.NoError(t, db.SetOption(ctx, OptionCatalog, "main"))
	replaced := make(chan struct{})
	go func() {
		_, release, err := db.getOrCreatePool(ctx, ping)
		if release != nil {
			release()
		}
		require.NoError(t, err)
		close(replaced)
	}()

	select {
	case <-replaced:
		t.Fatal("the old pool was closed while a caller still held it")
	case <-time.After(50 * time.Millisecond):
	}
	releaseFirst()
	<-replaced
}

// sessionConnector counts the sessions a pool opens.
type sessionConnector struct{ opened atomic.Int32 }

func (c *sessionConnector) Connect(context.Context) (driver.Conn, error) {
	c.opened.Add(1)
	return sessionConn{}, nil
}

func (c *sessionConnector) Driver() driver.Driver { return nil }

type sessionConn struct{}

func (sessionConn) Prepare(string) (driver.Stmt, error) { return nil, driver.ErrSkip }
func (sessionConn) Close() error                        { return nil }
func (sessionConn) Begin() (driver.Tx, error)           { return nil, driver.ErrSkip }

// A connection closed after USE CATALOG must not hand its session to the next
// connection.
func TestPoolDoesNotReuseSessions(t *testing.T) {
	ctx := context.Background()
	connector := &sessionConnector{}
	db := withoutIdleSessions(sql.OpenDB(connector))
	defer func() { require.NoError(t, db.Close()) }()

	for range 2 {
		c, err := db.Conn(ctx)
		require.NoError(t, err)
		require.NoError(t, c.Close())
	}
	require.Equal(t, int32(2), connector.opened.Load())
}
