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
	"testing"

	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/stretchr/testify/require"
)

func TestResolveConnectionDSN(t *testing.T) {
	tests := []struct {
		name, dsn, expected string
	}{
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

	db := newDB()
	require.NoError(t, db.SetOption(ctx, OptionUserAgent, "dbt"))
	got, err := db.GetOption(ctx, OptionUserAgent)
	require.NoError(t, err)
	require.Equal(t, "dbt", got)

	// One extra option: the User-Agent entry.
	with, err := db.resolveConnectionOptions()
	require.NoError(t, err)
	require.Len(t, with, len(without)+1)
}
