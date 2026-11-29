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

package databricks

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"crypto/tls"
	"crypto/x509"
	"net/http"
	"os"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/apache/arrow-adbc/go/adbc"
	dbsql "github.com/databricks/databricks-sql-go"
)

const (
	DEFAULT_PORT           = 443
	DEFAULT_RETRY_COUNT    = 4 // databricks-sql-go's default
	DEFAULT_RETRY_WAIT_MIN = 1 * time.Second
	DEFAULT_RETRY_WAIT_MAX = 30 * time.Second
)

type databaseImpl struct {
	driverbase.DatabaseImplBase

	// mu guards the connection pool and the options. It is not held while the
	// pool starts, because a login may take a while.
	mu sync.Mutex

	// Connection Pool
	db           *sql.DB
	needsRefresh bool // Whether we need to re-initialize
	// starting is closed when the pool start-up in progress ends, and is nil
	// when there is none.
	starting chan struct{}
	// closes counts Close calls, so that a start-up that a Close overtook
	// discards its pool.
	closes int

	// Connection parameters
	uri            string
	serverHostname string
	httpPath       string
	accessToken    string
	authType       string
	port           int
	catalog        string
	schema         string
	userAgent      string

	// Query options
	queryTimeout        time.Duration
	maxRows             int
	queryRetryCount     *int // nil keeps databricks-sql-go's default
	downloadThreadCount int

	// TLS/SSL options
	sslMode     string
	sslRootCert string
	sslCertPool *x509.CertPool
	sslInsecure bool

	// OAuth options
	oauthClientID     string
	oauthClientSecret string
	oauthScopes       []string
	oauthRefreshToken string

	// Default query tags, keyed by tag name
	queryTags map[string]string

	// Session parameters, keyed by parameter name
	sessionParams map[string]string

	// Azure service principal options
	azureClientID     string
	azureClientSecret string
	azureTenantID     string

	// OIDC token federation options
	oidcClientID      string
	oidcTokenFilepath string
}

func (d *databaseImpl) resolveConnectionOptions() ([]dbsql.ConnOption, error) {
	if d.serverHostname == "" {
		return nil, adbc.Error{
			Code: adbc.StatusInvalidArgument,
			Msg:  "server hostname is required",
		}
	}

	if d.httpPath == "" {
		return nil, adbc.Error{
			Code: adbc.StatusInvalidArgument,
			Msg:  "HTTP path is required",
		}
	}

	loginName, login, err := d.resolveLoginMethod()
	if err != nil {
		return nil, err
	}

	opts := []dbsql.ConnOption{
		dbsql.WithServerHostname(d.serverHostname),
		dbsql.WithHTTPPath(d.httpPath),
		dbsql.WithArrowNativeDecimal(true),
		login.connOption(loginName, d),
	}

	// Validate and set custom port
	// Defaults to 443
	if d.port != 0 {
		opts = append(opts, dbsql.WithPort(d.port))
	} else {
		opts = append(opts, dbsql.WithPort(DEFAULT_PORT))
	}

	// Default namespace for queries (catalog/schema)
	if d.catalog != "" || d.schema != "" {
		opts = append(opts, dbsql.WithInitialNamespace(d.catalog, d.schema))
	}

	if d.userAgent != "" {
		opts = append(opts, dbsql.WithUserAgentEntry(d.userAgent))
	}

	if d.queryTimeout > 0 {
		opts = append(opts, dbsql.WithTimeout(d.queryTimeout))
	}

	if d.maxRows > 0 {
		opts = append(opts, dbsql.WithMaxRows(int(d.maxRows)))
	}
	if d.queryRetryCount != nil && *d.queryRetryCount >= 0 {
		opts = append(opts, dbsql.WithRetries(*d.queryRetryCount, DEFAULT_RETRY_WAIT_MIN, DEFAULT_RETRY_WAIT_MAX))
	}
	if d.downloadThreadCount > 0 {
		opts = append(opts, dbsql.WithMaxDownloadThreads(d.downloadThreadCount))
	}

	if transport := d.customTransport(); transport != nil {
		opts = append(opts, dbsql.WithTransport(transport))
	}

	// Before the query tags: WithSessionParams replaces the session parameters
	// and WithQueryTags then adds QUERY_TAGS to them.
	if params := d.resolveSessionParams(); len(params) > 0 {
		opts = append(opts, dbsql.WithSessionParams(params))
	}

	if len(d.queryTags) > 0 {
		opts = append(opts, dbsql.WithQueryTags(d.queryTags))
	}

	return opts, nil
}

// resolveSessionParams returns a copy of the session parameters to send, as
// databricks-sql-go adds QUERY_TAGS to the map it is given. When query tags are
// set they are sent as QUERY_TAGS, so a QUERY_TAGS session parameter in any
// letter case is left out: Databricks reads parameter names case-insensitively.
func (d *databaseImpl) resolveSessionParams() map[string]string {
	params := maps.Clone(d.sessionParams)
	if len(d.queryTags) > 0 {
		maps.DeleteFunc(params, func(name, _ string) bool {
			return strings.EqualFold(name, "QUERY_TAGS")
		})
	}
	return params
}

// customTransport returns the HTTP transport for the TLS settings (a custom
// root certificate or skipping verification), or nil when there are none. It
// has timeout settings that match the defaults from databricks-sql-go's
// PooledTransport to ensure reliable connections for large result set
// downloads. The SQL client and the SDK's OIDC login both use it.
func (d *databaseImpl) customTransport() *http.Transport {
	if d.sslCertPool == nil && !d.sslInsecure {
		return nil
	}
	tlsConfig := &tls.Config{
		MinVersion: tls.VersionTLS12,
	}

	if d.sslCertPool != nil {
		tlsConfig.RootCAs = d.sslCertPool
	}

	if d.sslInsecure {
		tlsConfig.InsecureSkipVerify = true
	}

	return &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		TLSClientConfig:       tlsConfig,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		IdleConnTimeout:       180 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		MaxIdleConnsPerHost:   10,
		MaxConnsPerHost:       100,
	}
}

func (d *databaseImpl) resolveConnectionDSN() (string, error) {
	dsn := d.uri
	if !strings.HasPrefix(dsn, "https://") && !strings.HasPrefix(dsn, "http://") {
		dsn = "https://" + dsn
	}
	parsed, err := driverbase.SafeParseURL(dsn)
	if err != nil {
		return "", adbc.Error{Code: adbc.StatusInvalidArgument, Msg: fmt.Sprintf("[db] invalid connection URI: %v", err)}
	}
	parameters, err := url.ParseQuery(parsed.RawQuery)
	if err != nil {
		return "", adbc.Error{Code: adbc.StatusInvalidArgument, Msg: "invalid connection URI query parameters"}
	}
	if !parameters.Has("useArrowNativeDecimal") {
		parameters.Set("useArrowNativeDecimal", "true")
	}
	parsed.RawQuery = parameters.Encode()
	return parsed.String(), nil
}

func (d *databaseImpl) initializeConnectionPool() (*sql.DB, error) {
	var db *sql.DB

	// Use URI if provided
	if d.uri != "" {
		dsn, err := d.resolveConnectionDSN()
		if err != nil {
			return nil, err
		}
		db, err = sql.Open("databricks", dsn)
		if err != nil {
			return nil, err
		}
	} else {
		opts, err := d.resolveConnectionOptions()
		if err != nil {
			return nil, err
		}

		connector, err := dbsql.NewConnector(opts...)
		if err != nil {
			return nil, err
		}

		db = sql.OpenDB(connector)
	}

	return db, nil
}

// pingPool tests a new connection pool; this is where the login happens.
func pingPool(ctx context.Context, db *sql.DB) error {
	return db.PingContext(ctx)
}

// getOrCreatePool returns the connection pool, starting one when there is none
// or an option changed since it started. Concurrent callers share one start-up:
// the others wait for it, or give up when their context ends.
func (d *databaseImpl) getOrCreatePool(ctx context.Context, ping func(context.Context, *sql.DB) error) (*sql.DB, error) {
	d.mu.Lock()
	for d.db == nil || d.needsRefresh {
		starting := d.starting
		if starting == nil {
			return d.startPool(ctx, ping)
		}
		d.mu.Unlock()
		select {
		case <-starting:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		d.mu.Lock()
	}
	db := d.db
	d.mu.Unlock()
	return db, nil
}

// startPool is called with d.mu held, and unlocks it while the pool is tested.
func (d *databaseImpl) startPool(ctx context.Context, ping func(context.Context, *sql.DB) error) (*sql.DB, error) {
	done := make(chan struct{})
	d.starting = done
	closes := d.closes
	// An option set from now on makes the next caller start another pool.
	d.needsRefresh = false
	db, err := d.initializeConnectionPool()
	d.mu.Unlock()

	if err == nil {
		if pingErr := ping(ctx, db); pingErr != nil {
			db, err = nil, adbc.Error{
				Code: adbc.StatusInternal,
				Msg:  fmt.Sprintf("failed to ping database: %v", errors.Join(pingErr, db.Close())),
			}
		}
	}

	d.mu.Lock()
	d.starting = nil
	close(done)
	if err != nil {
		d.needsRefresh = true
		d.mu.Unlock()
		return nil, err
	}
	if d.closes != closes {
		d.mu.Unlock()
		return nil, errors.Join(adbc.Error{
			Code: adbc.StatusInvalidState,
			Msg:  "[db] the database was closed while the connection pool was starting",
		}, db.Close())
	}
	old := d.db
	d.db = db
	d.mu.Unlock()

	// Closing a pool waits for its queries in progress, so it is done unlocked.
	if old != nil {
		if err := old.Close(); err != nil {
			return nil, err
		}
	}
	return db, nil
}

func (d *databaseImpl) Open(ctx context.Context) (adbc.ConnectionWithContext, error) {
	db, err := d.getOrCreatePool(ctx, pingPool)
	if err != nil {
		return nil, err
	}

	c, err := db.Conn(ctx)

	if err != nil {
		return nil, err
	}

	d.mu.Lock()
	conn := &connectionImpl{
		ConnectionImplBase: driverbase.NewConnectionImplBase(&d.DatabaseImplBase),
		catalog:            d.catalog,
		dbSchema:           d.schema,
		queryTags:          maps.Clone(d.queryTags),
		conn:               c,
	}
	d.mu.Unlock()

	return driverbase.NewConnectionBuilder(conn).
		WithAutocommitSetter(conn).
		WithCurrentNamespacer(conn).
		WithTableTypeLister(conn).
		WithDbObjectsEnumerator(conn).
		WithDriverInfoPreparer(conn).
		Connection(), nil
}

func (d *databaseImpl) Close(ctx context.Context) error {
	d.mu.Lock()
	d.closes++
	db := d.db
	d.needsRefresh = true
	d.db = nil
	d.mu.Unlock()
	if db != nil {
		return db.Close()
	}
	return nil
}

func (d *databaseImpl) GetOption(ctx context.Context, key string) (string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	switch key {
	case adbc.OptionKeyURI:
		return d.uri, nil
	case OptionServerHostname:
		return d.serverHostname, nil
	case OptionHTTPPath:
		return d.httpPath, nil
	case OptionAccessToken:
		return d.accessToken, nil
	case OptionAuthType:
		return d.authType, nil
	case OptionPort:
		return strconv.Itoa(d.port), nil
	case OptionCatalog:
		return d.catalog, nil
	case OptionSchema:
		return d.schema, nil
	case OptionUserAgent:
		return d.userAgent, nil
	case OptionQueryTimeout:
		if d.queryTimeout > 0 {
			return d.queryTimeout.String(), nil
		}
		return "", nil
	case OptionMaxRows:
		if d.maxRows > 0 {
			return strconv.Itoa(d.maxRows), nil
		}
		return "", nil
	case OptionQueryRetryCount:
		if d.queryRetryCount != nil && *d.queryRetryCount >= 0 {
			return strconv.Itoa(*d.queryRetryCount), nil
		}
		return strconv.Itoa(DEFAULT_RETRY_COUNT), nil
	case OptionDownloadThreadCount:
		if d.downloadThreadCount > 0 {
			return strconv.Itoa(d.downloadThreadCount), nil
		}
		return "", nil
	case OptionSSLMode:
		return d.sslMode, nil
	case OptionSSLRootCert:
		return d.sslRootCert, nil
	case OptionOAuthClientID:
		return d.oauthClientID, nil
	case OptionOAuthClientSecret:
		return d.oauthClientSecret, nil
	case OptionOAuthScopes:
		return strings.Join(d.oauthScopes, " "), nil
	case OptionOAuthRefreshToken:
		return d.oauthRefreshToken, nil
	case OptionAzureClientID:
		return d.azureClientID, nil
	case OptionAzureClientSecret:
		return d.azureClientSecret, nil
	case OptionAzureTenantID:
		return d.azureTenantID, nil
	case OptionOIDCClientID:
		return d.oidcClientID, nil
	case OptionOIDCTokenFilepath:
		return d.oidcTokenFilepath, nil
	default:
		if name, ok := strings.CutPrefix(key, OptionSessionParamPrefix); ok {
			if v, ok := d.sessionParams[name]; ok {
				return v, nil
			}
			return "", d.ErrorHelper.Errorf(adbc.StatusNotFound, "session parameter not set: %s", name)
		}
		if name, ok := queryTagName(key); ok {
			if v, ok := d.queryTags[name]; ok {
				return v, nil
			}
			return "", queryTagNotSet(&d.ErrorHelper, name)
		}
		return d.DatabaseImplBase.GetOption(ctx, key)
	}
}

func (d *databaseImpl) SetOptions(ctx context.Context, options map[string]string) error {
	hasURI := false
	hasOtherOptions := false

	if _, ok := options[adbc.OptionKeyURI]; ok {
		hasURI = true
	}

	if len(options) > 1 || (len(options) == 1 && !hasURI) {
		hasOtherOptions = true
	}

	if hasURI && hasOtherOptions {
		return adbc.Error{
			Code: adbc.StatusInvalidArgument,
			Msg:  "cannot specify both URI and individual connection options",
		}
	}

	for k, v := range options {
		err := d.SetOption(ctx, k, v)
		if err != nil {
			return err
		}
	}
	return nil
}

func (d *databaseImpl) SetOption(ctx context.Context, key, value string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	// We need to re-initialize the db/connection pool if options change
	d.needsRefresh = true
	switch key {
	case adbc.OptionKeyURI:
		// Strip the databricks:// scheme since databricks-sql-go expects raw DSN format
		if after, ok := strings.CutPrefix(value, "databricks://"); ok {
			d.uri = after
		} else {
			return adbc.Error{
				Code: adbc.StatusInvalidArgument,
				Msg:  "invalid URI scheme: expected 'databricks://'",
			}
		}
	case OptionServerHostname:
		d.serverHostname = value
	case OptionHTTPPath:
		d.httpPath = value
	case OptionAccessToken:
		d.accessToken = value
	case OptionAuthType:
		if _, ok := loginMethods[value]; !ok && value != "" {
			return adbc.Error{
				Code: adbc.StatusInvalidArgument,
				Msg:  fmt.Sprintf("[db] unknown auth type '%s'", value),
			}
		}
		d.authType = value
	case OptionPort:
		port, err := strconv.Atoi(value)
		if err != nil || port < 1 || port > 65535 {
			return adbc.Error{
				Code: adbc.StatusInvalidArgument,
				Msg:  "invalid port number",
			}
		}
		d.port = port
	case OptionCatalog:
		d.catalog = value
	case OptionSchema:
		d.schema = value
	case OptionUserAgent:
		d.userAgent = value
	case OptionQueryTimeout:
		if value != "" {
			timeout, err := time.ParseDuration(value)
			if err != nil {
				return adbc.Error{
					Code: adbc.StatusInvalidArgument,
					Msg:  fmt.Sprintf("invalid query timeout: %v", err),
				}
			}
			d.queryTimeout = timeout
		}
	case OptionMaxRows:
		if value != "" {
			maxRows, err := strconv.Atoi(value)
			if err != nil {
				return adbc.Error{
					Code: adbc.StatusInvalidArgument,
					Msg:  fmt.Sprintf("invalid max rows: %v", err),
				}
			}
			d.maxRows = maxRows
		}
	case OptionQueryRetryCount:
		if value != "" {
			retryCount, err := strconv.Atoi(value)
			if err != nil {
				return adbc.Error{
					Code: adbc.StatusInvalidArgument,
					Msg:  fmt.Sprintf("invalid query retry count: %v", err),
				}
			}
			d.queryRetryCount = new(retryCount)
		}
	case OptionDownloadThreadCount:
		if value != "" {
			threadCount, err := strconv.Atoi(value)
			if err != nil {
				return adbc.Error{
					Code: adbc.StatusInvalidArgument,
					Msg:  fmt.Sprintf("invalid download thread count: %v", err),
				}
			}
			d.downloadThreadCount = threadCount
		}
	case OptionSSLMode:
		if value != "" {
			lowerValue := strings.ToLower(value)
			switch lowerValue {
			case "insecure":
				d.sslMode = lowerValue
				d.sslInsecure = true
			case "require":
				d.sslMode = lowerValue
				d.sslInsecure = false
			default:
				return adbc.Error{
					Code: adbc.StatusInvalidArgument,
					Msg:  fmt.Sprintf("invalid SSL mode: %s (supported: 'require', 'insecure')", value),
				}
			}
		} else {
			d.sslMode = value
			d.sslInsecure = false
		}
	case OptionSSLRootCert:
		if value != "" {
			// Validate that the certificate file exists and can be read.
			// Then, store valid cert.

			caCert, err := os.ReadFile(value)
			if err != nil {
				return adbc.Error{
					Code: adbc.StatusInvalidArgument,
					Msg:  fmt.Sprintf("failed to read SSL root certificate: %v", err),
				}
			}

			caCertPool := x509.NewCertPool()
			if !caCertPool.AppendCertsFromPEM(caCert) {
				return adbc.Error{
					Code: adbc.StatusInvalidArgument,
					Msg:  "failed to parse SSL root certificate",
				}
			}

			d.sslRootCert = value
			d.sslCertPool = caCertPool
		} else {
			d.sslRootCert = value
			d.sslCertPool = nil
		}
	case OptionOAuthClientID:
		d.oauthClientID = value
	case OptionOAuthClientSecret:
		d.oauthClientSecret = value
	case OptionOAuthScopes:
		scopes, err := parseScopes(value)
		if err != nil {
			return err
		}
		d.oauthScopes = scopes
	case OptionOAuthRefreshToken:
		d.oauthRefreshToken = value
	case OptionAzureClientID:
		d.azureClientID = value
	case OptionAzureClientSecret:
		d.azureClientSecret = value
	case OptionAzureTenantID:
		d.azureTenantID = value
	case OptionOIDCClientID:
		d.oidcClientID = value
	case OptionOIDCTokenFilepath:
		d.oidcTokenFilepath = value
	default:
		if name, ok := strings.CutPrefix(key, OptionSessionParamPrefix); ok {
			if strings.TrimSpace(name) == "" {
				return d.ErrorHelper.Errorf(adbc.StatusInvalidArgument, "session parameter name is required, e.g. '%sansi_mode'", OptionSessionParamPrefix)
			}
			// Databricks reads parameter names case-insensitively, so names
			// that differ only in case would send the same parameter twice.
			for set := range d.sessionParams {
				if set != name && strings.EqualFold(set, name) {
					return d.ErrorHelper.Errorf(adbc.StatusInvalidArgument, "session parameter %q is already set as %q", name, set)
				}
			}
			if d.sessionParams == nil {
				d.sessionParams = make(map[string]string)
			}
			d.sessionParams[name] = value
			return nil
		}
		if name, ok := queryTagName(key); ok {
			return d.setQueryTag(name, value)
		}
		return d.DatabaseImplBase.SetOption(ctx, key, value)
	}
	return nil
}
