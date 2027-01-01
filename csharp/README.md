<!--
  Copyright (c) 2025 ADBC Drivers Contributors

  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

          http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->

# ADBC C# Drivers for Databricks

This folder contains an [ADBC driver](https://arrow.apache.org/adbc/) for
Databricks written in C#.

## Installation

At this time pre-packaged drivers are not yet available. See [Building](#building) for instructions on building from source.

## Usage

### Overview

The Databricks ADBC driver is a C# implementation built on the Apache Spark ADBC driver foundation. It adds Databricks-specific functionality including:
- **OAuth Authentication**: Support for personal access tokens and client credentials flow
- **CloudFetch**: High-performance result retrieval directly from cloud storage
- **Enhanced Performance**: Optimized batch sizes and polling intervals for Databricks SQL
- **Comprehensive Metadata**: Primary key, foreign key, and catalog support

### Quick Start

```csharp
using Apache.Arrow.Adbc.Drivers.Databricks;

// Create driver and database
var driver = new DatabricksDriver();
var database = driver.Open(new Dictionary<string, string>
{
    ["uri"] = "https://your-workspace.cloud.databricks.com/sql/1.0/warehouses/your-warehouse-id",
    ["adbc.spark.auth_type"] = "oauth",
    ["adbc.databricks.oauth.grant_type"] = "access_token",
    ["adbc.spark.access_token"] = "your-personal-access-token"
});

// Execute query
using var connection = database.Connect();
using var statement = connection.CreateStatement();
statement.SqlQuery = "SELECT * FROM main.default.my_table LIMIT 10";
using var reader = statement.ExecuteQuery();

// Process results
while (reader.ReadNextRecordBatch())
{
    // Process Arrow RecordBatch
}
```

### Configuration Methods

The driver supports three flexible configuration approaches:

#### 1. Direct Property Configuration
Pass properties directly when creating connections.

You can use either a full URI or separate host/path parameters:

```csharp
// Option 1: Using full URI
var config = new Dictionary<string, string>
{
    ["uri"] = "https://workspace.databricks.com/sql/1.0/warehouses/...",
    ["adbc.spark.auth_type"] = "oauth",
    ["adbc.databricks.oauth.grant_type"] = "client_credentials",
    ["adbc.databricks.oauth.client_id"] = "your-client-id",
    ["adbc.databricks.oauth.client_secret"] = "your-client-secret"
};

// Option 2: Using separate host and path (from Spark driver)
var config = new Dictionary<string, string>
{
    ["adbc.spark.type"] = "http",
    ["adbc.spark.host"] = "workspace.databricks.com",
    ["adbc.spark.port"] = "443",
    ["adbc.spark.path"] = "/sql/1.0/warehouses/...",
    ["adbc.spark.auth_type"] = "oauth",
    ["adbc.databricks.oauth.grant_type"] = "client_credentials",
    ["adbc.databricks.oauth.client_id"] = "your-client-id",
    ["adbc.databricks.oauth.client_secret"] = "your-client-secret"
};
```

#### 2. Environment Variable Configuration
Create a JSON configuration file (all values must be strings).

You can use either a full URI or separate host/path parameters:

```json
{
  "uri": "https://workspace.databricks.com/sql/1.0/warehouses/...",
  "adbc.spark.auth_type": "oauth",
  "adbc.databricks.oauth.grant_type": "client_credentials",
  "adbc.databricks.oauth.client_id": "your-client-id",
  "adbc.databricks.oauth.client_secret": "your-client-secret",
  "adbc.connection.catalog": "main",
  "adbc.connection.db_schema": "default"
}
```

Or using separate host and path (from Spark driver):

```json
{
  "adbc.spark.type": "http",
  "adbc.spark.host": "workspace.databricks.com",
  "adbc.spark.port": "443",
  "adbc.spark.path": "/sql/1.0/warehouses/...",
  "adbc.spark.auth_type": "oauth",
  "adbc.databricks.oauth.grant_type": "client_credentials",
  "adbc.databricks.oauth.client_id": "your-client-id",
  "adbc.databricks.oauth.client_secret": "your-client-secret",
  "adbc.connection.catalog": "main",
  "adbc.connection.db_schema": "default"
}
```

Set the environment variable:
```bash
export DATABRICKS_CONFIG_FILE="/path/to/config.json"
```

#### 3. Hybrid Configuration
Combine both methods with the `adbc.databricks.driver_config_take_precedence` property:
- `true`: Environment config overrides constructor properties
- `false` (default): Constructor properties override environment config

### Authentication

#### Token-based Authentication (Personal Access Token)
```csharp
var config = new Dictionary<string, string>
{
    ["uri"] = "https://workspace.databricks.com/sql/1.0/warehouses/...",
    ["adbc.spark.auth_type"] = "oauth",
    ["adbc.databricks.oauth.grant_type"] = "access_token",
    ["adbc.spark.access_token"] = "your-personal-access-token"
};
```

#### OAuth Client Credentials (Machine-to-Machine)
```csharp
var config = new Dictionary<string, string>
{
    ["uri"] = "https://workspace.databricks.com/sql/1.0/warehouses/...",
    ["adbc.spark.auth_type"] = "oauth",
    ["adbc.databricks.oauth.grant_type"] = "client_credentials",
    ["adbc.databricks.oauth.client_id"] = "your-client-id",
    ["adbc.databricks.oauth.client_secret"] = "your-client-secret",
    ["adbc.databricks.oauth.scope"] = "sql"  // Optional, defaults to "sql"
};
```

**Note:** OAuth U2M (User-to-Machine) authentication support is planned for a future release.

**Authentication Properties** (apply to both Thrift and SEA):

| Property | Description | Default |
|----------|-------------|---------|
| `adbc.spark.auth_type` | Authentication type: `none`, `username_only`, `basic`, `token`, `oauth` | (required) |
| `adbc.databricks.oauth.grant_type` | OAuth grant type: `access_token` or `client_credentials` | `access_token` |
| `adbc.databricks.oauth.client_id` | OAuth client ID for credentials flow | |
| `adbc.databricks.oauth.client_secret` | OAuth client secret for credentials flow | |
| `adbc.databricks.oauth.scope` | OAuth scope for credentials flow | `sql` |
| `adbc.spark.access_token` | Personal access token (for `access_token` grant type) | |
| `adbc.databricks.token_renew_limit` | Minutes before expiration to renew token (0 disables) | `0` |
| `adbc.databricks.identity_federation_client_id` | Service principal client ID for workload identity | |

**Note:** Basic username/password authentication is not supported.

### Connection Properties

The Databricks driver supports two protocols: **Thrift** (default, HiveServer2) and **SEA** (Statement Execution REST API, opt-in via `adbc.databricks.protocol=rest`). The tables below show per-protocol defaults; `Not Supported` means the property is not honored on that protocol.

#### Core Spark Properties (Inherited)

| Property | Description | Thrift Default | SEA Default |
|----------|-------------|----------------|-------------|
| `uri` | Full connection URI (alternative to host/port/path) | (required if no host/path) | (required if no host/path) |
| `adbc.spark.type` | Server type: `http` | `http` | Not Supported (SEA is always HTTPS) |
| `adbc.spark.host` | Hostname without scheme/port | (required) | (required) |
| `adbc.spark.port` | Connection port | `443` | Not Supported (HTTPS port from URI) |
| `adbc.spark.path` | URI path on server | (required) | (required) |
| `adbc.spark.token` | Token for token-based authentication | (none) | Not Supported (use `adbc.spark.auth_type=oauth` + `adbc.spark.access_token`) |
| `adbc.spark.connect_timeout_ms` | Session establishment timeout (ms) | `30000` | Not Supported |
| `adbc.apache.statement.query_timeout_s` | Query execution timeout (s); `0` means no timeout | `60` | `0` |
| `adbc.apache.statement.polltime_ms` | Query status polling interval (ms) | `100` (Apache base: `500`) | `1000` |
| `adbc.apache.statement.batch_size` | Max rows per batch request | `2000000` (Apache base: `50000`) | Not Supported |
| `adbc.spark.data_type_conv` | Data type conversion: `none` or `scalar` | `scalar` | Not Supported (SEA already returns native Arrow types) |
| `adbc.spark.user_agent_entry` | Additional user agent string appended to driver user agent | (none) | (none) |

**Notes:**
- Either `uri` or the combination of `adbc.spark.host` + `adbc.spark.path` is required.
- Basic auth (`username` / `password`) is not supported against Databricks workspaces; use `adbc.spark.auth_type=oauth`. The Thrift base layer accepts the parameters and emits a Basic auth header, but the Databricks gateway rejects it; the SEA path doesn't wire the parameters through at all.
- `polltime_ms` has divergent defaults: Thrift polls cheap RPCs at 100 ms; SEA polls HTTP/JSON at 1000 ms.

#### Databricks-Specific Properties

| Property | Description | Thrift Default | SEA Default |
|----------|-------------|----------------|-------------|
| `adbc.connection.catalog` | Default catalog for session | (server default) | (server default) |
| `adbc.connection.db_schema` | Default schema for session | (server default) | (server default) |
| `adbc.databricks.enable_direct_results` | Use direct results when executing | `true` | `true` |
| `adbc.databricks.max_bytes_per_fetch_request` | Max bytes per fetch request (supports B, KB, MB, GB) | `400MB` | Not Supported |
| `adbc.databricks.apply_ssp_with_queries` | Apply server-side properties with queries | `false` | Not Supported |
| `adbc.databricks.enable_multiple_catalog_support` | Support multiple catalogs | `true` | `true` |
| `adbc.databricks.enable_pk_fk` | Enable primary/foreign key metadata | `true` | `true` |
| `adbc.databricks.use_desc_table_extended` | Use DESC TABLE EXTENDED when supported | `true` | `true` |
| `adbc.databricks.enable_run_async_thrift` | Enable RunAsync flag | `true` | Not Supported (Thrift-only concept) |
| `adbc.databricks.enable_complex_datatype_support` | Return native Arrow types for ARRAY/MAP/STRUCT | `false` | `false` |
| `adbc.databricks.enable_geospatial_support` | Return GEOMETRY/GEOGRAPHY as GeoArrow WKB instead of strings | `false` | `false` |
| `adbc.databricks.fetch_heartbeat_interval` | Heartbeat interval for long operations (s) | `60` | Not Supported (no fetch-handle to keep warm) |
| `adbc.databricks.operation_status_request_timeout` | Timeout for status polling requests (s) | `30` | Not Supported |
| `adbc.spark.temporarily_unavailable_retry` | Retry on 408/502/503/504 responses | `true` | `true` |
| `adbc.spark.temporarily_unavailable_retry_timeout` | Max retry time for 4xx/5xx errors (s) | `900` | `900` |
| `adbc.databricks.rate_limit_retry` | Retry on HTTP 429 (rate limit) responses | `true` | `true` |
| `adbc.databricks.rate_limit_retry_timeout` | Max retry time for rate limits (s) | `120` | `120` |
| `adbc.databricks.query_tags` | Key-value tags attached to queries (e.g. `key1=val1,key2=val2`) | (none) | (none) |
| `adbc.databricks.identity_federation_client_id` | Service principal client ID for workload identity | (none) | (none) |
| `adbc.databricks.feature_flag_cache_enabled` | Fetch and apply server-side feature flags | `true` | Not Supported |
| `adbc.databricks.feature_flag_timeout_seconds` | Timeout for feature flag fetch requests | `10` | Not Supported |
| `adbc.databricks.feature_flag_cache_ttl_seconds` | TTL for cached feature flags | `900` | Not Supported |
| `adbc.databricks.ssp_<name>` | Pass session configuration (e.g., `ssp_use_cached_result=true`) | (none) | (none) |
| `adbc.databricks.fail_on_row_count_mismatch` | Fail the read when a result decodes to fewer rows than the server declared, instead of returning the partial result (the shortfall is recorded in traces either way, and on Thrift also in statement telemetry). Currently checked for CloudFetch results only. More rows than declared are trimmed, not an error. | `false` | `false` |

Native geospatial values nested inside ARRAY, MAP, or STRUCT also require
`adbc.databricks.enable_complex_datatype_support=true`. Otherwise, the outer complex value is
returned as JSON with each nested geospatial value rendered as a WKT/EWKT string.

GeoArrow fields use the `geoarrow.wkb` extension. Fixed-SRID columns use ISO WKB; positive
SRIDs are carried as an opaque database `srid` CRS in column metadata. `GEOMETRY(ANY)` /
`GEOGRAPHY(ANY)` use EWKB to preserve each row's SRID in the bytes, with no column CRS.
GEOGRAPHY fields also declare spherical edges.

Statement Execution API (SEA) results read and buffer the first batch only when
`adbc.databricks.enable_complex_datatype_support=true` and an ARRAY, MAP, or STRUCT
contains a nested GEOMETRY or GEOGRAPHY value. The batch supplies physical container
and sibling field details that SEA's manifest omits, and it is returned on the first
read. Top-level geospatial results, complex support disabled, Thrift results, and
results without nested geospatial values remain lazy.

`ANY` has a reader compatibility limitation: some readers reject EWKB, and the
[GeoArrow specification](https://github.com/geoarrow/geoarrow/blob/main/format.md#serialized-encodings)
allows readers to ignore embedded SRIDs. Consuming `ANY` values without losing SRIDs requires
an EWKB-aware reader that preserves them; the `geoarrow.wkb` label alone does not guarantee this.

**Performance Notes:**
- Databricks Thrift default `batch_size` is `2000000` (vs Apache Spark's `50000`) — optimized for CloudFetch's 1024MB limit.
- `polltime_ms` defaults differ by protocol (see Core Spark Properties table); SEA's 1000 ms reflects heavier HTTP/JSON polling cost.

### CloudFetch Configuration

CloudFetch is Databricks' high-performance result retrieval system that downloads results directly from cloud storage. It's **enabled by default** and provides significant performance improvements for large result sets.

**CloudFetch Properties:**

On the SEA path, CloudFetch-equivalent behavior is controlled via `adbc.databricks.rest.result_disposition` (see *REST API Configuration* below). The `adbc.databricks.cloudfetch.*` keys below apply to the Thrift path only, except `adbc.databricks.cloudfetch.lz4.enabled`, which also controls SEA result compression (see *REST API Configuration*).

| Property | Description | Thrift Default | SEA Default |
|----------|-------------|----------------|-------------|
| `adbc.databricks.cloudfetch.enabled` | Enable/disable CloudFetch | `true` | Not Supported |
| `adbc.databricks.cloudfetch.lz4.enabled` | Enable LZ4 decompression | `true` | `true` (also drives SEA result compression: `LZ4_FRAME` when enabled, else `NONE`) |
| `adbc.databricks.cloudfetch.max_bytes_per_file` | Max bytes per file (supports KB, MB, GB) | `20MB` | Not Supported |
| `adbc.databricks.cloudfetch.parallel_downloads` | Max parallel downloads | `3` | Not Supported |
| `adbc.databricks.cloudfetch.prefetch_count` | Files to prefetch ahead | `2` | Not Supported |
| `adbc.databricks.cloudfetch.memory_buffer_size_mb` | Max memory buffer in MB | `200` | Not Supported |
| `adbc.databricks.cloudfetch.prefetch_enabled` | Enable prefetch | `true` | Not Supported |
| `adbc.databricks.cloudfetch.max_retries` | Max retry attempts | `3` | Not Supported |
| `adbc.databricks.cloudfetch.retry_delay_ms` | Delay between retries (ms) | `500` | Not Supported |
| `adbc.databricks.cloudfetch.timeout_minutes` | HTTP operation timeout (min) | `5` | `5` (via shared HttpClient timeout) |
| `adbc.databricks.cloudfetch.url_expiration_buffer_seconds` | URL refresh buffer (s) | `60` | Not Supported |
| `adbc.databricks.cloudfetch.max_url_refresh_attempts` | Max URL refresh attempts | `3` | Not Supported |

**Example Configuration:**
```csharp
var config = new Dictionary<string, string>
{
    // ... auth config ...
    ["adbc.databricks.cloudfetch.parallel_downloads"] = "5",
    ["adbc.databricks.cloudfetch.memory_buffer_size_mb"] = "500",
    ["adbc.databricks.cloudfetch.prefetch_count"] = "4"
};
```

### Statement Execution API (REST Protocol)

The driver supports both Thrift/HiveServer2 protocol (default) and Statement Execution REST API for query execution.

**Protocol Properties:**

| Property | Description | Default |
|----------|-------------|---------|
| `adbc.databricks.protocol` | Protocol: `thrift` or `rest` | `thrift` |
| `adbc.databricks.warehouse_id` | Warehouse ID for query execution | (required for REST) |

**REST API Configuration (SEA-only):**

These properties apply only when `adbc.databricks.protocol=rest`.

| Property | Description | SEA Default |
|----------|-------------|-------------|
| `adbc.databricks.rest.result_disposition` | Result mode: `inline`, `external_links`, or `inline_or_external_links` | `inline_or_external_links` |
| `adbc.databricks.rest.result_format` | Format: `arrow_stream`, `json_array`, or `csv` | `arrow_stream` |
| `adbc.databricks.rest.result_compression` | **Deprecated and ignored** — recognized but inert; setting it has no effect. Compression is derived solely from `adbc.databricks.cloudfetch.lz4.enabled`: `LZ4_FRAME` is requested whenever the client can decompress it (default), regardless of result format; `NONE` is requested when the flag is disabled. The server ignores the codec for non-Arrow formats (e.g. `JSON_ARRAY`, `CSV`). | (derived) |
| `adbc.databricks.rest.wait_timeout` | Wait timeout in seconds (0=async, 5-50=sync) | `10` |
| `adbc.databricks.rest.enable_session_management` | Enable session management | `true` |

**Example - Using REST Protocol:**
```csharp
var config = new Dictionary<string, string>
{
    ["uri"] = "https://workspace.databricks.com/sql/1.0/warehouses/...",
    ["adbc.spark.auth_type"] = "oauth",
    ["adbc.databricks.oauth.grant_type"] = "access_token",
    ["adbc.spark.access_token"] = "your-token",
    ["adbc.databricks.protocol"] = "rest",
    ["adbc.databricks.warehouse_id"] = "your-warehouse-id",
    ["adbc.databricks.rest.result_disposition"] = "inline_or_external_links"
};
```

### TLS/SSL Configuration

Applies to both Thrift and SEA.

| Property | Description | Default |
|----------|-------------|---------|
| `adbc.http_options.tls.enabled` | Enable TLS | `true` |
| `adbc.http_options.tls.disable_server_certificate_validation` | Skip certificate validation | `false` |
| `adbc.http_options.tls.allow_self_signed` | Accept self-signed certificates | `false` |
| `adbc.http_options.tls.allow_hostname_mismatch` | Allow hostname mismatches | `false` |
| `adbc.http_options.tls.trusted_certificate_path` | Custom CA certificate path | |
| `adbc.http_options.tls.revocation_mode` | Certificate revocation check: `0` (none), `1` (online), `2` (offline) | `0` |

#### Using mitmproxy for Debugging

For debugging HTTP/HTTPS traffic, you can use [mitmproxy](https://mitmproxy.org/) with custom certificate configuration:

```csharp
var config = new Dictionary<string, string>
{
    ["uri"] = "https://workspace.databricks.com/sql/1.0/warehouses/...",
    ["adbc.spark.auth_type"] = "oauth",
    ["adbc.databricks.oauth.grant_type"] = "access_token",
    ["adbc.spark.access_token"] = "your-token",

    // Configure to trust mitmproxy's certificate
    ["adbc.http_options.tls.trusted_certificate_path"] = "/path/to/mitmproxy-ca-cert.pem",
    // Or disable certificate validation (not recommended for production)
    ["adbc.http_options.tls.disable_server_certificate_validation"] = "true"
};
```

**Steps:**
1. Install and start mitmproxy: `mitmproxy -p 8080`
2. Export mitmproxy's CA certificate from `~/.mitmproxy/mitmproxy-ca-cert.pem`
3. Configure the proxy settings (see below) or set the `HTTP_PROXY` environment variable
4. Use `trusted_certificate_path` to trust mitmproxy's certificate, or disable validation for testing

### Proxy Configuration

The driver supports HTTP proxy configuration for enterprise network environments. Applies to both Thrift and SEA.

| Property | Description | Default |
|----------|-------------|---------|
| `adbc.proxy_options.use_proxy` | Enable proxy | `false` |
| `adbc.proxy_options.proxy_host` | Proxy hostname | |
| `adbc.proxy_options.proxy_port` | Proxy port | |
| `adbc.proxy_options.proxy_uid` | Proxy username | |
| `adbc.proxy_options.proxy_pwd` | Proxy password | |
| `adbc.proxy_options.proxy_auth` | Proxy authentication type | |
| `adbc.proxy_options.proxy_ignore_list` | Comma-separated hosts to bypass proxy | |

**Example:**
```csharp
var config = new Dictionary<string, string>
{
    ["uri"] = "https://workspace.databricks.com/sql/1.0/warehouses/...",
    ["adbc.spark.auth_type"] = "oauth",
    ["adbc.databricks.oauth.grant_type"] = "access_token",
    ["adbc.spark.access_token"] = "your-token",
    ["adbc.proxy_options.use_proxy"] = "true",
    ["adbc.proxy_options.proxy_host"] = "proxy.corp.example.com",
    ["adbc.proxy_options.proxy_port"] = "8080",
    // For mitmproxy debugging, also trust the proxy certificate:
    ["adbc.http_options.tls.trusted_certificate_path"] = "/path/to/mitmproxy-ca-cert.pem"
};
```

### Data Type Support

The driver automatically converts Databricks/Spark types to Apache Arrow types:

| Databricks Type | Arrow Type | C# Type | Notes |
|----------------|------------|---------|-------|
| BIGINT | Int64 | long | |
| BOOLEAN | Boolean | bool | |
| DATE | Date32 | DateTime | With `scalar` conversion |
| DECIMAL | Decimal128/Decimal256 | decimal | With `scalar` conversion |
| DOUBLE | Double | double | |
| FLOAT | Float | float | Converted to Float instead of Double |
| INT | Int32 | int | |
| SMALLINT | Int16 | short | |
| STRING | String | string | |
| TIMESTAMP | Timestamp | DateTimeOffset | With `scalar` conversion |
| TINYINT | Int8 | sbyte | |
| BINARY | Binary | byte[] | |
| ARRAY | List | string | Complex types serialize as strings |
| MAP | Map | string | Complex types serialize as strings |
| STRUCT | Struct | string | Complex types serialize as strings |
| GEOMETRY | String (default) or Binary | string or byte[] | Set `adbc.databricks.enable_geospatial_support=true` for GeoArrow WKB |
| GEOGRAPHY | String (default) or Binary | string or byte[] | Set `adbc.databricks.enable_geospatial_support=true` for GeoArrow WKB |

**Data Type Conversion Mode:**
- `adbc.spark.data_type_conv` = `scalar` (default): Converts DATE, DECIMAL, TIMESTAMP to native types
- `adbc.spark.data_type_conv` = `none`: No conversion, returns raw string representations

#### Geospatial result types

By default, `GEOMETRY` and `GEOGRAPHY` preserve the existing WKT/EWKT string
contract. Set `adbc.databricks.enable_geospatial_support=true` to return a Binary
Arrow field carrying the `geoarrow.wkb` extension instead. This option is applied
locally by the driver and is not sent to Thrift or SEA.

Databricks has two supported server representations:

- Legacy result paths return String or LargeString WKT/EWKT. In the default string
  mode, the driver passes this text through verbatim; it does not normalize spacing
  or precision, parse it again, or validate an embedded EWKT SRID against the
  declared column SRID.
- Reyden Arrow results return a tagged `struct<srid:int32,wkb:binary>`. The `wkb`
  child is little-endian OGC/ISO WKB and carries `geometry=true` or
  `geography=true` plus the type-level `srid`. The driver renders this locally as
  WKT/EWKT in the default mode or converts it to GeoArrow WKB when enabled.

The representation and Arrow schema are stable across inline and CloudFetch chunks
within one query result. Plain Binary WKB and an untagged `struct<srid,wkb>` are not
server result contracts: plain Binary is rejected, and an untagged struct is not
recognized without logical SQL type metadata. For a fixed-SRID type, GeoArrow output
is ordinary WKB with column CRS metadata. For `GEOMETRY(ANY)` or `GEOGRAPHY(ANY)`,
each row's SRID is embedded as EWKB because a single column CRS cannot describe all
rows; some GeoArrow consumers may not preserve that EWKB SRID.

### Server-Side Properties

Properties prefixed with `adbc.databricks.ssp_` are passed to the Databricks server as session configuration.

The behavior is controlled by `adbc.databricks.apply_ssp_with_queries`:

- **`false` (default)**: Server-side properties are applied in the Thrift configuration when the session is opened
- **`true`**: Server-side properties are applied using SET queries during execution

**Example:**
```csharp
var config = new Dictionary<string, string>
{
    ["adbc.databricks.ssp_use_cached_result"] = "true",
    ["adbc.databricks.apply_ssp_with_queries"] = "false"  // Apply during session open (default)
};

// With apply_ssp_with_queries = false:
// Properties are included in the Thrift session configuration

// With apply_ssp_with_queries = true:
// Results in: SET use_cached_result=true (executed as a query)
```

### Tracing and Observability

The driver includes built-in tracing support via OpenTelemetry.

**Tracing Properties** (apply to both Thrift and SEA):

| Property | Description | Default |
|----------|-------------|---------|
| `adbc.databricks.trace_propagation.enabled` | Propagate trace parent headers | `true` |
| `adbc.databricks.trace_propagation.header_name` | HTTP header name for trace | `traceparent` |
| `adbc.databricks.trace_propagation.state_enabled` | Include trace state header | `false` |
| `adbc.traces.exporter` | Trace exporter: `none`, `otlp`, `console`, `adbcfile` | |
| `adbc.telemetry.trace_parent` | W3C trace context identifier | |

**Enable File-Based Tracing:**

Via environment variable:
```bash
export OTEL_TRACES_EXPORTER=adbcfile
```

Or via configuration:
```csharp
var config = new Dictionary<string, string>
{
    ["adbc.traces.exporter"] = "adbcfile"
};
```

**Trace File Locations:**
- **Windows:** `%LOCALAPPDATA%\Apache.Arrow.Adbc\Traces`
- **macOS:** `~/Library/Application Support/Apache.Arrow.Adbc/Traces`
- **Linux:** `~/.local/share/Apache.Arrow.Adbc/Traces`

Files rotate automatically with a pattern: `apache.arrow.adbc.drivers.databricks-<YYYY-MM-DD-HH-mm-ss-fff>-<process-id>.log`

Default: 999 files maximum, 1024 KB each.

### NativeAOT Native Library

The driver can also be published as a NativeAOT-compiled native shared library,
`adbc_driver_databricks` (`.so`, `.dylib` or `.dll`). Native hosts load it through the ADBC C ABI. This includes .NET
Framework hosts, through `CAdbcDriverImporter`. The managed driver is compiled into the library.
It is not a separate DLL that the library references.

**Entry points.** The library exports two C symbols. Each creates a new Databricks driver:

| Symbol | Purpose |
|--------|---------|
| `AdbcDriverDatabricksInit` | Driver-specific entry point, for hosts that look the driver up by name |
| `AdbcDriverInit` | Generic ADBC entry point, for hosts that expect the standard symbol |

Both have the ADBC `AdbcDriverInit` signature. The library contains only this driver, so the two
are interchangeable.

**Load through an ADBC driver manager.** Point the driver manager at the library file and name the
entry point. With the C driver manager, set the `driver` and `entrypoint` database options:

```c
struct AdbcDatabase database;
struct AdbcError error = {0};
AdbcDatabaseNew(&database, &error);
AdbcDatabaseSetOption(&database, "driver", "/path/to/adbc_driver_databricks.so", &error);
AdbcDatabaseSetOption(&database, "entrypoint", "AdbcDriverDatabricksInit", &error);
AdbcDatabaseInit(&database, &error);
```

**Load from .NET with `CAdbcDriverImporter`.** The managed `Apache.Arrow.Adbc.C` importer loads the
library and exposes it as an `AdbcDriver`, which works on .NET Framework as well as .NET:

```csharp
using System.Collections.Generic;
using Apache.Arrow.Adbc;
using Apache.Arrow.Adbc.C;
using AdbcDrivers.Databricks;

using AdbcDriver driver = CAdbcDriverImporter.Load(
    "/path/to/adbc_driver_databricks.so", "AdbcDriverDatabricksInit");
using AdbcDatabase database = driver.Open(new Dictionary<string, string>
{
    [AdbcOptions.Uri] = "https://<workspace-host>/sql/1.0/warehouses/<warehouse-id>",
    [DatabricksParameters.Token] = "<personal-access-token>",
});
using AdbcConnection connection = database.Connect(null);
```

**Runtime identifiers.** CI publishes one library per runtime identifier and packs them under
`runtimes/<rid>/native/` in a native NuGet package, `AdbcDrivers.Databricks.Native`. For now the
package is only a CI build artifact; nothing publishes it to a feed. CI builds these RIDs:

| RID | Build host |
|-----|------------|
| `win-x64` | Windows x64 (MSVC toolchain required to publish) |
| `linux-x64` | Linux x64 |
| `osx-arm64` | macOS on Apple silicon |

NativeAOT can't cross-compile, so each RID is published on a runner for that OS. To publish one
locally, run `dotnet publish src/AdbcDrivers.Databricks.Native -c Release -r linux-x64` from the
`csharp/` directory. The output goes under `csharp/artifacts/AdbcDrivers.Databricks.Native/`. The native tests in
`csharp/test/AdbcDrivers.Databricks.Native.Tests` load a published library from the path in the
`ADBC_TEST_AOT_FIXTURE_PATH` environment variable, and skip when it's unset.

## Testing

The driver includes a comprehensive test suite using xUnit framework.

### Running Tests Locally

#### Prerequisites

Before running tests, you need to create a test configuration file.

#### Step 1: Create Test Configuration File

Create a JSON file with your Databricks connection details. All values must be strings.

**Option A: Using Personal Access Token (Recommended for local testing)**

Create `databricks-test-config.json`:
```json
{
  "uri": "https://your-workspace.cloud.databricks.com/sql/1.0/warehouses/your-warehouse-id",
  "adbc.spark.auth_type": "oauth",
  "adbc.databricks.oauth.grant_type": "access_token",
  "adbc.spark.oauth.access_token": "dapi1234567890abcdef",
  "adbc.connection.catalog": "main",
  "adbc.connection.db_schema": "default"
}
```

**Option B: Using OAuth Client Credentials (M2M)**

Create `databricks-test-config.json`:
```json
{
  "uri": "https://your-workspace.cloud.databricks.com/sql/1.0/warehouses/your-warehouse-id",
  "adbc.spark.auth_type": "oauth",
  "adbc.databricks.oauth.grant_type": "client_credentials",
  "adbc.databricks.oauth.client_id": "your-client-id",
  "adbc.databricks.oauth.client_secret": "your-client-secret",
  "adbc.databricks.oauth.scope": "sql",
  "adbc.connection.catalog": "main",
  "adbc.connection.db_schema": "default"
}
```

**Option C: Using Separate Host and Path (Alternative)**

Create `databricks-test-config.json`:
```json
{
  "adbc.spark.type": "http",
  "adbc.spark.host": "your-workspace.cloud.databricks.com",
  "adbc.spark.port": "443",
  "adbc.spark.path": "/sql/1.0/warehouses/your-warehouse-id",
  "adbc.spark.auth_type": "oauth",
  "adbc.databricks.oauth.grant_type": "access_token",
  "adbc.spark.oauth.access_token": "dapi1234567890abcdef",
  "adbc.connection.catalog": "main",
  "adbc.connection.db_schema": "default"
}
```

**Configuration Notes:**
- Save the file in a secure location (e.g., `~/.databricks/test-config.json`)
- **Never commit this file to version control** - add it to `.gitignore`
- All property values must be strings (quoted), including numbers
- The `catalog` and `db_schema` specify which database the tests will use
- Ensure your user/service principal has access to the specified warehouse and catalog

#### Step 2: Set Environment Variable

Point the `DATABRICKS_TEST_CONFIG_FILE` environment variable to your config file:

**On Windows (PowerShell):**
```powershell
$env:DATABRICKS_TEST_CONFIG_FILE="C:\Users\YourName\.databricks\test-config.json"
```

**On Windows (Command Prompt):**
```cmd
set DATABRICKS_TEST_CONFIG_FILE=C:\Users\YourName\.databricks\test-config.json
```

**On macOS/Linux:**
```bash
export DATABRICKS_TEST_CONFIG_FILE="$HOME/.databricks/test-config.json"
```

**Make it Permanent (macOS/Linux):**

Add to your shell profile (`~/.bashrc`, `~/.zshrc`, or `~/.bash_profile`):
```bash
export DATABRICKS_TEST_CONFIG_FILE="$HOME/.databricks/test-config.json"
```

Then reload: `source ~/.bashrc` (or `~/.zshrc`)

**Verify Configuration:**
```bash
# Check the variable is set
echo $DATABRICKS_TEST_CONFIG_FILE  # macOS/Linux
echo %DATABRICKS_TEST_CONFIG_FILE%  # Windows CMD
$env:DATABRICKS_TEST_CONFIG_FILE   # Windows PowerShell

# Verify the file exists and is readable
cat $DATABRICKS_TEST_CONFIG_FILE  # macOS/Linux
type %DATABRICKS_TEST_CONFIG_FILE%  # Windows CMD
Get-Content $env:DATABRICKS_TEST_CONFIG_FILE  # Windows PowerShell
```

**Note:** The test environment variable is `DATABRICKS_TEST_CONFIG_FILE`, which is different from the driver's runtime environment variable `DATABRICKS_CONFIG_FILE`. This separation allows you to use different configurations for testing vs. production use.

#### Run All Tests

From the test project directory:
```bash
cd csharp/test
dotnet test
```

Run tests for a specific framework:
```bash
# Test on .NET 10.0
dotnet test -f net10.0

# Test on .NET Framework 4.7.2 (Windows only)
dotnet test -f net472
```

#### Run Specific Tests

Run a specific test class:
```bash
dotnet test --filter "FullyQualifiedName~TracingDelegatingHandlerTest"
```

Run a specific test method:
```bash
dotnet test --filter "FullyQualifiedName~TracingDelegatingHandlerTest.TestTracePropagation"
```

Run tests matching a pattern:
```bash
# Run all tests with "CloudFetch" in the name
dotnet test --filter "FullyQualifiedName~CloudFetch"
```

#### Verbose Test Output

Get detailed test output:
```bash
dotnet test --logger "console;verbosity=detailed"
```

### Debugging Tests in Visual Studio

#### Setup

1. **Open Solution**
   - Open `csharp/Apache.Arrow.Adbc.Drivers.Databricks.sln` in Visual Studio

2. **Set Environment Variable**
   - Right-click on the test project → Properties
   - Navigate to Debug → General → Open debug launch profiles UI
   - Add environment variable:
     - Name: `DATABRICKS_TEST_CONFIG_FILE`
     - Value: `C:\path\to\your\config.json`

#### Running Tests

1. **Test Explorer**
   - Open Test Explorer: Test → Test Explorer (or Ctrl+E, T)
   - Build the solution to discover all tests
   - Tests will appear grouped by namespace and class

2. **Run/Debug Tests**
   - **Run a test**: Right-click test → Run
   - **Debug a test**: Right-click test → Debug
   - **Run all tests**: Click "Run All" in Test Explorer
   - **Run tests in a class**: Right-click class → Run

3. **Set Breakpoints**
   - Open the test file or source code
   - Click in the left margin to set breakpoints
   - Debug the test - execution will pause at breakpoints
   - Use F10 (Step Over), F11 (Step Into), F5 (Continue)

#### Tips

- **Filter tests**: Use the search box in Test Explorer to filter by name
- **Group by**: Use the grouping dropdown to organize by Class, Namespace, or Project
- **Run Failed Tests**: After a test run, right-click failed tests → Run
- **Live Unit Testing**: Test → Live Unit Testing → Start (Enterprise edition)

### Continuous Integration

Tests run automatically in CI:
- On every push to `main`
- On every pull request
- Multiple frameworks: .NET 8.0 (Linux) and .NET Framework 4.7.2 (Windows)

## Benchmarking

The C# driver includes a comprehensive benchmark suite for CloudFetch performance testing. For complete documentation including:
- How to run benchmarks locally and in CI
- Benchmark query details and characteristics
- Viewing results on GitHub Pages
- Understanding benchmark metrics and comparisons

See the [Benchmark Documentation](csharp/Benchmarks/README.md).

## Building

See [CONTRIBUTING.md](../CONTRIBUTING.md).

## Contributing

See [CONTRIBUTING.md](../CONTRIBUTING.md).
