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

# Changelog

All notable changes to the C# Databricks ADBC driver are documented in this file.

## [Unreleased]

### Added

- Make the driver NativeAOT compatible under `net10.0`: it builds with the trim and AOT
  analyzers enabled, no longer uses reflection-based JSON serialization, and a NativeAOT
  publish reports no trim or AOT warnings. Re-lands #509 without the OpenTelemetry package
  pin; complex-type JSON output is unchanged (#864)
- Build the driver as a NativeAOT native library, `adbc_driver_databricks`, that exports
  `AdbcDriverDatabricksInit` and `AdbcDriverInit`. CI publishes it for win-x64, linux-x64 and
  osx-arm64, tests it through the C ABI with `CAdbcDriverImporter`, and packs it as
  `AdbcDrivers.Databricks.Native` (follow-up to #864)

### Changed

- Require Google.Protobuf 3.28.2 or later (was 3.25.1), the same minimum as the BigQuery
  ADBC driver; 3.25.x reports an IL2067 trim warning under NativeAOT (#864)

### Performance

- Reduce CPU use and allocations when returning complex values as JSON strings.
- Reduce repeated string decoding when sorting native SEA table metadata (#826).
- Poll SEA statements immediately, then wait the configured polling interval between incomplete polls (#822).

## [1.2.0] - 2026-12-15

### Added

- Add opt-in GeoArrow WKB results for `GEOMETRY` and `GEOGRAPHY`, including
  nested values; WKT/EWKT strings remain the default for backward compatibility.
  Enable with `adbc.databricks.enable_geospatial_support=true` (#699, #700, #701)
- Add opt-in `adbc.databricks.fail_on_row_count_mismatch` to fail a read when CloudFetch
  returns fewer rows than the server declared, instead of returning a partial result (#773)
- Request native metadata results on the Statement Execution API (SEA) path for catalog,
  schema, table, column, primary-key, and cross-reference calls (#692)
- Emit client telemetry on the SEA path: session, statement, and metadata events (#817, #818, #819)
- Write local `adbcfile` traces on the SEA path with the same coverage as Thrift (#661)
- Request `FAST` execution-mode sessions and send the observed `session_version` on execute
  requests; warehouses that don't support it ignore both (#751)
- Route Lakehouse-RT sessions through warehouse-scoped URLs (#750)

### Fixed

- Fix silent CloudFetch result truncation with LZ4: keep reading LZ4 frames until the input
  ends, so batches after a frame boundary are no longer dropped (#764)
- Fail CloudFetch downloads promptly when the connection is closed mid-stream, instead of
  retrying against the disposed HTTP client for the whole retry budget (#659)
- Ignore late CloudFetch download callbacks after a reader is closed early, so they no longer
  raise unobserved task exceptions (#682)
- Stop Thrift cancellation during request serialization from corrupting the next cleanup
  call, by adopting the upstream hiveserver2 fix (#706)
- Extract the workspace ID from all-purpose cluster HTTP paths (`sql/protocolv1/o/<id>/...`)
  on SPOG and custom-URL hosts (#502)
- Record each HTTP retry as a trace event from `RetryHttpHandler` (#497)
- Keep reporting the CloudFetch result format in telemetry after the reader is disposed (#783)
- Send telemetry queued behind a running upload when the last connection closes (#816)
- Mark close and cancel telemetry events of driver-internal statements as internal (#844)
- Report `statement_type=SQL` for Thrift queries in telemetry, matching the SEA path (#841)

### Changed

- SEA metadata calls that use catalog, schema, or table patterns, such as a broad `GetColumns`,
  are slower than in 1.1.11 because they now use native metadata results (#692). They perform
  like the Thrift path. Calls for a fully specified table are unaffected.

## [1.1.11] - 2026-10-06

### Fixed

- Validate SEA query timeout values (#689)

### Changed

- Revert the AOT/trim-safe `net10.0` change from 1.1.9 (#509) (#672)
- Bump hiveserver2 submodule for the NU1902 SourceLink fix (#675)

### Performance

- Pipeline SEA `GetResultChunk` link fetches to keep CloudFetch downloads fed (#681)
- Read SEA result responses as UTF-8 bytes instead of a string (#693)
- Skip gzip on the SEA inline response body (#678)

## [1.1.10] - 2026-09-09

### Added

- Transparently fall back to the Statement Execution API (SEA) when a Reyden/Lakehouse-RT warehouse rejects a Thrift `OpenSession` with SQLSTATE `KP001` (#670)

## [1.1.9] - 2026-09-04

### Added

- Make the driver AOT/trim-safe under `net10.0` (#509)
- Apply server feature flags synchronously on connect (#656)

### Fixed

- Don't filter `GetCrossReference` by the seeded default catalog (#660)
- Align `GetCrossReference` Thrift and SEA paths on parent identifiers (#645)
- Default empty/null `TABLE_TYPE` to `TABLE` in `GetTables` (#654)

### Changed

- Update hiveserver2 submodule to downgrade ApacheThrift (#649)

## [1.1.8] - 2026-08-11

### Added

- New opt-in connection parameter `adbc.databricks.scope_current_catalog` for
  native-query catalog scoping (default off) (#635)
- Validate exact-match arguments for SEA `GetPrimaryKeys` / `GetCrossReference` (#609)

### Fixed

- Align SEA metadata error behavior with the Thrift path (#604)
- `escape_pattern_wildcards` not honored for the catalog dimension on the SEA path,
  where a match-all `%` diverged from Thrift (#593, #594)
- Empty `tableTypes` filter now matches no rows rather than all rows (JDBC parity) (#626)
- Return a row for `GEOMETRY`/`GEOGRAPHY` columns in `GetColumns` (#568, #627)
- Read `SqlState` from `status.sql_state` on failed SEA statements (#636)
- Derive SEA `GetPrimaryKeys` row identifiers from the server response rather than the
  input case (#622)
- Make `CloseOperation` best-effort in `DatabricksCompositeReader.Dispose` (#618)
- Conformance fix for DATATYPE-042 (#640, #644)

## [1.1.7] - 2026-07-08

### Changed

- **`adbc.databricks.rest.result_compression` is now ignored** (deprecated). Result
  compression on the REST/SEA path is derived solely from the LZ4 capability flag
  `adbc.databricks.cloudfetch.lz4.enabled` (default `true`), so a single flag drives
  LZ4 across both the Thrift/CloudFetch and REST paths. Arrow-format queries now request
  `LZ4_FRAME` by default. To opt out of LZ4 compression, set
  `adbc.databricks.cloudfetch.lz4.enabled=false`; explicit `result_compression=none`
  (or `gzip`) values are no longer honored.

### Fixed

- Fix `*`/`%` wildcard semantics and `TABLE_CAT` identifier echo divergence between the
  Thrift and REST/SEA metadata paths (#536, #525)
- Derive SEA `wait_timeout` from the direct-results setting and treat a `CLOSED` statement
  state as success (#566)

## [1.1.6] - 2026-07-02

### Added

- Add `enable_fast_metadata_query` flag for DESC TABLE EXTENDED (#456)

### Fixed

- Apply cached feature flags on connect (warm cache) (#563)
- Correct getTables types filter for empty array `[]` and lowercase case-sensitivity differences between protocols (#546)
- Emit `http.response.status_code` on DownloadFile (#496)

### Changed

- Bump hiveserver2 submodule for empty table-types GetTables fix (#559)

## [1.1.5] - 2026-06-11

### Added

- Emit telemetry for session/cancel/close operations (PECO-2991) (#437)
- Support `ADBC_DATABRICKS_CONFIG_FILE` environment variable (#454)
- Honor `adbc.spark.connect_timeout_ms` on SEA path (PECO-3059) (#466)
- Honor `adbc.databricks.apply_ssp_with_queries` on SEA path (PECO-3062) (#468)
- Enable feature flag cache by default (#500)

### Fixed

- Fix concurrent Dispose deadlock (#385)
- Honor `EnableComplexDatatypeSupport` on SEA path (PECO-3047) (#457)
- Emit valid JSON for Thrift MAP values containing quotes (#458)
- Consolidate SEA polling interval onto `polltime_ms` (PECO-3064) (#470)
- Bracket `close_operation` event for measurable latency (#492)
- Tag `download_slot_acquired` with `wait_duration_ms` (#495)
- Correct `enable_complex_datatype_support` telemetry and map more connection params (#517)

### Changed

- Reduce allocations and copies in result transfer (#474)
- Unify user-agent on `UserAgentHelper` with capital-ADBC prefix (#503)
- Make `ConnectionTelemetry.Create` protocol-agnostic (PECO-3022) (#460)

## [1.1.4] - 2026-05-08

### Changed

- Prefix telemetry config keys with `adbc.databricks` namespace (#452)

## [1.1.3] - 2026-05-08

### Added

- Implement Cancel() for SEA protocol (#450)

### Fixed

- Map OAuth 401/403 to Unauthorized in SEA path (#447)
- Isolate per-run mutable state to a per-job schema (#446)
- Resolve package conflict warnings (#449)

## [1.1.2] - Unreleased

### Added

- Add straggler download detection and mitigation for CloudFetch (#183)
- Add statement-level query tags support for SEA protocol (#434)

### Fixed

- Align INTERVAL and complex type columns to strings on SEA path (#440)
- Catch object-not-found exceptions in SEA metadata (#388)
- Return -1 for unknown affected rows in SEA `ExecuteUpdate` (#427)
- Make telemetry init resilient and consolidate auth-type derivation (#421)
- Populate poll metrics in connection telemetry (#420)
- Populate `async_poll_interval_millis` in connection telemetry (#419)
- Populate discovery telemetry fields (#438)
- Add transient transport exceptions for quick failure detection (#435)
- Default `use_desc_table_extended` to `true` for SEA/REST protocol (#425)
- Use `ADBCDatabricksDriver` user agent for REST/SEA path (#407)
- Emit upper-case `char_set_encoding` to match other drivers (#415)
- Mark `ApplyServerSidePropertiesAsync` statements as internal calls (#417)

## [1.1.1] - Unreleased

### Fixed

- Set telemetry `is_compressed` and `execution_result` from actual result, not connection capability (#402)
- Populate `process_name` telemetry with entry assembly name (#403)
- Use `next_chunk_index` from last ExternalLink for SEA CloudFetch navigation (#404)
- Report distro `PRETTY_NAME` instead of kernel version in `os_version` telemetry (#399)
- Emit bare hostname for telemetry `host_url` to match JDBC (#401)
- Report OAuth U2M access-token passthrough as `auth_mech=OAUTH` (#396)
- Add `scope=sql` to `RefreshTokenAsync` for AAD service principal tokens (#389)
- Retry telemetry 429/503 via `EnsureSuccessOrThrow` (#393)
- Populate `driver_connection_params.http_path` in telemetry (#392, #391)

### Changed

- Emit individual span per `PollOperationStatus` poll (#390)
- Sync with updated hiveserver2 for assembly version updates (#406)

## [1.1.0] - 2025-04-11

Initial public release of the C# Databricks ADBC driver.
