# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project follows
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [3.3.0] - 2026-12-14

### Added

- **Multi-watcher DI support via .NET 8+ Keyed Services**:
  - `AddKeyedSqlCdc(name, configure)` and `AddKeyedSqlCdc(name, configuration, configure)` to register multiple independent `SqlCdcWatcher` instances and dedicated hosted services in the same container, with automatic name/lease isolation and keyed-first resolution for `ICdcStateStore`, `ICdcLeaseProvider`, `ICdcConnectionFactory`, and `ICdcDeadLetterSink`.
  - `AddKeyedCdcChangeHandler<THandler>(watcherName, ...)`, `AddKeyedCdcBatchChangeHandler<THandler>(watcherName)`, and `AddKeyedCdcDeadLetterSink(watcherName, ...)` to scope handlers and dead-letter sinks to a specific watcher.
  - `AddKeyedSqlCdc(watcherName, ...)` on `IHealthChecksBuilder` to register per-watcher health checks.

### Fixed

- Fixed a concurrency race between `SqlCdcWatcher.StopAsync` and a subsequent `StartAsync`: stop cleanup now tracks a run generation so a stale stop cannot complete the new run's channel, reset the lifecycle state back to `Idle`, or release the new run's lease.
- Marked `SqlCdcWatcher._channel` as `volatile` so cross-thread readers (`Channel`, `Changes`, `GetStatus`, diagnostics) always observe the new channel after a restart.
- Fixed `SqlCdcConnectionFactory` and `DelegateCdcConnectionFactory` unconditionally forcing `Encrypt=True`, which overrode explicit `Encrypt=False`/`Optional` settings, downgraded `Encrypt=Strict` to `Mandatory`, and rewrote caller-supplied connection strings on closed connections.
- Fixed a false-positive CDC retention-gap warning on newly enabled tables in `FromBeginning` mode when `fn_cdc_get_min_lsn()` temporarily exceeds `fn_cdc_get_max_lsn()`.
- Fixed `SqlApplicationLockLeaseProvider.TryAcquireAsync` returning `true` when holding a non-open connection instead of dropping and reacquiring it.
- Fixed `SqlCdcDeadLetterSink.WriteAsync` potentially stalling delivery in an infinite retry loop when `HandlerName` or `ChangeKey` exceeds the column width, by defensively truncating metadata fields to their schema limits.
- Extended the missing-object/conflict (`208`/`2714`) self-healing retry loop in `SqlCdcDeadLetterSink` to `ReadAsync` and both `DeleteAsync` overloads, and marked `CdcDeadLetterRecord.FailedAt` with `DateTimeKind.Utc`.
- Fixed `SqlCdcHealthCheck` reporting `Degraded` immediately after leadership election when `MaxTimeSinceLastPoll` is configured and the first poll has not completed yet.
- Keyed update image pairing in `CdcChangePairer` by `(StartLsn, SeqVal)` rather than `SeqVal` alone.
- Pinned `Microsoft.Bcl.Cryptography` to `10.0.16` in `Directory.Packages.props` to resolve security advisory GHSA-jhxf-6qff-p2jg (`NU1903`).

### Changed

- Enabled `Microsoft.CodeAnalysis.PublicApiAnalyzers` with `PublicAPI.Shipped.txt` / `PublicAPI.Unshipped.txt` (including `Microsoft.Extensions.DependencyInjection` extension methods) and updated `PackageValidationBaselineVersion` to `3.2.1`, removing the obsolete `1.0.0` `CompatibilitySuppressions.xml`.

- Added OpenTelemetry tracing (`SqlCdc.HandleBatch`), handler duration/failure metrics, and `[CdcTable]` attribute filtering to `ICdcBatchChangeHandler` in `SqlCdcHostedService`, with attribute reflection cached per handler type.
- Reduced SQL Server plan-cache churn by padding `MapLsnToTimeAsync` `VALUES` batches to fixed bucket sizes (at most 6 distinct plans instead of 500) and replacing `AddWithValue` with explicitly typed SQL parameters across `SqlCdcWatcher`, `SqlCdcStateStore`, `SqlCdcDeadLetterSink`, and `SqlApplicationLockLeaseProvider`.
- Optimized `SqlCdcWatcher` row reading (pre-resolved column ordinals and pre-sized dictionaries), reused a single connection across table discovery in `StartAsync`, cached reflection metadata in `CdcChange.GetAfter<T>()` / `GetBefore<T>()`, and reduced allocations in `CdcChange.Key`.
- Added eager validation for blank `schema` and `table` arguments in `SqlCdcWatcherBuilder.WatchTable` and `WatchTables`.
- Added `.NET 8.0` and `.NET 10.0` target framework badges to `README.md`.

## [3.2.1] - 2026-10-27

### Fixed

- Fixed a data-loss bug when `MaxBatchesPerTablePerPoll` was configured: stopping a table poll early after reaching `maxBatches` previously triggered the idle-table watermark advance and overwrote the table watermark with `maxLsn`, skipping unread batches in the backlog.
- Fixed a disposal race condition in `SqlApplicationLockLeaseProvider` where concurrent `TryAcquireAsync`, `IsHeldAsync`, `ReleaseAsync`, and `DisposeAsync` calls could acquire a lock after disposal or throw `ObjectDisposedException` when releasing the internal semaphore.
- Fixed `SqlCdcWatcher.StopAsync` returning before running stop cleanup and lease release when the polling task itself completed in a `Canceled` state while the caller's `cancellationToken` was not cancelled.
- Fixed `SqlCdcHostedService` reusing and clearing the same `List<CdcChange>` instance across batches after passing it as `IReadOnlyList<CdcChange>` to `ICdcBatchChangeHandler.HandleBatchAsync`.
- Fixed handler type resolution in `SqlCdcHostedService` so user-defined generic handlers report their own type name in metrics and dead-letter records, and `[CdcTable]` attributes on handlers registered via `AddCdcChangeHandler<THandler>(schema, table)` are respected.
- Fixed `CdcChange.GetAfter<T>()` and `GetBefore<T>()` to use `CultureInfo.InvariantCulture` for string/numeric/date parsing, match column names case-insensitively regardless of the dictionary comparer, and ignore indexer properties.
- Fixed `SqlCdcConfiguration.ApplyTo` resetting `MaxHandlerAttempts` to `1` when only `HandlerRetryDelay` is specified in configuration.
- Guarded exception catch blocks across `SqlCdcWatcher` and `SqlCdcHostedService` with cancellation filters (`when (!ct.IsCancellationRequested)`) and resolved all CodeQL code-quality alerts (`cs/catch-of-all-exceptions`, `cs/missed-using-statement`, `cs/useless-upcast`).

## [3.2.0] - 2026-10-18

### Added

- **Table-specific change handler routing**:
  - `[CdcTable("schema", "table")]` attribute to target specific tables declaratively.
  - `ICdcTableChangeHandler` interface with `SourceSchema` and `SourceTable` properties for dynamic table filtering.
  - `AddCdcChangeHandler<THandler>("schema", "table")` DI registration overload.
  - `SqlCdcHostedService` routes CDC changes only to handlers matching the target table, while non-filtered handlers continue to receive all changes.
- **Batch change handling**:
  - `ICdcBatchChangeHandler` interface for processing batches of changes (`IReadOnlyList<CdcChange>`).
  - `AddCdcBatchChangeHandler<TBatchHandler>()` DI registration overload.
  - Changes currently queued on the channel are grouped up to `BatchSize` and delivered together — ideal for bulk ingestion into Elasticsearch, Kafka, or data warehouses.
- **Strongly-typed entity mapping on `CdcChange`**:
  - `change.GetAfter<T>()` and `change.GetBefore<T>()` helper methods to automatically map CDC dictionary values into strongly typed objects or records.
  - Handles SQL Server data type conversions including `Guid`, `DateTime`, `DateOnly`, `TimeOnly`, enums, numeric conversions, and nullable types.
- **Column projection for CDC queries**:
  - `WatchTable("dbo", "Orders", columns: ["Id", "Status", "Total"])` overload on the watcher builder.
  - `Columns` property on `CdcTableSubscription` and configuration binding (`Tables[].Columns`).
  - Queries only the requested columns in `cdc.fn_cdc_get_all_changes_...` instead of all columns, reducing database I/O and network payload size.
- **Table fair-sharing batch throttling**:
  - `WithMaxBatchesPerTablePerPoll(int)` option (and `MaxBatchesPerTablePerPoll` in configuration).
  - Limits consecutive batches retrieved per table per polling cycle to prevent high-velocity tables from starving other tables.
- **Dead-letter queue inspection and replay**:
  - `SqlCdcDeadLetterSink.ReadAsync(int maxCount, CancellationToken)` to inspect persisted dead-letter entries ordered by `Id`.
  - `SqlCdcDeadLetterSink.DeleteAsync(long id, CancellationToken)` and `DeleteAsync(string changeKey, CancellationToken)` to purge processed or replayed records.
  - `CdcDeadLetterRecord` model representing dead-lettered entries.
- **Distributed trace propagation**:
  - `CdcChange.TraceContext` exposes the originating poller `ActivityContext`.
  - Handler execution (`SqlCdc.Handle`) links to the poll span (`SqlCdc.Poll`) via OpenTelemetry `ActivityLink`, establishing end-to-end trace correlation.

### Fixed

- Pinned `System.Security.Cryptography.Pkcs` to `10.0.13` in `Directory.Packages.props` to eliminate security advisories GHSA-846f-f764-76mx and GHSA-2fmv-rv2c-59x7.
- Added validation in `SqlCdcWatcher` to prevent duplicate capture instance configurations, throwing `InvalidOperationException` at startup.

## [3.1.0] - 2026-09-18

### Fixed

- Resolved code scanning alert regarding SQL connection encryption settings in lease lifecycle test suite.

## [3.0.0] - 2026-09-05

This release changes the defaults towards not losing data. Every one of them can be set back to
the previous behaviour explicitly; see **Migrating** below.

### Changed

- **The watermark is persisted in SQL Server by default.** A watcher built without `UseStateStore`
  now uses a `SqlCdcStateStore` on the watched database (table `dbo.cdc_watermark`, created on
  first use) instead of `InMemoryCdcStateStore`, so a restart resumes where it left off rather
  than skipping everything that happened in between under `FromNow`. The store shares the
  watcher's connection factory, so it authenticates the same way and saves on the poll connection.
  The account therefore needs `CREATE TABLE` rights on first use, or the table provisioned by
  `scripts/create-state-tables.sql` and `createTableIfMissing: false`.
- **`OnAcknowledgement` is the default checkpoint mode.** The watermark only moves past a batch
  once every change in it has been acknowledged. Handlers registered with `AddCdcChangeHandler`
  are acknowledged automatically; code that reads `watcher.Changes` directly must call
  `CdcChange.Acknowledge()` on every change, or polling stalls at the first batch (reported every
  30 seconds).
- Delivery tracking for `OnAcknowledgement` is now handled by an internal delivery ledger that
  records pending acknowledgements and completes each batch only after all its changes have been
  acknowledged. The public `CdcChange.Acknowledge()` API and its idempotent behaviour are unchanged.
- **Leader election is on by default**, on a lease named after the watcher (`WithName`, `default`
  unless set). Replicas of one application share the name and elect a single active instance;
  watchers with different names never contend. `UseSingleActiveInstance` now takes an optional
  lease name (previously it defaulted to `SqlCdc`) to share a lease across differently named
  watchers, and the new `WithoutSingleActiveInstance` (`"SingleActiveInstance": false` in
  configuration) turns election off for a deployment with exactly one instance.
- **A dead-letter sink is required as soon as a handler is registered.** A handler that has used
  up its attempts has its change acknowledged, so without a sink the change was simply dropped.
  The host now fails to start with a message naming `AddCdcDeadLetterSink`.
- **A dead-letter sink that fails is retried** with the handler backoff (capped at one minute)
  until the write succeeds, instead of logging and dropping the dead letter. Delivery pauses
  meanwhile; under `OnAcknowledgement` the change also stays unacknowledged, so a restart replays
  it. The first failure is logged as an error, the retries as warnings.
- **Unsupported CDC rows fail the poll instead of being skipped.** A row with an `__$operation`
  value outside 1–4, or an update image without its counterpart, now throws: the poll of that
  capture instance fails and is retried with backoff, the watermark does not move past the row,
  `sqlcdc.poll.failures` counts it and the health check turns unhealthy. The other capture
  instances keep polling. `SqlCdcDiagnostics.SkippedRowsMetric` is obsolete and no longer emitted.
- **The token passed to `StartAsync` no longer stops the watcher.** It bounds the startup work
  only; the polling loop runs until `StopAsync` or `DisposeAsync`. A caller's startup timeout can
  therefore no longer stop a healthy watcher minutes later.
- The change function is read with `TOP (BatchSize + 1)` ordered by `__$start_lsn`, the leading
  column of the change table's clustered index, so each poll streams one batch in index order.
  Update images are paired whichever comes first, so the order inside a transaction is not
  relied upon.
- While delivery is stalled on a slow or dead consumer for more than 30 seconds, the poll
  connection is given back to the pool and taken again for the checkpoint, so a stall that lasts
  hours does not pin a connection. The usual batch never pays the round-trip.
- The lease is verified between tables and between batches as well as at the top of the polling
  cycle (still throttled by `WithLeaseKeepaliveInterval`), so a wait on a slow consumer that
  outlasts the interval is followed by a real check before the next batch is read, rather than by
  more batches from an instance that may no longer be the leader.
- The lease provider clears the connection pool whenever it drops its connection, so a custom
  connection factory handing out pooled connections cannot leave the session lock in an idle pool.
- Polling a capture instance now uses a single connection for the whole cycle — log bounds,
  changes and commit-time mapping — instead of opening one per round-trip.
- The delay after a polling error now doubles with each consecutive failure, capped at 5 minutes,
  instead of staying fixed at `WithRetryDelay`. The configured value is the initial delay, and a
  successful poll resets the backoff.

### Migrating

- No persistent watermark wanted (tests, deliberately ephemeral consumers):
  `UseStateStore(new InMemoryCdcStateStore())`.
- No DDL rights at runtime: run `scripts/create-state-tables.sql` and pass
  `UseStateStore(new SqlCdcStateStore(connectionString, createTableIfMissing: false))`.
- Previous checkpoint behaviour: `WithCheckpointMode(CdcCheckpointMode.OnEmit)`.
- Exactly one instance and no lease connection wanted: `WithoutSingleActiveInstance()`.
- Several watchers that previously shared the implicit `SqlCdc` lease: `UseSingleActiveInstance("SqlCdc")`.
- Handlers without a sink: `AddCdcDeadLetterSink(new SqlCdcDeadLetterSink(connectionString))`.

### Added

- `CdcWatcherStatus.ConsecutiveLeaseFailures` and `StandbySince`, the `sqlcdc.lease.failures`
  counter, and `SqlCdcHealthCheckOptions.MaxStandbyDuration`. A standby whose lease attempts throw
  is now reported degraded, then unhealthy after `UnhealthyAfterConsecutiveFailures`, instead of
  hiding behind the "standing by is healthy" rule; a standby that lasts longer than
  `MaxStandbyDuration` (opt-in) is reported degraded.
- `WithLeaseKeepaliveInterval` (`LeaseKeepaliveInterval` in configuration): how often the active
  instance verifies it still holds the lease. Defaults to 10 seconds; previously the lease was
  checked on every polling cycle, which with a short poll interval dominated the traffic on the
  lease connection.
- `WithoutSingleActiveInstance` on the builder, and `false` for `SingleActiveInstance` in
  configuration, to run without leader election.

### Fixed

- A failed watcher startup, a cancelled stop wait, or an unexpected poll-loop exit could leave the
  watcher in a non-restartable lifecycle state. The lifecycle now returns to idle once the active
  operation has ended, so a later `StartAsync` creates a fresh polling run.
- Multiple unmatched update images with the same `__$seqval` were paired FIFO even though the CDC
  change function exposes no identifier to prove which before-image belongs to which after-image.
  The watcher now fails the batch without advancing its checkpoint rather than emit a silently
  corrupted update.
- Catching up on a large backlog cost time quadratic in its size: the batch cap stopped reading
  after `WithBatchSize` rows, but the query still returned the whole remaining range and the
  client drained it on every poll. Each poll now transfers one batch (see Changed). A single
  transaction larger than the batch size is still read in full, in a second query bounded to its
  own LSN.
- With a `SqlCdcStateStore` pointed at a different database (or credentials) than the watched
  one, watermarks were read through the store's connection but written on the poll connection —
  into the wrong database — and never found again after a restart. The poll connection is now
  reused only when the store targets the same connection string and token callback, or the very
  same connection factory instance; otherwise the store opens its own connection per save.
- A watcher that acquired the lease but could not load its watermarks — the state store being
  unavailable, for instance — kept the lock and blocked every standby. It now releases the lease
  and retries from the standby position, so another instance can take over.
- The watermark and dead-letter tables are created idempotently on first use. Concurrent first
  use by several replicas previously collided on `CREATE TABLE` with error 2714 ("there is already
  an object named…"), which self-healed on retry but logged a spurious error. The 2714 race is now
  treated as a missing-object retry, the same as the 208 it already handled.
- A polling loop that terminated on an unexpected error kept the lease, so no standby could take
  over until the process exited. The lease is now released whenever the loop ends, whatever the
  reason.
- After such a crash the hosted service ended silently and the host kept running with CDC dead.
  It now restarts the watcher (after `WithRetryDelay`, with the usual backoff on repeated start
  failures), whether or not handlers are registered; a deliberate `StopAsync` by the application
  still leaves the watcher stopped.
- A table with no changes for longer than the CDC retention period (3 days by default) triggered
  the "changes … were removed by the CDC cleanup job and are lost" warning even though no change
  ever existed: its watermark never moved, so the cleanup job eventually trimmed past it. An empty
  poll now records "read up to here, nothing found" by advancing the watermark to the current max
  LSN, persisted at most once every 5 minutes per table so an idle table does not cost a write per
  poll. The warning now only fires when changes could actually have been lost — a watcher that was
  stopped for longer than the retention period.
- A dead consumer with a full channel parked the poller inside the channel write with nothing in
  the logs — the acknowledgement warning never fired because the batch was still being published.
  A blocked write is now reported every 30 seconds with the queue length.
- `sys.fn_cdc_get_max_lsn()` returning NULL (the CDC capture job never processed a transaction)
  was silently indistinguishable from an idle database: the poll "succeeded" and the watcher
  looked healthy while nothing could ever be delivered. It is now reported with a warning, once
  per occurrence.
- Setting `SingleActiveInstance`/`LeaseName` in the configuration section silently discarded an
  `ICdcLeaseProvider` registered in the container. The contradiction now fails at startup with
  both sides named.
- If `sp_releaseapplock` fails on a pooled lease connection (custom connection factories may hand
  those out), the connection went back to the pool still holding the session lock, delaying
  failover until the pool reused it. The pool is now cleared so disposing truly ends the session.
- The static metrics registry pinned undisposed watchers forever (and kept reporting their
  gauges). It now holds them weakly: a collected watcher drops out of the metrics on its own.
- Concurrent first use across processes could fail transiently on `CREATE TABLE` (error 2714)
  inside the ensure step itself; it is now treated as "the table exists", which is all the ensure
  has to guarantee.
- `SaveLastLsnAsync` left `SET XACT_ABORT ON` on the shared polling connection for the rest of
  the poll; the batch now restores it.
- `GetStatus()` read the per-table timestamps without synchronization, allowing torn reads from
  health probes; they are now stored as atomically-read ticks.

## [2.0.0] - 2026-08-14

A major release. Two of the breaking changes below are binary but not source breaking, so the
upgrade is a recompile rather than an edit — with the exception of the dependency floors, which a
consumer pinned to `Microsoft.Data.SqlClient` 6.x has to move as well.

### Breaking

- `SqlCdcWatcher.StopAsync()` now takes an optional `CancellationToken`. Source compatible, but
  an assembly compiled against 1.0.0 calls the parameterless overload and will fail with
  `MissingMethodException` until it is recompiled.
- `SqlCdcStateStore(string, string, string)` gained optional `createTableIfMissing` and
  `commandTimeout` parameters, with the same consequence.
- `CdcWatcherOptions.ConnectionString` is no longer `required` and is now nullable: a connection
  factory can take its place.
- Watermarks are now written **monotonically**. `ICdcStateStore.SaveLastLsnAsync` with an LSN
  lower than the stored one is a no-op instead of a rewind, in both the SQL and in-memory stores.
  Rewinding a watermark on purpose now means editing the table.
- When a table has two capture instances and none is specified, the **oldest** is used rather
  than whichever the server returned first. Previously the choice was undefined.
- The dependency floors moved up by a major: `Microsoft.Data.SqlClient` from 6.0.1 to 7.0.2, and
  the `Microsoft.Extensions.*` packages from 9.0.0 to 10.0.0 because SqlClient 7 requires them.
  `SqlConnection`, `SqlAuthenticationParameters` and `SqlAuthenticationToken` are part of the
  public API through `ICdcConnectionFactory` and `UseAccessTokenCallback`, so a consumer pinned to
  SqlClient 6.x cannot restore this package without upgrading too. `net8.0` is still supported.

### Added

- **Single active instance.** `UseSingleActiveInstance()` elects one polling watcher across
  replicas through a SQL Server session-scoped application lock (`sp_getapplock`). A standby
  reloads its watermarks on taking over. Custom election through `ICdcLeaseProvider`.
- **At-least-once end to end.** `WithCheckpointMode(CdcCheckpointMode.OnAcknowledgement)` holds
  the watermark until every change in the batch has been acknowledged; registered handlers
  acknowledge automatically, direct consumers call `CdcChange.Acknowledge()`.
- **Handler retry and dead-lettering.** `WithHandlerRetry(maxAttempts, retryDelay)` with
  exponential backoff, and `ICdcDeadLetterSink` / `SqlCdcDeadLetterSink` for changes that use up
  their attempts.
- **Metrics and tracing.** A `Meter` and an `ActivitySource` named `SqlCdc`
  (`SqlCdcDiagnostics.MeterName` / `.ActivitySourceName`) covering throughput, end-to-end lag,
  poll duration and failures, channel backlog, leadership, handler duration and dead letters.
- **Health check.** `AddHealthChecks().AddSqlCdc()`, plus `SqlCdcWatcher.GetStatus()` for the
  same snapshot in code. A standby instance reports healthy.
- **Configuration binding.** `AddSqlCdc(IConfiguration)` binds the `SqlCdc` section
  (`SqlCdcConfiguration`), with code-configured settings taking precedence.
- **Connection factory.** `ICdcConnectionFactory` is used for every connection — CDC reads,
  watermarks, dead letters and the lease — via `UseConnectionFactory(...)`, with
  `UseAccessTokenCallback(...)` for application-driven Entra ID tokens.
- `WithName(...)` to tell several watchers apart in metrics and health data.
- `createTableIfMissing` and `commandTimeout` on `SqlCdcStateStore` and `SqlCdcDeadLetterSink`,
  with [`scripts/create-state-tables.sql`](scripts/create-state-tables.sql) for environments
  without DDL rights at runtime.

### Fixed

- A table with two capture instances (the normal state during a schema migration) no longer
  resolves to an arbitrary one, and the choice is logged.
- An explicit capture instance that is not defined for the table now fails at startup listing the
  ones that are, instead of failing every poll with `Invalid object name`.
- The watermark upsert is atomic: concurrent writers could previously both find the row missing
  and collide on the primary key.
- End-to-end lag is measured against the SQL Server clock rather than the client's UTC, so it is
  correct when the server is in another time zone.

### Changed

- The package now depends on `Microsoft.Extensions.Configuration.Binder` and
  `Microsoft.Extensions.Diagnostics.HealthChecks`.
- Builds are deterministic and SourceLink-enabled, so the published symbols resolve to sources.
- Package validation runs against the previously published version.

## [1.0.0]

First release.

[3.3.0]: https://github.com/s4ndr0ne/SqlCdc/compare/v3.2.1...v3.3.0
[3.2.1]: https://github.com/s4ndr0ne/SqlCdc/compare/v3.2.0...v3.2.1
[3.2.0]: https://github.com/s4ndr0ne/SqlCdc/compare/v3.1.0...v3.2.0
[3.1.0]: https://github.com/s4ndr0ne/SqlCdc/compare/v3.0.0...v3.1.0
[3.0.0]: https://github.com/s4ndr0ne/SqlCdc/compare/v2.0.0...v3.0.0
[2.0.0]: https://github.com/s4ndr0ne/SqlCdc/compare/v1.0.0...v2.0.0
[1.0.0]: https://github.com/s4ndr0ne/SqlCdc/releases/tag/v1.0.0
