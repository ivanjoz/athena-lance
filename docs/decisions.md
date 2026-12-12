# Decisions (ADRs)

## ADR-001: AWS account, region and data bucket — 2026-10-21

- Account `<aws-account-id>` (Hortifrut), CLI profile `<aws-cli-profile>` (temporary MFA session credentials
  that must be refreshed when they expire), region `us-west-2` (Oregon).
- Data bucket: `smartberry-lance-data--usw2-az1--x-s3`, an S3 Express One Zone directory bucket in AZ ID
  `usw2-az1`. This account only allows bucket names starting with `smartberry`; `lance-data--…` was denied.
  Zone names differ between accounts, so always refer to the AZ ID.
- Superseded the same day: a first bucket `lance-data--use1-az4--x-s3` in account `<personal-aws-account-id>`
  (us-east-1, default profile). It's no longer used.
- All of these values live in `config.toml` at the repo root, the single source of truth. Code must not
  hardcode them. Programs find the file through `$LANCE_CONFIG` or by walking up from the cwd.

## ADR-002: No VPC for the MVP — 2026-10-21

All three Lambdas run outside a VPC and reach the bucket through its public zonal endpoint
(`s3express-usw2-az1.us-west-2.amazonaws.com`). This replaces §2 decision 1–2 and the VPC and endpoint
items of §9 in the plan.

- **Trade-off:** Lambda chooses the AZ, so most invocations run cross-AZ from the bucket, adding about 1–2 ms per S3 request.
- **Later:** if read latency needs it, move only `lance-query` into a `usw2-az1` subnet with the free
  S3 Express gateway endpoint. `lance-ingest` (fed by an SQS event source mapping) and `lance-control`
  can stay outside the VPC, so no SQS interface endpoint or NAT is needed.

## ADR-003: Version pins — 2026-10-21

| Crate | Version | Note |
|---|---|---|
| `lance`, `lance-*` | `=13.0.0` | latest stable at the time of writing |
| `datafusion` | `54.x` | the version `lance 13.0.0` depends on (`^54.0.0`); **not** the latest 55.x |
| `arrow` / `arrow-*` | `58.x` | the version `lance 13.0.0` depends on |
| `object_store` | `0.14.x` | the version `lance 13.0.0` depends on |

Toolchain: Rust 1.98.1, `protoc` 36.2, `cargo-lambda` 1.9.2, Zig (system).

Upgrade `lance` and `datafusion` together, never independently.

## ADR-004: Spike A — Lance on S3 Express One Zone — 2026-10-21

**Result: PASSED.** Code: `spikes/spike-a`. Ran from a workstation outside AWS, so the timings below
include the internet round trip and are **not** representative of Lambda latency.

Verified with Lance 13.0.0 and file format v2.2, first on `lance-data--use1-az4--x-s3` (us-east-1) and
then, with identical results, on `smartberry-lance-data--usw2-az1--x-s3` (us-west-2, profile
`<aws-cli-profile>` with MFA session credentials):

1. **S3 Express detection is automatic.** `lance-io` sets object_store's `S3Express` flag when the bucket
   name ends with `--x-s3` (it can also be forced with the storage option `s3_express=true`). The store then
   uses `CreateSession` auth and the zonal endpoint. No extra configuration was needed; credentials and
   region come from the default AWS chain.
2. **Commits are safe.** For `s3://` URIs Lance uses `ConditionalPutCommitHandler`, which writes each
   manifest with `PutMode::Create` (`If-None-Match: *`). S3 Express enforces it: a raw second
   create of the same key failed with `AlreadyExists`.
3. **Concurrent writers don't lose data.** 4 appends started from the same version all succeeded
   (losers rebased), producing versions 3–6 and exactly 60,000 rows. No lock service or DynamoDB
   commit store is needed. FIFO per-table serialization stays in place to avoid wasted retries, not for
   correctness.
4. Create, append, cold open, `count_rows`, filtered `count_rows` and filtered projected scans all
   returned correct results.
5. S3 Express lists keys in no particular order; Lance 13 handles this (`list_is_lexically_ordered = false`).

Workstation timings (indicative only), us-east-1 / us-west-2: create 2.9 s / 4.7 s, append 2.5 s / 4.1 s,
cold open 1.0 s / 1.6 s, filtered count 0.5 s / 0.7 s, filtered scan 0.2 s / 0.5 s,
single conditional PUT ~105 ms / ~175 ms.

**Still open from Phase 0:** Spike B (scalar index on an empty table), Spike C (table metadata and
transaction properties), ledger choice, staging bucket type. Real latency must be measured from a Lambda in us-west-2.

## ADR-005: Staging area and Go client — 2026-10-21

- **Staging lives in the data bucket**, under `storage.staging_prefix` (`staging/`), separate from
  `tables/`. This closes the plan's open "staging bucket type" item: no second bucket, and the
  catalog only lists `tables/`, so staged files are never mistaken for tables.
- **Go client: `lancego/`** (module `github.com/ivanjoz/athena-lance/lancego`). Converts `[]T` to Arrow
  from `lance:"name|*,index=…,sort=…,compress=…"` tags. Its wire types in `lancego/protocol.go`
  are the contract the Rust service must implement (plan §4).
- **`lance:"*"` converts the Go field name to snake_case** (`CustomerID` → `customer_id`). All column
  names must match `^[a-z][a-z0-9_]{0,62}$`, checked in the client as well as the service. Lowercase
  names never need quoting in DataFusion SQL; mixed-case names would (verified in the interop check).
- Upload from Go with aws-sdk-go-v2 to the S3 Express bucket works (CreateSession handled by the SDK).

## ADR-006: Compaction (`compact` op) — 2026-10-21

- **Request** (Go `Table.Compact` → SQS FIFO, group = table):
  `{"op":"compact","table":…,"operation_id":…,"max_file_mb":50,"max_files":20,"max_tasks":10}`.
  Zero/omitted limits use `[compaction]` in config.toml.
- **Rule:** adjacent fragments are grouped; a group closes when the next fragment would exceed
  `max_file_mb` OR `max_files`, so both limits hold. Fragments at or above the size limit, or with an
  unknown size, are boundaries and never rewritten. Single-fragment groups are skipped. At most
  `max_tasks` groups per run; the report says whether more remain.
- **Implementation:** a custom Lance `CompactionPlanner` (`spikes/spike-a/src/compaction.rs`, moves to
  the service in Phase 2). Lance does the rewrite, index remap and commit. `target_rows_per_fragment` is
  set above any group so each group becomes exactly one file; `max_bytes_per_file` is the hard cap.
  Fragment sizes come from the manifest (`file_size_bytes`), so planning makes no S3 requests.
- *(Superseded by ADR-008: compaction now holds the per-table lease lock, as there is no SQS.)*
- **Concurrency: no lock.** Compaction goes through the table's FIFO group, so it never overlaps an
  ingest of the same table. As a safety net, Lance's conflict resolver treats Rewrite vs Append as
  compatible (rebased automatically) and Rewrite vs Delete/Update/Rewrite on the same fragments as a
  retryable conflict, so data is never lost. Readers keep using the old version, and old files are only removed by
  `cleanup_old_versions` after a retention period.
- **A lock is possible if ever needed:** S3 Express supports `If-None-Match: *` create, `If-Match`
  overwrite and `If-Match` delete (all verified on our bucket on 2026-10-21), enough for a lease lock.
- **Verified end to end** on S3 Express: 10 fragments (~120 KB) with limits 1 MB / 4 files → plan
  `[0..4, 4..8, 8..10]` → 3 files, while a concurrent append committed. 55,000 rows and sum preserved,
  every file under the limit, BTREE index remapped and point lookups correct.

## ADR-007: Partitions, partition registry and write confirmation — 2026-10-22

Modeled on the smartberry datalake (`backend-golang/aws/glue.go`, `parquet.go`): a table is declared
like a `GlueTable`, rows are grouped by `PartitionKeys`, each partition has a hash, unchanged partitions are
skipped, and the ledger records hash + `parquet_id` + `records_updated` per partition.

- **A partition is logical, not a file.** One Arrow file sent by Go is one *batch* and may hold
  many partitions. Lance stores it as fragments, and compaction later merges fragments across batches.
  Partitions are identified by the values of the `PartitionKeys` columns, keyed as
  `"filial_id=1/fecha=2026-10-01"` (Hive style, values URL-path-escaped).
- **Go API** (`lancego`): `TableDef{Name, PartitionKeys, SortKey, Indexes}` + `NewTable[T]`.
  `Table.Save(rows)` groups by partition, hashes each (Table.HashFunc, default `DefaultHash`: an
  order-independent sum of per-row FNV-1a 64), reads the registry, skips equal hashes, and sends the
  rest as `replace_partitions` requests (≤ `ingest.max_rows_per_request` rows; a partition is never
  split). It then waits for each batch to be committed. `DeletePartitions`, `Partitions` and `Wait` complete the API.
  Optional `GetParquetID() int64` on the row type → partition ID; `SaveOptions.RecordsUpdated` →
  stored as is, like `GlueTable.RecordsUpdatedByParquetID`. Hash on the wire: 16 hex digits.
- **Replace = one atomic Lance commit**: an uncommitted delete of the partitions' rows plus an
  uncommitted insert of the new fragments, committed as one `Operation::Update`. Fully covered fragments
  are dropped, partially covered ones get deletion files, and no reader sees a partition missing or
  duplicated. A partition with 0 rows is a delete. Verified on S3 Express
  (`spikes/spike-a/src/bin/partition_replace.rs`): v5 → v6 in one commit, other partitions untouched,
  old version still readable, BTREE index correct.
- **Registry and batch status: DynamoDB `smartberry-lance-ledger`** (on-demand, us-west-2, created
  2026-10-22). Keys are `pk = <table>` with `sk = "p#<partition key>"` → {values, id, hash, records_updated, rows,
  committed_at (unix s), version, batch_id}, or `sk = "b#<batch_id>"` → {status pending|committed|failed,
  version, committed_at, error}.
- **Consistency between Lance and DynamoDB:** the Lance commit carries `svc.batch_id` and the partition
  hashes in its transaction properties, so it is the source of truth. DynamoDB is written after it. If the
  Lambda dies in between, SQS redelivers. The service finds `svc.batch_id` in the recent
  transactions, skips the write and only completes DynamoDB.
- **Confirmation:** Go waits by polling `get_batch` (250 ms, doubling up to 2 s, timeout
  `ingest.wait_timeout_seconds`), keeping the SQS FIFO queue (per-table ordering, retries, DLQ). The
  confirmed `version` lets queries require a minimum version per table.
- Partitioned tables reject `Insert` (append would duplicate partitions); use `Save`.
- *Superseded in part by ADR-008: no SQS; writes are synchronous invocations under a table lock.*

## ADR-008: No SQS — synchronous writes under a per-table lease lock; the service crate — 2026-10-22

- **Why:** in account <aws-account-id> our user cannot create SQS queues, CloudFormation stacks or IAM roles.
  Functions must be named `smartberry*` and use the shared role `<lambda-role>`.
  That role's policies grant `s3:*Object`, DynamoDB and `lambda:Invoke*` on `smartberry*`, but not
  `s3express:CreateSession`, so our bucket has a bucket policy granting it to that role (`deploy/setup.sh`).
- **Writes** (`ingest`, `replace_partitions`, `compact`) are synchronous `Invoke`s of
  `smartberry-lance-ingest` (timeout 900 s). The response arrives after the commit, so it is the
  confirmation; `get_batch` polling remains only for `SaveOptions.NoWait` (async `Event` invoke).
- **Per-table serialization:** a lease lock `s3://<bucket>/locks/<table>.json` (`service/src/lock.rs`).
  It is acquired with `If-None-Match` create, or by an `If-Match` takeover of an expired or released lease.
  It is renewed every lease/3 with `If-Match`. `lock.check()` runs right before the commit (`LOCK_LOST`)
  and release sets `expires_at = 0`. A writer waits up to `lock_wait_seconds`, then gets `TABLE_BUSY`
  with the holder in `details`. Lance's conditional commit still protects data if a lease is lost.
- **Idempotency:** `batch_id` / `operation_id` in the ledger. A `committed` batch is returned with
  `already_applied`. For a `pending` batch, `svc.batch_id` is looked up in the last 50 transactions, and
  if found only the ledger is completed. The Go client retries unknown outcomes (transport, `INTERNAL`,
  `LOCK_LOST`) with the same ID.
- **Service crate** `service/` (lib + `bootstrap` + `lance-cli`). It runs the same handler locally
  against the real bucket and ledger; Go uses it when `LANCEGO_CLI=<path to lance-cli>`. Both functions
  use the same binary. The write path:
  - validate the staged IPC against the table schema (`SCHEMA_MISMATCH`);
  - sort by `sort_key`;
  - check every row belongs to a declared partition and every partition's row count matches
    (`PARTITION_MISMATCH`);
  - delete + insert in one `Operation::Update` commit;
  - build missing spec indexes or `optimize_indices`;
  - write the partition registry and the committed batch.
- **`table_info`** (and `describe_table` = without detail) reports:
  - version, rows and deleted rows;
  - files: count, size distribution in buckets, unknown sizes;
  - storage: objects under `data/` not referenced by the current version;
  - versions eligible for cleanup;
  - index coverage (fragments not indexed, segments) and missing spec indexes;
  - the compaction preview with the default limits;
  - the registry summary;
  - the lock and the last 20 batches (pending / failed counts).
  - `detail=true` adds, per fragment, the files, rows, deletions and min/max of the partition and sort
    columns, plus overlapping ranges per column (pruning quality) and how many fragments each
    partition spans.
- **`compact`** also runs `cleanup_old_versions(version_retention_hours)`, which is what deletes
  replaced files. It runs after the table lock is released (Lance's cleanup is safe next to
  writers), so a long cleanup no longer makes writers wait; a failed cleanup is reported in
  `cleanup.error` and does not undo the compaction.
- **Auto cleanup (2026-12):** create_table, and compact for older tables, store
  `lance.auto_cleanup.interval = service.auto_cleanup_interval` (default 100) and
  `lance.auto_cleanup.older_than = <version_retention_hours>h` in the table config. Every 100th
  commit, the writer deletes the versions past the retention. Before, versions only went away on
  `compact`; tables written every few minutes and never compacted reached ~11,000 versions.
- **`table_info` counts versions from one listing of `_versions/`** (number and write time of each
  manifest), not `Dataset::versions`, which reads every manifest one after another. With ~11,000
  versions that read took longer than the control function's 120 s timeout.
- **Verified 2026-10-22 with `lance-cli` against S3 Express + DynamoDB** (Go example `examples/sales`):
  - create_table: 4 indexes built on the first write.
  - Save of 6 partitions / 3000 rows: one commit.
  - Unchanged re-save: 0 sent, 0.7 s.
  - One changed row: only its partition was replaced (`rows_deleted` 500).
  - Delete of a partition: a fully deleted fragment was dropped.
  - compact: 4 fragments became 1, deletions materialized, indexes remapped, 3000 rows.
  - A re-sent committed `batch_id` returned `already_applied`.
  - A held lock gave `TABLE_BUSY` with the holder; an expired lock was taken over.
  - Two concurrent Saves were both committed, serialized by the lock.
  - Version history checked independently with pylance.
- **Target:** AWS Lambda arm64 (Graviton), `provided.al2023`, built with
  `cargo lambda build --profile lambda --arm64` (`deploy/deploy.sh`).
- **Deployed 2026-10-22:** `smartberry-lance-control` (1024 MB, 120 s) and `smartberry-lance-ingest`
  (3008 MB, 900 s, 2 GB /tmp), with the same zip.
  - The binary is 139 MB and the zip 56 MB, over the 50 MB direct-upload limit, so the code is
    uploaded to `s3://smartberry-artifacts/lance-lambda/function.zip` (`lambda.code_bucket` /
    `code_key`).
  - Go → Lambda end to end:
    - table_info 2.0 s, including a cold start (init 260 ms).
    - Save of 3 partitions: 3.4 s client side; the commit invocation takes 0.8–1.1 s and 114 MB.
    - compact: 3 fragments became 1.
  - The bucket policy for `s3express:CreateSession` was enough; no IAM change was needed.

## ADR-009: Query (`query` / `explain` ops, `smartberry-lance-query`) — 2026-10-22

- **Function:** `smartberry-lance-query` (3008 MB, 30 s), same zip and binary as the other two,
  deployed by `deploy/deploy.sh`. Limits and defaults live in `[query]` in config.toml.
- **Dynamic catalog without a SchemaProvider:** each request parses the SQL, takes the table names
  it references (`resolve_table_references`, CTEs excluded) and registers each table in a fresh
  `SessionContext` as a `LanceTableProvider` (unordered scans). Datasets are cached per process
  (shared Lance session: index and metadata caches stay warm), so a table created at runtime is
  queryable with no redeploy, and the response can report the exact version read per table.
  Only bare names (or `public.<name>`) matching the table-name rule are accepted, so SQL can never
  name a path, another catalog or `information_schema`.
- **Freshness:** a cached table is checked (`latest_version_id`) at most every
  `query.freshness_seconds`; when it moved, `checkout_latest`. `min_versions: {table: v}` forces the
  check, giving read-your-writes with the version `Save` confirmed (`SaveResult.Version()`), or
  `VERSION_NOT_AVAILABLE`.
- **Read-only:** `SQLOptions` without DDL, DML or statements (`SET`), so only queries plan.
  Errors in the SQL → `SQL_ERROR`; memory pool exhausted → `RESOURCES_EXHAUSTED`; timeout →
  `QUERY_TIMEOUT`.
- **Limits:** `max_rows` is pushed as `LIMIT max_rows+1` (the extra row only detects truncation)
  and rows stop being added once the JSON reaches `query.max_response_bytes` (sync Lambda responses
  are capped at 6 MB); both set `truncated`. The DataFusion memory pool is `memory_fraction` of
  `AWS_LAMBDA_FUNCTION_MEMORY_SIZE`; sorts and joins spill to /tmp beyond it.
- **Response:** `columns` (name, Arrow type, nullable), `rows` (arrow-json with explicit nulls;
  timestamps RFC 3339 with the zone, binary as hex), `row_count`, `truncated`, `stats`
  (elapsed / plan / exec ms, `bytes_read` and `get_requests` from a Lance `IOTracker` wrapped
  around the query datasets' object store, `cold_start`, `dataset_versions`). `explain` runs
  `EXPLAIN ANALYZE` and returns the text in `plan`.
- **Go:** `Client.Query`, `Client.Explain(ctx, sql, opts)`, `Table[T].Query` → `[]T`, and
  `DecodeRows[R]` for any lance-tagged struct (aggregates).
- **Verified locally** (unit tests on a local Lance table with a BTREE index): JSON rows and
  aggregates, truncation by rows and by bytes, DDL/DML/SET and qualified names rejected, and
  EXPLAIN ANALYZE of `WHERE id = 42` showing `ScalarIndexQuery ... @id_btree(BTree)` under the
  `LanceRead` (the filter is answered by the index: 1 row scanned).
- **Verified with `lance-cli` against S3 Express** (table `ventas`, version 30, from a workstation,
  so every GET includes the internet round trip, ~175 ms):
  - group by region: 4 rows, 6 GETs, ~100 KB read; cold 2.8 s (1.8 s opening the dataset).
  - `WHERE id = 42` warm: `ScalarIndexQuery @id_btree`, 1 GET, ~180 ms.
  - `max_rows: 3` → 3 rows, `truncated`; `DELETE` → `SQL_ERROR`; unknown table → `TABLE_NOT_FOUND`.
  - Go `examples/sales -query -explain` through `LANCEGO_CLI`: aggregate decoded with `DecodeRows`,
    `SELECT *` decoded into `[]Venta` (nullable float, UTC timestamps), plan printed.
- **Not yet deployed:** `smartberry-lance-query` does not exist yet; Lambda latency is unmeasured.
- **Superseded by ADR-011:** queries run on `smartberry-lance-ingest`; there is no query function.

## ADR-010: The Go library takes its configuration from the backend — 2026-10-22

There are three actors: the **backend** (the application consuming this project), the **Go
library** `lancego` (the bridge that stages files and invokes the functions) and the **Rust
service** on Lambda. The configuration belongs to the backend, which keeps it wherever it wants.

- `lancego` reads no files or environment variables. `LoadConfig`, the `$LANCE_CONFIG` lookup and
  `LANCEGO_CLI` / `LANCEGO_CLI_LOGS` were removed from the library.
- `lancego.Config` is a flat struct: `ControlFunction`, `IngestFunction`, `QueryFunction` and
  `Bucket` are required (`QueryFunction` removed in ADR-011); `Region` / `Profile` (used by `New`), `StagingPrefix`, `BatchRows`,
  `MaxRowsPerRequest`, `WaitTimeout` have defaults; `LocalCLI` / `LocalCLILogs` replace the env
  vars for development. `New` and `NewWithAWS` validate it and return an error naming every
  missing field (`NewWithAWS` now returns `(*Client, error)`).
- `config.toml` stays the configuration of the Rust service, the deploy scripts and the examples.
  `examples/sales` plays the backend: it reads `config.toml` (and `LANCEGO_CLI`) itself and
  builds the `Config`. The TOML parser remains in `go.mod` only because the example lives in the
  same module; the `lancego` package does not import it.

## ADR-011: Two functions; queries run on lance-ingest — 2026-10-22

- **Functions:** `smartberry-lance-control` (1024 MB, 120 s: metadata ops) and
  `smartberry-lance-ingest` (4096 MB, 900 s, 2 GB /tmp: writes, compaction, `query` / `explain`).
  `smartberry-lance-query` (ADR-009) was never deployed and is dropped.
- **Why:** both data paths want the same thing, memory (= CPU) and /tmp to spill to. A third
  function only added a deploy target and a config field. The one thing the query function gave,
  a short timeout, does not need a function: the service already cuts each query with
  `tokio::time::timeout` (`ops/query.rs`), so `query.default_timeout_ms` = `max_timeout_ms` =
  30000 is the query limit, independent of the 900 s that writes need.
- **Memory:** 3008 → 4096 MB. The DataFusion pool is `memory_fraction` of the function memory.
  Queries and writes run in separate invocations (separate containers), so they do not share it.
- **Go:** `lancego.Config.QueryFunction` is removed; `Client.Query` / `Explain` invoke
  `IngestFunction`. `ControlFunction`, `IngestFunction` and `Bucket` are the required fields.
- **Trade-off accepted:** queries and writes share the function's concurrency and its logs. If
  queries ever need their own concurrency limit or provisioned concurrency, a second function
  name pointing at the same zip is a config change again.

## ADR-012: One file per partition; partition keys are indexed — 2026-10-22

Plan and measurements: `docs/plan-archivo-por-particion.md`. **Not compiled or deployed yet.**

- **Problem:** the first real load (smartberry weather, ~10.9 M rows) left one file per *write* (one per
  ubicación, all its years), and a query for one ubicación and one day opened all 163 files (73 MB,
  ~385 ms) because Lance 13 skips files only through scalar indexes and the tables had none.
- **Write:** `replace_partitions` splits the sorted batch by partition key and writes each group with
  its own `InsertBuilder`; all files go into the one `Update` commit (still atomic). A partition is one
  file, and replacing it removes the old file whole (no deletion files). `ingest` is unchanged.
- **Spec:** `validate` adds a BITMAP index on every partition key that has no BTREE/BITMAP declared.
  `ensure_indexes` builds it on the first write and refreshes it on every write.
- **Compaction:** partitioned tables are never merged (it would mix partitions); `compact` only cleans up
  old versions for them and `table_info` no longer recommends it.
- **Replace** (removed by ADR-015: `update_schema` and `drop_table`): `create_table` with `replace: true` overwrites an existing table with an empty version
  (`WriteMode::Overwrite`, which also drops its indexes) and deletes its partition registry. Overwrite
  rather than deleting the prefix keeps versions increasing, so the query engine's dataset cache never
  sees an old version number with new data. `lancego.CreateOptions.Replace`.
- **Cost accepted:** more, smaller files (1289 per weather table instead of 163): full-table scans do
  more GETs. The screens always read one ubicación.

## ADR-013: Query result cache in the data bucket — 2026-10-22

**Not compiled or deployed yet.**

- **Where:** `s3://<bucket>/<query.cache_prefix>/query/<sha256>.json` in the S3 Express bucket, so
  every container of lance-ingest shares it (an in-memory cache would be per container and lost on a
  cold start). One object per key, overwritten when the query runs again.
- **Key:** SHA-256 of a format version, the resolved max_rows, `query.max_response_bytes` and the SQL
  text as sent (no normalization: different whitespace is a different entry). The SQL is stored in
  the entry and compared on read.
- **Freshness by age, chosen per request:** `cache_seconds` 0 = `query.cache_default_seconds` (300),
  negative = off (not read, not written), > 0 = that age capped at `query.cache_max_seconds` (86400).
  A write does not invalidate entries (that would need a per-table index of entries); a request with
  `min_versions` skips an entry computed at an older version, so read-your-writes still holds.
- **Scope:** the `query` op only. `explain` always runs (it is for looking at a run). The Trino API
  does not use it.
- **Never fails a query:** a read or write error is logged and the query runs as if there were no entry.
  Errors and timeouts are not cached; truncated results are (the same request truncates the same way).
- **Cleanup:** a bucket lifecycle rule expires the prefix after 1 day (`deploy/setup.sh`).
- **Cost accepted:** a miss costs one GET (404) before running and one PUT after it (up to 5 MB).

## ADR-014: Read-only HTTP API with an API key — 2026-10-22

**Not compiled or deployed yet.**

- **Problem:** the Go client invokes the functions with IAM, which only works from the account
  that owns them. Smartberry's dev backend lives in another AWS account, and a developer machine
  should not need prod credentials to read.
- **API:** `POST /v1/lance` on the ingest Function URL (the one the Trino API already uses; auth
  NONE). The body and response are the direct-Invoke request and envelope, so lancego only swaps
  its transport (`Config.Endpoint` + `APIKey`). Auth: `Authorization: Bearer <[api] read_key>`,
  compared hashed and in constant time; an empty key rejects everything.
- **Read-only:** `Request::is_read_only` (query, explain, list_tables, describe_table, table_info,
  list_partitions, get_batch); anything else answers `READ_ONLY`. lancego refuses uploads and async
  requests (`ErrReadOnly`) before sending them.
- **Key:** smartberry's `APR_TOKEN`, which its non-prod environments already use to call prod.
- **Who writes:** only the prod Lambda invokes directly. Smartberry decides with
  `IS_PROD && !IS_LOCAL`; dev and local (even with `-env prod`) read through the API and don't send
  to Lance.
- **Errors:** the API answers its own errors (bad key, bad body) as envelopes, so the client decodes
  them like any service error.

## ADR-015: Schema changes in place; dropping a table is its own op — 2026-10-22

Deployed 2026-10-23 (lancego v0.1.3). Replaces the Replace option of ADR-012.

- **Problem:** a new or removed struct field made every write fail with `SCHEMA_MISMATCH`, and the
  only way out was `create_table` with `replace`, which emptied the table. Changing the schema must
  never delete the data; deleting a table must be an explicit call.
- **`update_schema` / `create_or_update`** (same body as `create_table`; `ops/schema.rs`): compares
  columns by name. New column → `add_columns` with `AllNulls` (metadata only; nullable in the table
  because the existing rows have none). Missing column → `drop_columns` (metadata only). Not null →
  nullable → `alter_columns`. Type change, or a change of compression of an existing column →
  `SCHEMA_MISMATCH`; partition keys, sort key, storage version → `TABLE_EXISTS_SPEC_MISMATCH`;
  nothing is committed in either case. Indexes follow the spec (dropped / built). Each step is its
  own commit under the table lock; the plan is computed from the table each time, so calling again
  after a failure converges. Runs on the ingest function (index builds read the whole table).
- **Column order no longer matters:** `schema_diff` ignores it and writes take the staged columns by
  name (`add_columns` appends at the end, the struct may have the field anywhere).
- **Writes and compaction re-read the latest version after taking the lock** (they open the table
  before waiting for it), so they validate against a schema changed meanwhile.
- **`drop_table`** (`Client.DropTable`): deletes every object under `tables/<name>.lance/`, the
  manifests (`_versions/`) first so readers stop seeing the table even if the rest fails (calling
  again deletes what is left), then the partition registry. `create_table` never overwrites;
  `replace` is gone.
- **Recreated tables:** versions start again at 1, so the query engine's dataset cache compares the
  latest manifest's ETag and not only its version number (Lance does the same in `checkout_latest`).
  Cached query results of a dropped table can still be served until they expire (`CacheSeconds`).

## ADR-016: Index refresh by type; create_table does not wait for writers — 2026-10-23

Analysis and measurements: `docs/escrituras-concurrentes-y-costo-de-indices.md`. Deployed 2026-10-23 (lancego v0.1.3).

- **Problem:** `ensure_indexes` refreshed with `OptimizeOptions::default()`, which merges the single
  segment of each index with the new data. For BITMAP and BTREE that rewrites the whole index, so every
  write cost the size of the table (smartberry monitoreos: p50 1.9 s → 63 s during the bulk copy, OOM
  and timeouts on lance-ingest). And `create_table` if_not_exists waited for the table lock (300 s)
  on the control function (120 s timeout), which timed out behind any long write.
- **ZONEMAP:** refreshed in place (`OptimizeOptions::merge(1)`). Lance's zone map `update` keeps the
  old zones and trains only the new rows, so the cost is what was written. Two zone map segments are
  never left behind: merging them rescans the whole column (`can_merge_segments` in lance
  `index/append.rs`). With one file per partition (ADR-012) the zones of a partition key are exact,
  so a ZONEMAP declared on a partition key replaces the automatic BITMAP (`spec::validate`).
- **BITMAP / BTREE:** refreshed by append (`OptimizeOptions::append()`): one delta segment covering only
  the new fragments. Past `compaction.max_index_segments` (default 32) segments, the same write merges
  them into one (`merge_index_segments`), which is the only write that pays for the whole column.
- **`compact`** also builds spec indexes not built yet (`indexes_built`).
- **`create_table` if_not_exists** answers without the lock when the table exists with the same spec
  and schema (reading a version is safe during a commit); a mismatch or a missing table takes the
  lock. Its `table` is a summary read from the opened version alone (version, rows, fragments,
  columns, spec): clients call it before every write, so its cost must not grow with the table's
  history. It used to be the full `table_info`, whose version listing timed out on a table with
  ~11,000 versions and failed every write of that table (2026-11-25 → 2026-12-11). `create_table` and `drop_table` wait `service.control_lock_wait_seconds` (default 60) so they
  answer TABLE_BUSY before the control function's timeout.
- **Cost accepted:** deleted fragments leave stale zones in a zone map (filtered out against the live
  fragments at query time) until the index is retrained.


## ADR-017: Writes lock their partitions, not the table; indexes no longer fail a write — 2026-12-02

**Not deployed yet.** Tests: `cargo test -p lance-service` (37 pass). Verified with `lance-cli` against
S3 Express + DynamoDB through `lancego/examples/concurrent`.

- **Problem:** the table lock (ADR-008) serialized every write of a table, even of partitions that
  share nothing: three writers of three partitions queued, and the ones at the back got `TABLE_BUSY`
  or lost the lease. And `ensure_indexes` ran inside the write, so a failed index refresh marked a
  batch `failed` after its rows were committed.
- **What Lance already does:** two `Update` commits that touch different files don't conflict; the
  second is rebased (`conflict_resolver.rs`, `check_update_txn`). With one file per partition
  (ADR-012), writers of different partitions that read the same version all commit
  (`different_partitions_commit_from_the_same_version`).
- **Why a lock per partition is still needed:** Lance refuses two replaces of the same existing
  partition, but two writers creating the same NEW partition share no file, both commit and the
  partition is duplicated (`the_same_partition_needs_the_lock`).
- **Partition locks** (`service/src/plock.rs`), in the ledger table with conditional writes:
  `sk = "w#<token>"` is a writer's lease (renewed every lease/3) and `sk = "l#<partition>"` a claim
  naming its writer. A claim is held while its writer's lease is alive, so renewing is one item
  however many partitions a write has, and a dead writer's partitions can be taken over when its
  lease expires. A write takes all its partitions or none (it keeps nothing while it waits, so two
  writers can't deadlock) and answers `TABLE_BUSY` after `lock_wait_seconds`. The lock key comes from
  the typed partition values, not from the key text the client sends. Only `PutItem`, `GetItem`,
  `DeleteItem` and `Query` are used: the Lambda role has no `TransactWriteItems`.
- **Whole-table operations** (`compact`, `update_schema`, `create_table`, `drop_table`, and `ingest`
  on tables without partitions) keep the table lock in S3 Express. They and the partition writers
  exclude each other with two flags, each side raising its own before reading the other's: a writer
  puts its `w#` item and then reads the table lock (held → it withdraws and waits); a table operation
  takes the table lock and then waits until no live `w#` item is left.
- **Indexes after the commit, best effort:** the write commits its rows, writes the registry and
  marks the batch committed; then it refreshes the indexes. A failure there is logged and the write
  still succeeds: files no index covers are read whole until the next write or `compact` covers them.
  Two refreshes of one index conflict in Lance (`check_create_index_txn`), so partition writers take
  turns with a lock of their own (`locks/<table>.index.json`); whoever holds it indexes every file
  committed so far, and a writer whose files are already covered does not wait for its turn.
  `ensure_indexes` commits nothing when there is nothing to cover.
- **Also:** a retry looks back 300 versions (was 50) for its own commit, since other writers keep
  committing meanwhile. `table_info` lists the running partition writers (`operations.writers`). Each
  write logs where its time went (`write stages`: `lock_ms`, `commit_ms`, `index_ms`).
- **What is still shared:** the table's manifest and indexes. Every commit rewrites the manifest and
  commits take turns (optimistic: the loser reloads and tries again). Measured from a workstation
  (175 ms per S3 request, debug build), 6 writers of 6 different cartillas of one table: all
  committed, in 33–39 s in total against 72 s one after another (12 s each alone); the last writer's
  commit waited 29 s behind the others'. Inside AWS a commit attempt is some 10 times shorter; not
  measured yet. ADR-018 removes this for tables that can be split.

## ADR-018: Buckets — a table split into N independent tables, in the Go client — 2026-12-02

**lancego only; needs no service deploy.** Tests: `go test ./lancego` and `examples/concurrent -buckets`.

- **Problem:** some tables have thousands of partitions that are never queried together (smartberry
  evaluaciones: ~10,000 cartillas, each read on its own). One Lance table makes them share a
  manifest, the indexes and their commits (ADR-017). One table per cartilla would be 10,000 tables.
- **`TableDef.Buckets` / `BucketKey`:** the partitions are spread over N tables named
  `<Name>_00 … <Name>_99` (the digits of N-1), by the value of one partition key: an integer modulo N,
  or the FNV-1a hash of a string modulo N. The bucket key is a partition key, so a partition is
  always whole in one bucket. `Buckets` and `BucketKey` can't change once there is data.
- **In the client, not the service:** each bucket is an ordinary table for the service, so locks,
  ledger, schema changes, compaction and queries need nothing new. The bucketed `Table` routes:
  `Save`, `DeletePartitions` and `Partitions` go to the buckets concerned (in parallel,
  `Config.BucketParallelism`); `Create`, `UpdateSchema`, `CreateOrUpdate` and `Compact` to all;
  `Bucket(value)` / `Buckets()` give the table to query or inspect. Batch IDs end in `-b<bucket>`.
- **Cost accepted:** *(queries and the Trino catalog: superseded by ADR-019, readers see one table)*
  a `Save` or `DeletePartitions` over several buckets is one commit per
  bucket, not one atomic commit; `Create` and schema changes are N requests.
- **Measured** (same setup as ADR-017): 6 writers over 6 buckets took 12.5 s each, the same as one
  writer alone.

## ADR-019: Readers see a bucketed table as one table — 2026-12-02

**Not deployed yet.** Tests: `cargo test -p lance-service` (42 pass). Verified with `lance-cli` against
S3 Express: `examples/concurrent -buckets 6` and Trino requests.

- **Problem:** with ADR-018 a query had to name the bucket table (`evaluaciones_34`), and the Trino
  API (Tableau, DBeaver) listed `evaluaciones_00 … _99` as 100 tables.
- **Registration:** a create_table / update_schema of a bucket carries
  `bucket_of: {table, buckets, bucket_key}` (lancego sends it). The service checks it (the name is
  one of the N bucket names, the key is a partition key) and writes `tables/<table>.buckets.json`.
  Once written it can't change: a different `buckets` or key is `TABLE_EXISTS_SPEC_MISMATCH`.
  `drop_table` of the logical name removes only the registration; the bucket tables are dropped
  one by one.
- **Reading** (`ops/buckets.rs`, `BucketedTable`): a name that is not a table but is registered
  resolves to a DataFusion table over its buckets. The filters DataFusion pushes down decide which
  buckets are opened: `key = v`, `key IN (...)`, `OR` of those, and an `AND` with anything else read
  only the buckets of those values (computed like lancego's `bucketIndex`: integer modulo N, FNV-1a
  of a string modulo N). Any other query reads every bucket as a union. A bucket not created yet
  reads as empty. Every bucket applies the filters itself (Lance scalar indexes as usual).
- **Where it applies:** the `query` / `explain` ops (and the read-only HTTP API, the same handler)
  and the Trino API. In Trino, `information_schema` / `system.jdbc` list the logical table (columns
  from bucket 0) and not its buckets, which can't be named either (`TABLE_NOT_FOUND`). The `query`
  op still accepts a bucket name, for checks of one bucket.
- **Versions:** `dataset_versions` in the query stats lists the bucket tables read, and
  `min_versions` is keyed by bucket table, which is what `SaveResult.Versions()` returns. A table
  name seen as bucketed is re-checked after `query.freshness_seconds`; ordinary tables never look for
  a registration (only a name that is not a table does).
- **Measured** (workstation, 6 buckets): `WHERE cartilla_id = X` read exactly one bucket for each of
  6 cartillas; `SELECT count(*)` over the logical table read the 6 and returned 6,000 rows; Trino
  answered `information_schema.tables` with the single name, `IN (1002, 1004)` with both cartillas,
  and refused `zz_prueba_concurrencia_3`.

## ADR-020: Strings travel dictionary-encoded — 2026-12-03

- **Problem:** the Arrow IPC files lancego stages carry string columns as plain utf8, so a value
  repeated in every row (a category, a state, a URL shared by the rows of one evaluation) is in the
  file once per row. zstd shrinks that but the service still decodes and holds every copy.
- **Decision:** lancego writes top-level `string` / `*string` columns as `dictionary<int32, utf8>`
  in the staged files (`WriteIPC`), a new dictionary per record batch (an IPC replacement
  dictionary, not a delta). The table schema (`SchemaOf`, create_table) stays utf8: the dictionary
  is only the wire format. A column tagged `nodict` is sent plain; strings inside lists and structs
  are always plain.
- **Service:** `schema_diff` accepts a file column that is a dictionary of the table column's type
  (`spec::wire_compatible`), and `read_source` casts it to the table type before writing. Any other
  difference is still `SCHEMA_MISMATCH`.
- **Rollout:** the service first. An older service rejects a dictionary column with
  `SCHEMA_MISMATCH` (`type Dictionary(Int32, Utf8) in file, Utf8 in table`), so a lancego with this
  change needs the service deployed.
- **Measured** (synthetic, 500,000 rows, two repetitive text columns and one URL every 40 rows,
  zstd): 8.2 MB plain, 2.1 MB with dictionaries. The Rust reader was checked against a file written
  by arrow-go (`reads_a_lancego_file_with_dictionary_strings`).
- **PartitionWriter:** the same encoder (`ipcEncoder`, record batches of at most 64 MB uncompressed)
  is exposed as `Table.NewPartitionWriter()`, which encodes a partition by parts into one upload
  file and sends it as one `replace_partitions`. The caller never holds the partition as `[]T`; the
  hash is `DefaultHash` summed per `Write`, so the result is the same as `Save` of all the rows.
- **Measured on smartberry evaluaciones** (cartilla 17008, week 2634, local `lance-cli`): 1,821,907
  detail rows go up as 5.6 MB (9.2 MB plain) and 130,000 wide rows as 0.8 MB (5.7 MB plain). Holding
  them as `[]T` for `Save` took 3.9 GB and 2.1 GB of Go heap; through `PartitionWriter` the whole sync
  grows by ~275 MB, and with `GOMEMLIMIT=4096MiB` it peaks at 3.9 GB RSS. The service's
  `replace_partitions` peaks at 1.3 GB RSS (23 s) and 0.8 GB (18 s).
