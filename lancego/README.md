# lancego

Go client for the Lance service. Converts a `[]T` of structs to Apache Arrow using
`lance` struct tags and sends it to the service (plan §4, §7).

Tables are declared like `GlueTable` in the smartberry datalake: a `TableDef` with partition keys
and sort order, and a row struct whose tags define the columns.

```go
type Venta struct {
	FilialID int16     `lance:"filial_id"`
	Fecha    string    `lance:"fecha"`
	ID       int64     `lance:"id,index=btree"`
	Region   string    `lance:"region,index=bitmap"`
	Amount   *float64  `lance:"*"`            // column "amount" (field name in snake_case), nullable
	SoldAt   time.Time `lance:"sold_at,index=zonemap"`
	Internal string                           // no tag: not a column
}

// Optional, as ParqRegLedger: the partition as one integer, stored in the registry.
func (v Venta) GetParquetID() int64 { ... }

var VentasDef = lancego.TableDef{
	Name:          "ventas",
	PartitionKeys: []string{"filial_id", "fecha"},    // like GlueTable.PartitionKeys
	SortKey:       []string{"region", "sold_at"},     // like IcebergSortOrder
}

client, _ := lancego.New(ctx, lancego.Config{...}) // see Configuration
ventas, _ := lancego.NewTable[Venta](client, VentasDef)

ventas.CreateOrUpdate(ctx, lancego.CreateOptions{}) // creates it, or adds/drops columns to match Venta
res, _ := ventas.Save(ctx, rows, lancego.SaveOptions{})  // returns once the data is committed
parts, _ := ventas.Partitions(ctx)                       // key, hash, id, rows, committed_at, version
ventas.DeletePartitions(ctx, []any{1, "2026-10-01"})
found, _, _ := ventas.Query(ctx, "SELECT * FROM ventas WHERE customer_id = 'C00007'",
	lancego.QueryOptions{MinVersions: map[string]int64{"ventas": res.Version()}}) // []Venta
```

## Configuration

The application (the backend using this library) fills `lancego.Config` from its own settings,
wherever it keeps them; the library reads no files or environment variables.

```go
client, err := lancego.New(ctx, lancego.Config{
	Region:          "us-west-2",
	Bucket:          "smartberry-lance-data--usw2-az1--x-s3",
	ControlFunction: "smartberry-lance-control",
	IngestFunction:  "smartberry-lance-ingest",
})
// or, with an aws.Config the application already loaded:
client, err := lancego.NewWithAWS(cfg, awsCfg)
```

| Field | Required | Default / meaning |
|---|---|---|
| `ControlFunction`, `IngestFunction` | yes (not with `Endpoint`) | Lambda names or ARNs: control ops go to the first; writes, compaction and queries to the second |
| `Bucket` | yes (not with `Endpoint`) | S3 Express bucket of the service (write batches are staged there) |
| `Endpoint`, `APIKey` | no | read-only client without AWS credentials (see below) |
| `Region`, `Profile` | no | used by `New` to load credentials; empty profile = default chain (role) |
| `StagingPrefix` | no | `staging` |
| `BatchRows` | no | 65536 rows per Arrow record batch in uploaded files |
| `MaxRowsPerRequest` | no | 1,000,000 rows per write request (one commit) |
| `WaitTimeout` | no | 15 min, for `Wait` when ctx has no deadline |
| `LocalCLI`, `LocalCLILogs` | no | development: run requests through a local `lance-cli` instead of Lambda |

`New` / `NewWithAWS` return an error naming every missing required field. The repo's
`config.toml` is the service's and the deploy scripts' configuration; `examples/sales` reads it
(as a backend would read its own) and builds the `Config` (`examples/sales/config.go`).

**Read-only client (API key).** A caller that can't invoke the functions with IAM (another AWS
account, a developer machine) sets `Endpoint` to the ingest Function URL and `APIKey` to the
service's `[api] read_key`. Requests go to `POST <Endpoint>v1/lance` with `Authorization: Bearer`,
no AWS credentials are loaded, and only read ops work: queries, `list_tables`, `table_info`,
partition lists. Writes fail with `lancego.ErrReadOnly` (uploads) or the service's `READ_ONLY`.

```go
client, err := lancego.New(ctx, lancego.Config{
	Endpoint: "https://<id>.lambda-url.us-west-2.on.aws/",
	APIKey:   key, // from the application's own secrets
})
```

## Query

`client.Query(ctx, sql, opts)` runs read-only SQL (DataFusion) on `lambda.ingest_function`; any
table of the service can be named, including tables created after the function started.

- `Table[T].Query` decodes the rows into `[]T` by lance column name; `DecodeRows[R](res)` does the
  same for any struct with lance tags (aggregates: ``Total float64 `lance:"total"` ``).
  `res.Rows` is the raw JSON array (nulls explicit, timestamps RFC 3339, binary as hex).
- `MaxRows` (service default `query.default_max_rows`, cap `query.max_rows_limit`) and the
  service's response size limit (`query.max_response_bytes`) cut the result; `res.Truncated` says so.
- Freshness: the service caches each table and checks for a newer version every
  `query.freshness_seconds` (service setting). To read your own write, pass `MinVersions{table: res.Version()}`
  from `Save`: that table is refreshed first (or `VERSION_NOT_AVAILABLE`).
- Result cache: the service keeps each result in the bucket and answers the same query (same SQL
  and `MaxRows`) from it, without running it, while it is younger than `CacheSeconds`: 0 = the
  service default (`query.cache_default_seconds`, 5 minutes), `lancego.CacheOff` (-1) = no cache,
  > 0 = that age (cap `query.cache_max_seconds`). Writes do not invalidate it: a cached result
  older than `MinVersions` is not used, so pass `MinVersions` (or `CacheOff`) to read your own
  write. `res.Stats.CacheHit` / `CacheAgeMS` say where the result came from.
- `res.Stats`: elapsed / plan / exec ms, bytes read and GET requests, cold start, and the version
  of each table read. `client.Explain(ctx, sql, opts)` runs it with `EXPLAIN ANALYZE` into
  `res.Plan` (index use, pruning, metrics).
- Timeout: the service cuts the query at `TimeoutMS` (default and cap `query.default_timeout_ms` /
  `query.max_timeout_ms`, 30 s), inside the function: its own 900 s timeout is for writes.
- Errors: `SQL_ERROR` (syntax, unknown table/column, DDL/DML/SET, schema-qualified names),
  `QUERY_TIMEOUT` (`TimeoutMS`, default `query.default_timeout_ms`), `RESOURCES_EXHAUSTED`
  (DataFusion memory pool = `query.memory_fraction` of the function memory), `TABLE_NOT_FOUND`.

## Save: partitions, hashes and confirmation

`Save` works like `SaveRecordsToParquet`:

1. Groups rows by `PartitionKeys`. Each partition is keyed `filial_id=1/fecha=2026-10-01`.
2. Hashes each partition (8 bytes). `Table.HashFunc` sets the function; the default `DefaultHash`
   is an order-independent sum of per-row FNV-1a 64 hashes.
3. Reads the partition registry and skips partitions whose hash didn't change (`Force` sends all).
4. Sends the rest as `replace_partitions`: every old row of those partitions is deleted and the new
   ones inserted **in one atomic Lance commit**. A request carries up to
   `Config.MaxRowsPerRequest` rows and never splits a partition. The service writes **one file per
   partition**, so a replace removes the old file whole.
5. Returns when the service confirms each batch (`committed`, with the Lance version and unix time)
   or rejects it (`ErrBatchFailed`, wrapping the `*APIError`). `NoWait` sends asynchronous
   invocations instead; `Wait(batchID)` waits later.

**A partition too big to hold as Go values** goes through `Table.NewPartitionWriter()`. Each
`Write(rows)` encodes the rows straight into the upload file (zstd Arrow, strings as dictionaries)
and adds them to the hash, so the caller can reuse or drop them; `Save(ctx, opts)` sends the file
as one replace of the partition, one commit, exactly like `Save` of the same rows. Only the record
batch being filled is uncompressed in memory: 1.8 million wide rows that take ~4 GB as a `[]T`
upload as ~6 MB. Every row must be of the same partition (the first row picks it, and its bucket),
the hash is `DefaultHash` (a table with `HashFunc` is refused), and a failed `Save` can be retried
with the same file. `Abort` drops it.

```go
w, _ := tbl.NewPartitionWriter()
for lote := range lotes {   // each lote is reused by the caller
    if err := w.Write(lote); err != nil { ... }
}
res, err := w.Save(ctx, lancego.SaveOptions{})
```

Partitions are physical and indexed: the service adds a BITMAP index on every partition key (unless
the table declares a BTREE/BITMAP on it), and Lance skips files only through scalar indexes. A query
filtered by the partition keys reads only those partitions' files. `Compact` never merges files of a
partitioned table; it only cleans up old versions.

## Concurrent writes and buckets

Writes of **different partitions** of a table run at the same time: the service locks only the
partitions of each `Save`, not the table (ADR-017). Two saves of the same partition wait for each
other. They still share the table's manifest and indexes, so every commit and index refresh of the
table takes its (short) turn.

`TableDef.Buckets` removes that too, for tables with many partitions that are never queried
together. The partitions are spread over N independent tables, each with its own files, versions,
indexes and locks (ADR-018):

```go
var EvaluacionesDef = lancego.TableDef{
	Name:          "evaluaciones",
	PartitionKeys: []string{"cartilla_id", "semana"},
	Buckets:       100,           // tables evaluaciones_00 … evaluaciones_99
	BucketKey:     "cartilla_id", // default: the first partition key
}
evaluaciones, _ := lancego.NewTable[Evaluacion](client, EvaluacionesDef)

evaluaciones.Create(ctx, lancego.CreateOptions{IfNotExists: true}) // creates the 100 tables
res, _ := evaluaciones.Save(ctx, rows, lancego.SaveOptions{})      // each bucket commits on its own

// Readers see ONE table: a filter on the bucket key reads only its bucket (here _34).
found, _, _ := evaluaciones.Query(ctx, "SELECT * FROM evaluaciones WHERE cartilla_id = 1234",
	lancego.QueryOptions{MinVersions: res.Versions()})
```

- **Bucket of a partition:** an integer key modulo `Buckets` (cartilla 1234 → `_34`), or the FNV-1a
  hash of a string key modulo `Buckets`. It decides where the rows already are, so `Buckets` and
  `BucketKey` can't change once the table has data.
- **Writers see N tables, readers see one** (ADR-019). `Create` registers `evaluaciones` in the
  service; `Query` and the Trino API (Tableau, DBeaver) use that name. A filter on the bucket key
  (`=`, `IN`, `OR` of those) reads only its buckets; anything else reads every bucket. The Trino
  catalog lists `evaluaciones` and hides `evaluaciones_00 … _99`.
- **Dropping:** `Client.DropTable("evaluaciones")` removes the registration only; drop each bucket
  table (`Buckets()[i].Name()`) after it.
- **`Save`** groups the partitions by bucket and saves the buckets in parallel
  (`Config.BucketParallelism`, default 8). Each bucket is its own commit: if one fails, the others
  are saved and the error names the bucket table. `SaveResult.Versions()` gives the version of each
  table written.
- **`Create`, `UpdateSchema`, `CreateOrUpdate`, `Compact`, `Partitions`, `DeletePartitions`** work on
  every bucket (or the ones concerned). `Info`, `Describe` and `Stage` are per table: call them on
  `Buckets()[i]` or `Bucket(value)`.
- **`lancego.BucketName(name, buckets, value)`** is the bucket table's name without the row type,
  e.g. to call `Client.DeletePartitions` (which works on one physical table) from code that only
  has partition values.
- **Batch IDs** of a bucket end in `-b<bucket>`, so `Batch` and `Wait` on the bucketed table find it.

`examples/concurrent` saves from several writers at once, with or without `-buckets`, and checks
that nothing was lost or duplicated.

## Schema changes and dropping a table

`Create` never touches an existing table. To follow changes of the row struct, call
`UpdateSchema` (existing table) or `CreateOrUpdate` (creates it if missing). The service compares
the columns by name and changes only metadata; no data file is rewritten:

| Struct change | Effect on the table |
|---|---|
| new field | column added; the existing rows read it as null, so it is nullable in the table even if the field is not a pointer |
| field removed | column dropped with its values (compaction removes its data later) |
| `float64` → `*float64` | column made nullable |
| `*float64` → `float64` | nothing (a non-null value always fits) |
| type changed (`int32` → `int64`, `string` → `int`, …) | `SCHEMA_MISMATCH`, nothing changed |
| field renamed | a drop plus an add: the old values are lost |
| `index=` tags / `TableDef.Indexes` | indexes no longer declared are dropped, new ones built |
| `PartitionKeys`, `SortKey`, storage version, a column's `compress=` | `TABLE_EXISTS_SPEC_MISMATCH` / `SCHEMA_MISMATCH`, nothing changed |

Column order does not matter. Calling it with nothing to change is a no-op (`Changed=false`); if it
fails halfway, calling it again finishes. It runs on the ingest function (building an index on a new
column reads the whole table).

The only way to delete a table is `client.DropTable(ctx, name)`: it deletes every file and version,
the schema and the partition registry, and can't be undone. Changing what `UpdateSchema` rejects
takes `DropTable`, `Create` and writing the data again.

The service records each partition in DynamoDB (`ledger.dynamodb_table`): hash, partition ID
(`GetParquetID`), `records_updated` (from `SaveOptions.RecordsUpdated`, stored as is), rows,
`committed_at` and version. `Partitions` returns it. Partitioned tables reject `Insert`, because appending
would duplicate partitions.

## Tags

`lance:"<name>[,option...]"`. `<name>` is the column name, or `*` to use the Go field name
converted to snake_case, keeping acronyms together:

| Field | Column |
|---|---|
| `Amount` | `amount` |
| `CustomerID` | `customer_id` |
| `HTTPServer` | `http_server` |
| `UserIDs` | `user_ids` |
| `Field2Name` | `field2_name` |

Every column name, explicit or derived, must match `^[a-z][a-z0-9_]{0,62}$` (the service's
naming rule), so it never needs quoting in SQL. Invalid or duplicate names fail when the
type is first used (`SchemaOf`, `NewTable`, `ToRecord`). Untagged fields and `lance:"-"` are
skipped; untagged embedded structs have their fields promoted.

| Option | Meaning |
|---|---|
| `index=<type>` | scalar index: `btree`, `bitmap`, `zonemap`, `bloomfilter`, `label_list`, `ngram`, `inverted` |
| `sort=<n>` | position in the table sort key (1 = first; put low-cardinality columns first) |
| `compress=<codec>` | per-column compression hint (e.g. `zstd`) |
| `nodict` | upload this string column as plain utf8 instead of a dictionary (see below) |

String columns (`string`, `*string`) are utf8 in the table, but the Arrow files `Save` and `Insert`
upload carry them dictionary-encoded (`dictionary<int32, utf8>`, one dictionary per record batch of
`Config.BatchRows`): a repeated value travels once. The service decodes them back to utf8 before
writing (ADR-020). On 500,000 rows with three repetitive text columns the zstd file went from 8.2 MB
to 2.1 MB. For a column of mostly distinct values (ids, free text) a dictionary only adds indices:
tag it `nodict`. Strings inside lists and structs are always plain.

## Type mapping

| Go | Arrow | Nullable |
|---|---|---|
| `bool` | bool | no |
| `int8..int64`, `int` | int8..int64 (`int` → int64) | no |
| `uint8..uint64`, `uint` | uint8..uint64 (`uint` → uint64) | no |
| `float32`, `float64` | float32, float64 | no |
| `string` (and named string types) | utf8 | no |
| `time.Time` | timestamp[us, UTC] | no |
| `[]byte` | binary | yes (nil → null) |
| `[]T`, `[N]T` | list\<T\> | slice yes (nil → null; empty → empty list), array no |
| struct (tagged fields) | struct | no |
| `*T` | same as `T` | yes (nil → null) |

Maps, interfaces, channels, funcs and complex numbers are rejected.

## Flow

1. `Create`: the schema is sent as a base64 schema-only Arrow IPC stream, plus sort key,
   indexes and compression hints from the tags.
2. Partitioned tables: `Save` (above). Append-only tables (no `PartitionKeys`): `Insert` = `Stage` + `Ingest`:
   - `Stage` encodes rows as an Arrow IPC stream (Zstd buffers, `Config.BatchRows` rows per
     batch) and uploads it to `s3://<Bucket>/<StagingPrefix>/<table>/<batch_id>/part-0001.arrows`.
   - `Ingest` invokes `Config.IngestFunction` synchronously and returns the committed batch.
   - Re-sending the same `BatchID` is safe (idempotent on the service).
3. Writes go to `Config.IngestFunction` as synchronous invocations; the response comes after the
   commit, so a nil error means the data is visible. The service runs one write per table at a
   time with a lease lock in the bucket (`locks/<table>.json`); a write that finds the table busy
   waits up to `service.lock_wait_seconds`, then fails with `TABLE_BUSY`. Writes whose outcome is
   unknown (network error, `INTERNAL`, `LOCK_LOST`) are retried with the same batch ID.
4. `Compact(ctx, CompactOptions{MaxFileMB: 50, MaxFiles: 20})` runs one bounded compaction under
   the same lock, so it never overlaps a write of that table. Adjacent small files are merged
   into one file while the group stays within both limits (see `docs/decisions.md`, ADR-006).
   `result.More` = call it again. It also removes versions older than
   `service.version_retention_hours` and the files only they used.
5. `client.TableInfo(ctx, table, detail)` / `table.Info`: version, rows, deleted rows, files and
   size distribution, unused files and versions awaiting cleanup, index coverage, what a
   compaction would merge now, registry summary, lock and recent / pending / failed operations.
   `detail=true` adds per-file min/max of the partition and sort columns (pruning) and how many
   files each partition spans.

## Status

- Struct → Arrow conversion and IPC: done and tested (`go test ./...`). Go-written files are
  read by arrow-rs 58 + Lance 13: see `spikes/spike-a/src/bin/go_interop.rs`.
- `Stage`: tested against the S3 Express bucket.
- `Save`, `DeletePartitions`, `Partitions`, `Wait`: tested against an in-memory fake of the service
  contract (`save_test.go`): unchanged partitions skipped, replace not append, batch splitting,
  failed batches, deletes.
- Against the real service: see the end-to-end status in `docs/decisions.md` (ADR-008).
- `DecodeRows` / `Table.Query`: tested against the service's JSON rendering (`query_test.go`).
  `Query` / `Explain` run on `smartberry-lance-ingest` (`deploy/deploy.sh`).

Example: `go run ./examples/sales` (stage only) or `go run ./examples/sales -create -save`.
