//! Bucketed tables as ONE table for readers (ADR-019).
//!
//! The Go client spreads a table with `Buckets` over N ordinary tables `<name>_00 … <name>_99`
//! (ADR-018). Writers address those; readers (the `query` op and the Trino API) should not have
//! to. When the client creates the buckets it also registers the logical table: a small object
//! `tables/<name>.buckets.json` with the number of buckets and the bucket key.
//!
//! A query that names `<name>` gets a table that reads the bucket tables behind it:
//! * a filter that fixes the bucket key (`cartilla_id = 1234`, `IN (...)`, `OR` of those) reads
//!   only the buckets those values fall in;
//! * anything else reads every bucket, as a union.
//!
//! The bucket of a value is computed exactly like lancego does (`bucketIndex` in bucket.go): an
//! integer modulo N, or the FNV-1a hash of a string modulo N.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use arrow_schema::{DataType, SchemaRef};
use datafusion::catalog::Session;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::{BinaryExpr, Cast, Expr, Operator, TableProviderFilterPushDown, TryCast};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::scalar::ScalarValue;
use futures::StreamExt;
use lance::datafusion::LanceTableProvider;
use object_store::path::Path;
use object_store::{ObjectStoreExt, PutPayload};
use serde::{Deserialize, Serialize};

use crate::app::App;
use crate::error::{Error, Result, code};
use crate::ops::query::QueryEngine;
use crate::spec::{TableSpec, validate_table_name};

pub const MAX_BUCKETS: usize = 1000;
const MARKER_SUFFIX: &str = ".buckets.json";
/// Bucket tables opened at once when a query reads many of them.
const PARALLEL_OPENS: usize = 16;

/// What the marker of a logical table holds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BucketSpec {
    pub buckets: usize,
    pub bucket_key: String,
}

/// `bucket_of` in a create_table / update_schema request: the table being created is one bucket
/// of this logical table.
#[derive(Debug, Clone, Deserialize)]
pub struct BucketOf {
    pub table: String,
    pub buckets: usize,
    pub bucket_key: String,
}

/// `<table>_<i>`, with as many digits as the last bucket has (100 buckets: `_00` … `_99`).
pub fn bucket_name(table: &str, buckets: usize, i: usize) -> String {
    let width = (buckets - 1).to_string().len();
    format!("{table}_{i:0width$}")
}

/// Whether `name` is one of the bucket tables of the logical table `table`.
pub fn is_bucket_of(name: &str, table: &str, buckets: usize) -> bool {
    let width = (buckets - 1).to_string().len();
    name.strip_prefix(table)
        .and_then(|rest| rest.strip_prefix('_'))
        .filter(|digits| digits.len() == width && digits.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|digits| digits.parse::<usize>().ok())
        .is_some_and(|i| i < buckets)
}

pub fn marker_path(app: &App, table: &str) -> Path {
    Path::from(format!("{}/{table}{MARKER_SUFFIX}", app.cfg.storage.tables_prefix))
}

/// The logical table a file directly under `tables/` registers, if it is a marker.
pub fn marker_table(filename: &str) -> Option<&str> {
    filename.strip_suffix(MARKER_SUFFIX)
}

pub async fn read_marker(app: &App, table: &str) -> Result<Option<BucketSpec>> {
    match app.store.get(&marker_path(app, table)).await {
        Ok(r) => {
            let bytes = r.bytes().await?;
            Ok(Some(serde_json::from_slice(&bytes).map_err(|e| anyhow::anyhow!("marker of {table}: {e}"))?))
        }
        Err(object_store::Error::NotFound { .. }) => Ok(None),
        Err(e) => Err(e.into()),
    }
}

pub async fn delete_marker(app: &App, table: &str) -> Result<()> {
    match app.store.delete(&marker_path(app, table)).await {
        Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
        Err(e) => Err(e.into()),
    }
}

/// Registers the logical table of a bucket that was just created or updated. Writing it again is
/// a no-op; the number of buckets and the key can't change (they decide where the rows are).
pub async fn ensure_marker(app: &App, of: &BucketOf, bucket_table: &str, spec: &TableSpec) -> Result<()> {
    validate_table_name(&of.table)?;
    if !(2..=MAX_BUCKETS).contains(&of.buckets) {
        return Err(Error::api(code::INVALID_SPEC, format!("bucket_of.buckets must be between 2 and {MAX_BUCKETS}")));
    }
    if !spec.partition_keys.contains(&of.bucket_key) {
        return Err(Error::api(code::INVALID_SPEC, format!("bucket key {:?} is not a partition key", of.bucket_key)));
    }
    if !is_bucket_of(bucket_table, &of.table, of.buckets) {
        return Err(Error::api(
            code::INVALID_SPEC,
            format!("{bucket_table:?} is not one of the {} bucket tables of {:?}", of.buckets, of.table),
        ));
    }
    let wanted = BucketSpec { buckets: of.buckets, bucket_key: of.bucket_key.clone() };
    match read_marker(app, &of.table).await? {
        Some(current) if current == wanted => Ok(()),
        Some(current) => Err(Error::with_details(
            code::TABLE_EXISTS_SPEC_MISMATCH,
            format!("table {:?} is registered with other buckets (they can't change: drop_table, then create it again)", of.table),
            serde_json::json!({ "current": current, "requested": wanted }),
        )),
        None => {
            let body = serde_json::to_vec(&wanted).map_err(anyhow::Error::from)?;
            app.store.put(&marker_path(app, &of.table), PutPayload::from(body)).await?;
            app.query.forget(&of.table);
            tracing::warn!(table = of.table, buckets = of.buckets, bucket_key = of.bucket_key, "bucketed table registered");
            Ok(())
        }
    }
}

fn fnv1a32(bytes: &[u8]) -> u32 {
    bytes.iter().fold(0x811c_9dc5u32, |h, b| (h ^ u32::from(*b)).wrapping_mul(0x0100_0193))
}

/// The bucket of a literal compared with the bucket key, or None if it can't be told (a type
/// the key is not compared with as is, NULL). Must match lancego's `bucketIndex`.
fn literal_bucket(v: &ScalarValue, key_is_string: bool, n: usize) -> Option<usize> {
    let signed = |v: i64| Some(v.rem_euclid(n as i64) as usize);
    let unsigned = |v: u64| Some((v % n as u64) as usize);
    match (v, key_is_string) {
        (ScalarValue::Int8(Some(v)), false) => signed(i64::from(*v)),
        (ScalarValue::Int16(Some(v)), false) => signed(i64::from(*v)),
        (ScalarValue::Int32(Some(v)), false) => signed(i64::from(*v)),
        (ScalarValue::Int64(Some(v)), false) => signed(*v),
        (ScalarValue::UInt8(Some(v)), false) => unsigned(u64::from(*v)),
        (ScalarValue::UInt16(Some(v)), false) => unsigned(u64::from(*v)),
        (ScalarValue::UInt32(Some(v)), false) => unsigned(u64::from(*v)),
        (ScalarValue::UInt64(Some(v)), false) => unsigned(*v),
        (ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s)), true) => {
            Some((fnv1a32(s.as_bytes()) % n as u32) as usize)
        }
        _ => None,
    }
}

/// Which side of a comparison an expression is.
struct KeyInfo<'a> {
    name: &'a str,
    is_string: bool,
    n: usize,
}

impl KeyInfo<'_> {
    /// The bucket key itself, or an integer key cast to another integer type (what the planner
    /// writes when the literal is wider). A key cast to anything else compares other values.
    fn is_key(&self, e: &Expr) -> bool {
        match e {
            Expr::Column(c) => c.name == self.name,
            Expr::Cast(Cast { expr, field }) => !self.is_string && field.data_type().is_integer() && self.is_key(expr),
            Expr::TryCast(TryCast { expr, field }) => !self.is_string && field.data_type().is_integer() && self.is_key(expr),
            _ => false,
        }
    }

    fn literal(&self, e: &Expr) -> Option<usize> {
        match e {
            Expr::Literal(v, _) => literal_bucket(v, self.is_string, self.n),
            _ => None,
        }
    }

    /// The buckets the rows matching `e` can be in; None = any.
    fn buckets(&self, e: &Expr) -> Option<BTreeSet<usize>> {
        match e {
            Expr::BinaryExpr(BinaryExpr { left, op: Operator::Eq, right }) => {
                let bucket = match (self.is_key(left), self.is_key(right)) {
                    (true, false) => self.literal(right),
                    (false, true) => self.literal(left),
                    _ => None,
                };
                bucket.map(|b| BTreeSet::from([b]))
            }
            Expr::BinaryExpr(BinaryExpr { left, op: Operator::Or, right }) => {
                let (mut l, r) = (self.buckets(left)?, self.buckets(right)?);
                l.extend(r);
                Some(l)
            }
            Expr::BinaryExpr(BinaryExpr { left, op: Operator::And, right }) => match (self.buckets(left), self.buckets(right)) {
                (Some(l), Some(r)) => Some(l.intersection(&r).copied().collect()),
                (one, other) => one.or(other),
            },
            Expr::InList(list) if !list.negated && self.is_key(&list.expr) => list.list.iter().map(|v| self.literal(v)).collect(),
            _ => None,
        }
    }
}

/// The buckets a scan with these filters (all of which must hold) has to read; None = all.
pub fn buckets_of_filters(filters: &[Expr], key: &str, key_type: &DataType, n: usize) -> Option<BTreeSet<usize>> {
    let info = KeyInfo { name: key, is_string: matches!(key_type, DataType::Utf8 | DataType::LargeUtf8), n };
    filters.iter().filter_map(|f| info.buckets(f)).reduce(|a, b| a.intersection(&b).copied().collect())
}

/// The versions the tables of a query were read at, filled as they are opened (a bucketed table
/// opens its buckets when the scan is planned, after `prepare` returns).
pub type Versions = Arc<Mutex<BTreeMap<String, u64>>>;

/// Where a bucketed table opens its bucket tables: the query engine (its dataset cache), or a
/// local directory in tests.
#[async_trait::async_trait]
pub trait BucketSource: Send + Sync {
    async fn dataset(&self, table: &str, min_version: Option<u64>) -> Result<Arc<lance::Dataset>>;
}

#[async_trait::async_trait]
impl BucketSource for QueryEngine {
    async fn dataset(&self, table: &str, min_version: Option<u64>) -> Result<Arc<lance::Dataset>> {
        QueryEngine::dataset(self, table, min_version).await
    }
}

/// A logical table over its bucket tables.
pub struct BucketedTable {
    engine: Arc<dyn BucketSource>,
    table: String,
    spec: BucketSpec,
    key_type: DataType,
    schema: SchemaRef,
    min_versions: BTreeMap<String, u64>,
    versions: Versions,
}

impl std::fmt::Debug for BucketedTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BucketedTable").field("table", &self.table).field("spec", &self.spec).finish()
    }
}

impl BucketedTable {
    /// Opens the first bucket for the schema; the others are opened when a scan needs them.
    pub async fn open(
        engine: Arc<dyn BucketSource>,
        table: &str,
        spec: BucketSpec,
        min_versions: &BTreeMap<String, u64>,
        versions: Versions,
    ) -> Result<BucketedTable> {
        let first = bucket_name(table, spec.buckets, 0);
        let ds = match engine.dataset(&first, min_versions.get(&first).copied()).await {
            Err(Error::Api(e)) if e.code == code::TABLE_NOT_FOUND => {
                return Err(Error::api(code::TABLE_NOT_FOUND, format!("table {table:?} is registered but its bucket {first:?} does not exist")));
            }
            other => other?,
        };
        let schema = lance_provider(ds).schema();
        let key_type = schema
            .field_with_name(&spec.bucket_key)
            .map_err(|_| Error::Internal(anyhow::anyhow!("bucket key {:?} is not a column of {first}", spec.bucket_key)))?
            .data_type()
            .clone();
        Ok(BucketedTable { engine, table: table.to_string(), spec, key_type, schema, min_versions: min_versions.clone(), versions })
    }
}

/// The rows of a bucket as its manifest records them, without reading any file; None if a
/// fragment doesn't record its count.
fn known_rows(ds: &lance::Dataset) -> Option<usize> {
    ds.fragments().iter().map(|f| f.num_rows()).sum()
}

fn lance_provider(ds: Arc<lance::Dataset>) -> LanceTableProvider {
    // Unordered, like every table of the service (ops/query.rs `register`).
    LanceTableProvider::new_with_ordering(ds, false, false, false)
}

#[async_trait::async_trait]
impl TableProvider for BucketedTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let n = self.spec.buckets;
        let which: Vec<usize> = match buckets_of_filters(filters, &self.spec.bucket_key, &self.key_type, n) {
            Some(set) => set.into_iter().collect(),
            None => (0..n).collect(),
        };
        // Collected first: a stream that maps borrowed items through a closure is not `Send`.
        let opens: Vec<_> = which
            .iter()
            .map(|i| {
                let name = bucket_name(&self.table, n, *i);
                async move {
                    let opened = self.engine.dataset(&name, self.min_versions.get(&name).copied()).await;
                    (name, opened)
                }
            })
            .collect();
        let mut opened: Vec<_> = futures::stream::iter(opens).buffer_unordered(PARALLEL_OPENS).collect().await;
        opened.sort_by(|a, b| a.0.cmp(&b.0));

        // Planning a bucket's scan costs per column (~100 ms for a 435-column table), so a query
        // planned over 100 buckets took 10 s even when most were empty. An empty bucket is not
        // planned; and with a LIMIT and nothing to filter (a SQL client opening a table:
        // `SELECT * ... LIMIT 501`), once the buckets planned hold enough rows the rest are not.
        let mut left = limit.filter(|_| filters.is_empty());
        let mut plans = Vec::with_capacity(opened.len());
        for (name, ds) in opened {
            let ds = match ds {
                Ok(ds) => ds,
                // A bucket not created yet has no rows.
                Err(Error::Api(e)) if e.code == code::TABLE_NOT_FOUND => continue,
                Err(e) => return Err(DataFusionError::External(Box::new(e))),
            };
            self.versions.lock().unwrap().insert(name, ds.version().version);
            let rows = known_rows(&ds);
            if rows == Some(0) {
                continue;
            }
            plans.push(lance_provider(ds).scan(state, projection, filters, limit).await?);
            if let (Some(n), Some(rows)) = (left.as_mut(), rows) {
                if rows >= *n {
                    break;
                }
                *n -= rows;
            }
        }
        if plans.is_empty() {
            let schema = match projection {
                Some(p) => Arc::new(self.schema.project(p)?),
                None => self.schema.clone(),
            };
            return Ok(Arc::new(EmptyExec::new(schema)));
        }
        UnionExec::try_new(plans)
    }

    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> DfResult<Vec<TableProviderFilterPushDown>> {
        // Every bucket applies them itself, exactly (LanceTableProvider).
        Ok(filters.iter().map(|_| TableProviderFilterPushDown::Exact).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int32Array, RecordBatch, RecordBatchIterator};
    use arrow_schema::{Field, Schema};
    use datafusion::prelude::{SessionContext, col, lit};
    use lance::dataset::{WriteMode, WriteParams};

    /// Bucket tables in a local directory, counting how many times each is opened.
    struct LocalBuckets {
        dir: std::path::PathBuf,
        opened: Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl BucketSource for LocalBuckets {
        async fn dataset(&self, table: &str, _: Option<u64>) -> Result<Arc<lance::Dataset>> {
            self.opened.lock().unwrap().push(table.to_string());
            let uri = self.dir.join(format!("{table}.lance"));
            match lance::Dataset::open(uri.to_str().unwrap()).await {
                Ok(ds) => Ok(Arc::new(ds)),
                Err(lance::Error::DatasetNotFound { .. }) => Err(Error::api(code::TABLE_NOT_FOUND, table.to_string())),
                Err(e) => Err(e.into()),
            }
        }
    }

    /// `evaluaciones` over 10 buckets, of which `_6` was never created. Cartilla c has c rows
    /// with valor = c, in the bucket lancego would put it in.
    async fn evaluaciones(cartillas: &[i32]) -> (Arc<LocalBuckets>, SessionContext, Versions) {
        let dir = std::env::temp_dir().join(format!("lance-buckets-test-{}", uuid::Uuid::new_v4()));
        let schema = Arc::new(Schema::new(vec![
            Field::new("cartilla_id", DataType::Int32, false),
            Field::new("valor", DataType::Int32, false),
        ]));
        for i in (0..10).filter(|i| *i != 6) {
            let ids: Vec<i32> = cartillas
                .iter()
                .filter(|c| literal_bucket(&ScalarValue::Int32(Some(**c)), false, 10) == Some(i))
                .flat_map(|c| std::iter::repeat_n(*c, *c as usize))
                .collect();
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int32Array::from(ids.clone())), Arc::new(Int32Array::from(ids))],
            )
            .unwrap();
            let uri = dir.join(format!("{}.lance", bucket_name("evaluaciones", 10, i)));
            let params = WriteParams { mode: WriteMode::Create, ..Default::default() };
            lance::Dataset::write(RecordBatchIterator::new(vec![Ok(batch)], schema.clone()), uri.to_str().unwrap(), Some(params))
                .await
                .unwrap();
        }
        let source = Arc::new(LocalBuckets { dir, opened: Mutex::new(vec![]) });
        let versions = Versions::default();
        let spec = BucketSpec { buckets: 10, bucket_key: "cartilla_id".into() };
        let table = BucketedTable::open(source.clone(), "evaluaciones", spec, &BTreeMap::new(), versions.clone()).await.unwrap();
        let ctx = SessionContext::new();
        ctx.register_table("evaluaciones", Arc::new(table)).unwrap();
        source.opened.lock().unwrap().clear();
        (source, ctx, versions)
    }

    async fn rows(ctx: &SessionContext, sql: &str) -> Vec<(i32, i64)> {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let mut out = Vec::new();
        for b in batches {
            let k = arrow::compute::cast(b.column(0), &DataType::Int32).unwrap();
            let v = arrow::compute::cast(b.column(1), &DataType::Int64).unwrap();
            let (k, v) = (k.as_any().downcast_ref::<Int32Array>().unwrap(), v.as_any().downcast_ref::<arrow::array::Int64Array>().unwrap());
            out.extend((0..b.num_rows()).map(|i| (k.value(i), v.value(i))));
        }
        out.sort();
        out
    }

    fn opened(source: &LocalBuckets) -> Vec<String> {
        let mut names = std::mem::take(&mut *source.opened.lock().unwrap());
        names.sort();
        names
    }

    #[tokio::test]
    async fn one_table_over_its_buckets() {
        let (source, ctx, versions) = evaluaciones(&[3, 13, 5, 7, 21]).await;

        // A cartilla: only its bucket is read.
        let sql = "SELECT cartilla_id, count(*) FROM evaluaciones WHERE cartilla_id = 13 GROUP BY cartilla_id";
        assert_eq!(rows(&ctx, sql).await, [(13, 13)]);
        assert_eq!(opened(&source), ["evaluaciones_3"]);
        assert_eq!(versions.lock().unwrap().keys().collect::<Vec<_>>(), ["evaluaciones_3"]);

        // A list: the buckets of its values.
        let sql = "SELECT cartilla_id, count(*) FROM evaluaciones WHERE cartilla_id IN (5, 21) OR cartilla_id = 3 GROUP BY cartilla_id";
        assert_eq!(rows(&ctx, sql).await, [(3, 3), (5, 5), (21, 21)]);
        assert_eq!(opened(&source), ["evaluaciones_1", "evaluaciones_3", "evaluaciones_5"]);

        // Anything else: every bucket, as one table (the missing bucket _6 has no rows).
        let sql = "SELECT cartilla_id, sum(valor) FROM evaluaciones WHERE valor > 4 GROUP BY cartilla_id";
        assert_eq!(rows(&ctx, sql).await, [(5, 25), (7, 49), (13, 169), (21, 441)]);
        assert_eq!(opened(&source).len(), 10);
        let sql = "SELECT count(*) AS a, count(*) AS b FROM evaluaciones";
        assert_eq!(rows(&ctx, sql).await, [(49, 49)]);
        opened(&source);

        // A value with no rows reads its bucket and finds nothing; one in the missing bucket too.
        assert_eq!(rows(&ctx, "SELECT cartilla_id, valor FROM evaluaciones WHERE cartilla_id = 99").await, []);
        assert_eq!(rows(&ctx, "SELECT cartilla_id, valor FROM evaluaciones WHERE cartilla_id = 16").await, []);
        assert_eq!(opened(&source), ["evaluaciones_6", "evaluaciones_9"]);

        // Joins and limits work on it like on any table.
        let sql = "SELECT a.cartilla_id, count(*) FROM evaluaciones a JOIN evaluaciones b ON a.cartilla_id = b.cartilla_id \
                   WHERE a.cartilla_id = 3 GROUP BY a.cartilla_id";
        assert_eq!(rows(&ctx, sql).await, [(3, 9)]);
        let limited = ctx.sql("SELECT * FROM evaluaciones LIMIT 4").await.unwrap().collect().await.unwrap();
        assert_eq!(limited.iter().map(|b| b.num_rows()).sum::<usize>(), 4);
        let _ = std::fs::remove_dir_all(&source.dir);
    }

    /// The scans a query plans: the leaves of its physical plan.
    async fn scans(ctx: &SessionContext, sql: &str) -> usize {
        fn leaves(plan: &Arc<dyn ExecutionPlan>) -> usize {
            match plan.children() {
                c if c.is_empty() => 1,
                c => c.into_iter().map(leaves).sum(),
            }
        }
        leaves(&ctx.sql(sql).await.unwrap().create_physical_plan().await.unwrap())
    }

    // Empty buckets are not planned, and a LIMIT without filters stops at the buckets that hold
    // enough rows. Rows per bucket here: _1 21, _3 16 (cartillas 3 and 13), _5 5, _7 7; the
    // others are empty and _6 doesn't exist.
    #[tokio::test]
    async fn only_buckets_with_rows_are_planned() {
        let (source, ctx, _) = evaluaciones(&[3, 13, 5, 7, 21]).await;
        let count = |sql: &'static str| {
            let ctx = &ctx;
            async move { ctx.sql(sql).await.unwrap().collect().await.unwrap().iter().map(|b| b.num_rows()).sum::<usize>() }
        };

        assert_eq!(scans(&ctx, "SELECT * FROM evaluaciones").await, 4);
        assert_eq!(count("SELECT * FROM evaluaciones").await, 49);
        // _1 has the 4 rows.
        assert_eq!(scans(&ctx, "SELECT * FROM evaluaciones LIMIT 4").await, 1);
        assert_eq!(count("SELECT * FROM evaluaciones LIMIT 4").await, 4);
        // 21 in _1, the other 9 in _3.
        assert_eq!(scans(&ctx, "SELECT * FROM evaluaciones LIMIT 30").await, 2);
        assert_eq!(count("SELECT * FROM evaluaciones LIMIT 30").await, 30);
        // More than there is: every bucket with rows.
        assert_eq!(count("SELECT * FROM evaluaciones LIMIT 1000").await, 49);
        // A filter can leave any bucket short: every bucket with rows is planned.
        assert_eq!(scans(&ctx, "SELECT * FROM evaluaciones WHERE valor > 6 LIMIT 4").await, 4);
        assert_eq!(count("SELECT * FROM evaluaciones WHERE valor > 6 LIMIT 30").await, 30);
        assert_eq!(count("SELECT * FROM evaluaciones WHERE valor = 7 LIMIT 30").await, 7);
        let _ = std::fs::remove_dir_all(&source.dir);
    }

    #[test]
    fn bucket_names() {
        assert_eq!(bucket_name("evaluaciones", 100, 7), "evaluaciones_07");
        assert_eq!(bucket_name("evaluaciones", 100, 99), "evaluaciones_99");
        assert_eq!(bucket_name("e", 10, 3), "e_3");
        assert_eq!(bucket_name("e", 1000, 3), "e_003");

        assert!(is_bucket_of("evaluaciones_07", "evaluaciones", 100));
        assert!(!is_bucket_of("evaluaciones_7", "evaluaciones", 100), "wrong width");
        assert!(!is_bucket_of("evaluaciones_100", "evaluaciones", 100));
        assert!(!is_bucket_of("evaluaciones_detalle", "evaluaciones", 100));
        assert!(!is_bucket_of("evaluaciones", "evaluaciones", 100));
        assert!(!is_bucket_of("e_7", "e", 6), "bucket 7 of 6");
        assert_eq!(marker_table("evaluaciones.buckets.json"), Some("evaluaciones"));
        assert_eq!(marker_table("evaluaciones.lance"), None);
    }

    /// The same values as lancego's TestBucketIndexIsStable: both sides must agree forever.
    #[test]
    fn literal_buckets_match_the_go_client() {
        let int = |v: ScalarValue| literal_bucket(&v, false, 100);
        assert_eq!(int(ScalarValue::Int64(Some(0))), Some(0));
        assert_eq!(int(ScalarValue::Int32(Some(1234))), Some(34));
        assert_eq!(int(ScalarValue::Int64(Some(-1))), Some(99));
        assert_eq!(int(ScalarValue::Int64(Some(-100))), Some(0));
        assert_eq!(int(ScalarValue::UInt64(Some(1899))), Some(99));
        let text = |s: &str| literal_bucket(&ScalarValue::Utf8(Some(s.into())), true, 100);
        assert_eq!(text("PE-0042"), Some(59));
        assert_eq!(text(""), Some(61));
        // A value of another kind than the key says nothing about the bucket.
        assert_eq!(int(ScalarValue::Utf8(Some("1234".into()))), None);
        assert_eq!(int(ScalarValue::Float64(Some(1234.0))), None);
        assert_eq!(int(ScalarValue::Int32(None)), None);
        assert_eq!(literal_bucket(&ScalarValue::Int32(Some(1)), true, 100), None);
    }

    fn of(filters: &[Expr]) -> Option<Vec<usize>> {
        buckets_of_filters(filters, "cartilla_id", &DataType::Int32, 100).map(|s| s.into_iter().collect())
    }

    #[test]
    fn filters_on_the_key_pick_the_buckets() {
        let key = || col("cartilla_id");
        assert_eq!(of(&[key().eq(lit(1234))]), Some(vec![34]));
        assert_eq!(of(&[lit(1234i64).eq(key())]), Some(vec![34]));
        assert_eq!(of(&[key().in_list(vec![lit(5), lit(105), lit(1234)], false)]), Some(vec![5, 34]));
        assert_eq!(of(&[key().eq(lit(5)).or(key().eq(lit(7)))]), Some(vec![5, 7]));
        // Other filters next to it don't matter, as separate filters or inside an AND.
        assert_eq!(of(&[col("semana").eq(lit(2601)), key().eq(lit(1234))]), Some(vec![34]));
        assert_eq!(of(&[col("semana").eq(lit(2601)).and(key().eq(lit(1234)))]), Some(vec![34]));
        // The planner casts an Int32 key when the literal is wider.
        let cast = Expr::Cast(Cast::new(Box::new(key()), DataType::Int64));
        assert_eq!(of(&[cast.eq(lit(1234i64))]), Some(vec![34]));
        // Two values that can't both hold: no bucket at all.
        assert_eq!(of(&[key().eq(lit(5)), key().eq(lit(7))]), Some(vec![]));
    }

    #[test]
    fn anything_else_reads_every_bucket() {
        let key = || col("cartilla_id");
        assert_eq!(of(&[]), None);
        assert_eq!(of(&[col("semana").eq(lit(2601))]), None);
        assert_eq!(of(&[key().gt(lit(1000))]), None);
        assert_eq!(of(&[key().not_eq(lit(1234))]), None);
        assert_eq!(of(&[key().in_list(vec![lit(5)], true)]), None, "NOT IN");
        assert_eq!(of(&[key().eq(lit(5)).or(col("semana").eq(lit(2601)))]), None, "OR with another column");
        assert_eq!(of(&[key().eq(col("semana"))]), None);
        assert_eq!(of(&[key().eq(lit("1234"))]), None, "a string is not hashed for an integer key");
        // The key as text compares other values than the ones the bucket was computed from.
        let as_text = Expr::Cast(Cast::new(Box::new(key()), DataType::Utf8));
        assert_eq!(of(&[as_text.eq(lit("1234"))]), None);
        // A string key is hashed, and only compared as is.
        let text = buckets_of_filters(&[col("codigo").eq(lit("PE-0042"))], "codigo", &DataType::Utf8, 100);
        assert_eq!(text.map(|s| s.into_iter().collect::<Vec<_>>()), Some(vec![59]));
    }
}
