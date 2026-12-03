//! Partition locks: writers of DIFFERENT partitions of one table run at the same time; only two
//! writes of the same partition wait for each other (docs/decisions.md, ADR-017).
//!
//! Lance already merges two commits that touch different files, so the table lock is not what
//! keeps the data right. A lock per partition is still needed: two writers creating the same NEW
//! partition share no file, Lance sees no conflict and the partition would end up duplicated.
//!
//! In the ledger table (DynamoDB conditional writes), per table:
//!   sk = "w#<token>"     -> a writer: its lease (`expires_at`), renewed while it works
//!   sk = "l#<partition>" -> a claim: the token of the writer holding that partition
//!
//! A claim has no expiry of its own: it is held while its writer's lease is alive. A writer that
//! dies stops renewing, its lease expires and every claim it left can be taken over, so renewing
//! costs one item however many partitions the write has.
//!
//! Writers and whole-table operations (compact, update_schema, drop_table, ingest) exclude each
//! other with two flags, each side raising its own before reading the other's:
//!   writer:     put its "w#" item, THEN read the table lock; if it is held, withdraw and wait
//!   table op:   take the table lock (lock.rs), THEN wait until no live "w#" item is left
//! Both stores are strongly consistent, so at least one of the two sees the other.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::time::Duration;

use futures::{StreamExt, TryStreamExt};
use object_store::ObjectStore;
use object_store::path::Path;
use serde::Serialize;
use tokio::task::JoinHandle;

use crate::error::{Error, Result, code};
use crate::lock::{self, now_ms};

/// Sort key prefix of writer leases.
pub const WRITER_PREFIX: &str = "w#";
/// Sort key prefix of partition claims.
pub const CLAIM_PREFIX: &str = "l#";
/// A lease counts as expired this long after `expires_at`, to absorb clock differences between
/// containers: taking over a live writer's partition is worse than waiting a little longer.
const EXPIRY_GRACE_MS: i64 = 2_000;
/// Conditional writes sent at once when claiming or releasing many partitions.
const PARALLEL: usize = 32;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Lease {
    /// The writer's token: its own in a "w#" item, the holder's in an "l#" item.
    pub holder: String,
    pub op: String,
    pub batch_id: String,
    /// Unix milliseconds. Only meaningful in a "w#" item.
    pub expires_at: i64,
}

impl Lease {
    pub fn is_live(&self) -> bool {
        self.expires_at + EXPIRY_GRACE_MS > now_ms()
    }
}

/// The conditional writes the locks are built on (DynamoDB in the service, memory in tests).
#[async_trait::async_trait]
pub trait LeaseStore: Send + Sync {
    /// Creates the item unless one exists. false = it exists.
    async fn create(&self, table: &str, sk: &str, lease: &Lease) -> Result<bool>;
    async fn get(&self, table: &str, sk: &str) -> Result<Option<Lease>>;
    /// Overwrites the item only if its holder is `expected`. false = it is not.
    async fn replace(&self, table: &str, sk: &str, expected: &str, lease: &Lease) -> Result<bool>;
    /// Deletes the item if its holder is `holder`; anything else is left alone.
    async fn delete(&self, table: &str, sk: &str, holder: &str) -> Result<()>;
    /// Every item of the table whose sort key starts with `prefix`.
    async fn list(&self, table: &str, prefix: &str) -> Result<Vec<Lease>>;
}

pub struct LeaseSettings {
    pub lease: Duration,
    pub wait: Duration,
}

/// The partitions one write holds, from `acquire` to `release`.
pub struct PartitionLease {
    store: Arc<dyn LeaseStore>,
    table: String,
    token: String,
    claims: Vec<String>,
    lost: Arc<AtomicBool>,
    renew: JoinHandle<()>,
}

/// Why an attempt to take the partitions failed, for TABLE_BUSY's details.
#[derive(Debug, Serialize)]
struct Blocker {
    /// "table_lock" (a whole-table operation) or "partition".
    kind: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    partition: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    owner: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    op: Option<String>,
}

impl PartitionLease {
    /// Takes every partition in `partitions` or none, waiting up to `settings.wait`.
    /// `table_lock` is the object of the table lock, which a whole-table operation holds.
    #[allow(clippy::too_many_arguments)]
    pub async fn acquire(
        store: Arc<dyn LeaseStore>,
        objects: &Arc<dyn ObjectStore>,
        table_lock: &Path,
        table: &str,
        batch_id: &str,
        op: &str,
        partitions: &[String],
        settings: &LeaseSettings,
    ) -> Result<PartitionLease> {
        let token = uuid::Uuid::new_v4().simple().to_string();
        let writer_sk = format!("{WRITER_PREFIX}{token}");
        let lease_ms = settings.lease.as_millis() as i64;
        let deadline = tokio::time::Instant::now() + settings.wait;
        let mut delay = Duration::from_millis(200);
        loop {
            let me = Lease { holder: token.clone(), op: op.into(), batch_id: batch_id.into(), expires_at: now_ms() + lease_ms };
            if !store.create(table, &writer_sk, &me).await? {
                return Err(Error::Internal(anyhow::anyhow!("writer token {token} already exists")));
            }
            let expires_at = me.expires_at;
            let blocker = match Self::attempt(&store, objects, table_lock, table, &me, partitions).await {
                Ok(None) => {
                    let claims: Vec<String> = partitions.iter().map(|p| format!("{CLAIM_PREFIX}{p}")).collect();
                    return Ok(Self::start(store, table, me, claims, expires_at, settings.lease));
                }
                Ok(Some(blocker)) => blocker,
                Err(e) => {
                    Self::withdraw(&store, table, &token, partitions).await;
                    return Err(e);
                }
            };
            // Nothing is kept while waiting: holding some partitions while waiting for others is
            // how two writers deadlock, and a waiting "w#" item would hold back a table operation.
            Self::withdraw(&store, table, &token, partitions).await;
            // Jitter, so writers that collided do not collide again in step.
            let jitter = Duration::from_millis(u64::from(uuid::Uuid::new_v4().as_u128() as u8));
            if tokio::time::Instant::now() + delay > deadline {
                return Err(Error::with_details(
                    code::TABLE_BUSY,
                    format!("another operation holds what this write needs (waited {}s)", settings.wait.as_secs()),
                    serde_json::to_value(&blocker).unwrap_or_default(),
                ));
            }
            tokio::time::sleep(delay + jitter).await;
            delay = (delay * 2).min(Duration::from_secs(2));
        }
    }

    /// One try, with the "w#" item already written. None = every partition is held.
    async fn attempt(
        store: &Arc<dyn LeaseStore>,
        objects: &Arc<dyn ObjectStore>,
        table_lock: &Path,
        table: &str,
        me: &Lease,
        partitions: &[String],
    ) -> Result<Option<Blocker>> {
        if let Some((body, _)) = lock::read(objects, table_lock).await?
            && body.expires_at > now_ms()
        {
            return Ok(Some(Blocker { kind: "table_lock", partition: None, owner: Some(body.owner), op: Some(body.op) }));
        }
        // Collected first: a stream that maps borrowed items through a closure is not `Send`.
        let claims: Vec<_> = partitions.iter().map(|p| Self::claim(store, table, me, p)).collect();
        let results: Vec<Option<Blocker>> = futures::stream::iter(claims).buffer_unordered(PARALLEL).try_collect().await?;
        Ok(results.into_iter().flatten().next())
    }

    /// Takes one partition: free, or left behind by a writer whose lease expired.
    async fn claim(store: &Arc<dyn LeaseStore>, table: &str, me: &Lease, partition: &str) -> Result<Option<Blocker>> {
        let sk = format!("{CLAIM_PREFIX}{partition}");
        let mine = Lease { expires_at: 0, ..me.clone() };
        for _ in 0..3 {
            if store.create(table, &sk, &mine).await? {
                return Ok(None);
            }
            // Released between the two calls: try to create it again.
            let Some(current) = store.get(table, &sk).await? else { continue };
            let holder = store.get(table, &format!("{WRITER_PREFIX}{}", current.holder)).await?;
            if let Some(h) = holder.filter(Lease::is_live) {
                return Ok(Some(Blocker {
                    kind: "partition",
                    partition: Some(partition.to_string()),
                    owner: Some(h.batch_id),
                    op: Some(h.op),
                }));
            }
            // Only if it is still that dead writer's: another contender may have taken it over.
            if store.replace(table, &sk, &current.holder, &mine).await? {
                return Ok(None);
            }
        }
        Ok(Some(Blocker { kind: "partition", partition: Some(partition.to_string()), owner: None, op: None }))
    }

    /// Gives back whatever an attempt took. Errors are logged: what is left expires with the lease.
    async fn withdraw(store: &Arc<dyn LeaseStore>, table: &str, token: &str, partitions: &[String]) {
        let deletes: Vec<_> = partitions
            .iter()
            .map(|p| {
                let sk = format!("{CLAIM_PREFIX}{p}");
                async move { store.delete(table, &sk, token).await }
            })
            .collect();
        let claims = futures::stream::iter(deletes).buffer_unordered(PARALLEL).collect::<Vec<_>>().await;
        // The writer item last: while it exists, nobody takes over a claim still being deleted.
        let writer = store.delete(table, &format!("{WRITER_PREFIX}{token}"), token).await;
        if let Some(e) = claims.into_iter().chain([writer]).find_map(|r| r.err()) {
            tracing::warn!(table, error = %e, "releasing partition locks failed; they expire with the lease");
        }
    }

    fn start(
        store: Arc<dyn LeaseStore>,
        table: &str,
        me: Lease,
        claims: Vec<String>,
        expires_at: i64,
        lease: Duration,
    ) -> PartitionLease {
        let lost = Arc::new(AtomicBool::new(false));
        let renew = {
            let (store, table, mut me, lost) = (store.clone(), table.to_string(), me.clone(), lost.clone());
            let sk = format!("{WRITER_PREFIX}{}", me.holder);
            let current = AtomicI64::new(expires_at);
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(lease / 3).await;
                    // Already expired (a long pause): someone may have taken the partitions over,
                    // so renewing now would put two writers on them.
                    let renewed = if now_ms() >= current.load(Ordering::SeqCst) {
                        Err(Error::Internal(anyhow::anyhow!("the lease expired before it was renewed")))
                    } else {
                        me.expires_at = now_ms() + lease.as_millis() as i64;
                        store.replace(&table, &sk, &me.holder, &me).await
                    };
                    match renewed {
                        Ok(true) => current.store(me.expires_at, Ordering::SeqCst),
                        Ok(false) => {
                            tracing::error!(table, "partition lease is gone; lock lost");
                            lost.store(true, Ordering::SeqCst);
                            return;
                        }
                        Err(e) => {
                            tracing::error!(table, error = %e, "partition lease renewal failed; lock lost");
                            lost.store(true, Ordering::SeqCst);
                            return;
                        }
                    }
                }
            })
        };
        PartitionLease { store, table: table.to_string(), token: me.holder, claims, lost, renew }
    }

    /// Fails if the lease was lost. Call right before committing.
    pub fn check(&self) -> Result<()> {
        if self.lost.load(Ordering::SeqCst) {
            return Err(Error::api(code::LOCK_LOST, "the partition locks were lost during the operation"));
        }
        Ok(())
    }

    pub async fn release(self) {
        self.renew.abort();
        let partitions: Vec<String> =
            self.claims.iter().map(|c| c.strip_prefix(CLAIM_PREFIX).unwrap_or(c).to_string()).collect();
        Self::withdraw(&self.store, &self.table, &self.token, &partitions).await;
    }
}

/// The live writers of a table. Expired leases are deleted on the way (their writer died).
pub async fn live_writers(store: &Arc<dyn LeaseStore>, table: &str) -> Result<Vec<Lease>> {
    let mut live = Vec::new();
    for w in store.list(table, WRITER_PREFIX).await? {
        if w.is_live() {
            live.push(w);
        } else if let Err(e) = store.delete(table, &format!("{WRITER_PREFIX}{}", w.holder), &w.holder).await {
            tracing::warn!(table, error = %e, "deleting an expired writer lease failed");
        }
    }
    Ok(live)
}

/// For a whole-table operation that already holds the table lock: waits until the writers that
/// were running have finished (new ones see the table lock and stay out).
pub async fn wait_for_writers(store: &Arc<dyn LeaseStore>, table: &str, deadline: tokio::time::Instant) -> Result<()> {
    let mut delay = Duration::from_millis(200);
    loop {
        let live = live_writers(store, table).await?;
        if live.is_empty() {
            return Ok(());
        }
        if tokio::time::Instant::now() + delay > deadline {
            return Err(Error::with_details(
                code::TABLE_BUSY,
                format!("{} partition writes are still running on the table", live.len()),
                serde_json::to_value(&live).unwrap_or_default(),
            ));
        }
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(Duration::from_secs(2));
    }
}

/// A LeaseStore in memory, for tests.
#[derive(Default)]
pub struct MemoryLeases {
    items: std::sync::Mutex<std::collections::BTreeMap<(String, String), Lease>>,
}

#[async_trait::async_trait]
impl LeaseStore for MemoryLeases {
    async fn create(&self, table: &str, sk: &str, lease: &Lease) -> Result<bool> {
        let mut items = self.items.lock().unwrap();
        let key = (table.to_string(), sk.to_string());
        if items.contains_key(&key) {
            return Ok(false);
        }
        items.insert(key, lease.clone());
        Ok(true)
    }

    async fn get(&self, table: &str, sk: &str) -> Result<Option<Lease>> {
        Ok(self.items.lock().unwrap().get(&(table.to_string(), sk.to_string())).cloned())
    }

    async fn replace(&self, table: &str, sk: &str, expected: &str, lease: &Lease) -> Result<bool> {
        let mut items = self.items.lock().unwrap();
        match items.get_mut(&(table.to_string(), sk.to_string())) {
            Some(current) if current.holder == expected => {
                *current = lease.clone();
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    async fn delete(&self, table: &str, sk: &str, holder: &str) -> Result<()> {
        let mut items = self.items.lock().unwrap();
        let key = (table.to_string(), sk.to_string());
        if items.get(&key).is_some_and(|l| l.holder == holder) {
            items.remove(&key);
        }
        Ok(())
    }

    async fn list(&self, table: &str, prefix: &str) -> Result<Vec<Lease>> {
        let items = self.items.lock().unwrap();
        Ok(items.iter().filter(|((t, sk), _)| t == table && sk.starts_with(prefix)).map(|(_, l)| l.clone()).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lock::{LockSettings, TableLock};
    use object_store::memory::InMemory;

    struct Fixture {
        leases: Arc<dyn LeaseStore>,
        objects: Arc<dyn ObjectStore>,
        table_lock: Path,
    }

    fn fixture() -> Fixture {
        Fixture { leases: Arc::new(MemoryLeases::default()), objects: Arc::new(InMemory::new()), table_lock: Path::from("locks/t.json") }
    }

    fn keys(names: &[&str]) -> Vec<String> {
        names.iter().map(|n| n.to_string()).collect()
    }

    async fn acquire(f: &Fixture, batch: &str, partitions: &[&str], wait_ms: u64) -> Result<PartitionLease> {
        let settings = LeaseSettings { lease: Duration::from_secs(60), wait: Duration::from_millis(wait_ms) };
        PartitionLease::acquire(f.leases.clone(), &f.objects, &f.table_lock, "t", batch, "replace_partitions", &keys(partitions), &settings)
            .await
    }

    fn busy(r: Result<PartitionLease>) -> serde_json::Value {
        match r {
            Err(Error::Api(e)) if e.code == code::TABLE_BUSY => e.details.unwrap(),
            Err(e) => panic!("expected TABLE_BUSY, got {e}"),
            Ok(_) => panic!("expected TABLE_BUSY, got the lease"),
        }
    }

    #[tokio::test]
    async fn different_partitions_are_held_together_and_the_same_one_waits() {
        let f = fixture();
        let a = acquire(&f, "a", &["1", "2"], 0).await.unwrap();
        let b = acquire(&f, "b", &["3"], 0).await.unwrap();

        // "2" is taken: nothing of the request is kept, so "4" stays free.
        let details = busy(acquire(&f, "c", &["4", "2"], 0).await);
        assert_eq!(details["kind"], "partition");
        assert_eq!(details["partition"], "2");
        assert_eq!(details["owner"], "a");
        let d = acquire(&f, "d", &["4"], 0).await.unwrap();

        a.release().await;
        let c = acquire(&f, "c", &["1", "2"], 0).await.unwrap();
        for lease in [b, c, d] {
            lease.release().await;
        }
        assert!(f.leases.list("t", "").await.unwrap().is_empty(), "release leaves nothing behind");
    }

    #[tokio::test]
    async fn a_waiting_writer_gets_the_partition_when_it_is_released() {
        let f = fixture();
        let a = acquire(&f, "a", &["1"], 0).await.unwrap();
        let waiter = {
            let (leases, objects, path) = (f.leases.clone(), f.objects.clone(), f.table_lock.clone());
            tokio::spawn(async move {
                let settings = LeaseSettings { lease: Duration::from_secs(60), wait: Duration::from_secs(10) };
                PartitionLease::acquire(leases, &objects, &path, "t", "b", "replace_partitions", &keys(&["1"]), &settings).await
            })
        };
        tokio::time::sleep(Duration::from_millis(100)).await;
        a.release().await;
        waiter.await.unwrap().unwrap().release().await;
    }

    #[tokio::test]
    async fn a_dead_writers_partitions_are_taken_over() {
        let f = fixture();
        // A writer that died: its lease expired and its claim was never released.
        let dead = Lease { holder: "dead".into(), op: "replace_partitions".into(), batch_id: "x".into(), expires_at: now_ms() - 60_000 };
        assert!(f.leases.create("t", "w#dead", &dead).await.unwrap());
        assert!(f.leases.create("t", "l#1", &Lease { expires_at: 0, ..dead.clone() }).await.unwrap());
        // And one whose lease item is gone altogether.
        assert!(f.leases.create("t", "l#2", &Lease { holder: "gone".into(), expires_at: 0, ..dead.clone() }).await.unwrap());

        let a = acquire(&f, "a", &["1", "2"], 0).await.unwrap();
        assert_eq!(f.leases.get("t", "l#1").await.unwrap().unwrap().holder, a.token);
        assert_eq!(f.leases.get("t", "l#2").await.unwrap().unwrap().holder, a.token);
        // The dead writer does not count as running.
        assert_eq!(live_writers(&f.leases, "t").await.unwrap().len(), 1);
        assert!(f.leases.get("t", "w#dead").await.unwrap().is_none(), "expired lease deleted");
        a.release().await;
    }

    #[tokio::test]
    async fn writers_and_table_operations_exclude_each_other() {
        let f = fixture();
        let lock_settings = LockSettings { lease: Duration::from_secs(60), wait: Duration::ZERO };

        // A table operation holds the table lock: no writer gets in.
        let table = TableLock::acquire(f.objects.clone(), f.table_lock.clone(), "op", "compact", &lock_settings).await.unwrap();
        let details = busy(acquire(&f, "a", &["1"], 0).await);
        assert_eq!(details["kind"], "table_lock");
        assert_eq!(details["op"], "compact");
        assert!(live_writers(&f.leases, "t").await.unwrap().is_empty(), "the refused writer withdrew");
        table.release().await;

        // A writer is running: the table operation waits for it, then goes on.
        let a = acquire(&f, "a", &["1"], 0).await.unwrap();
        let soon = tokio::time::Instant::now() + Duration::from_millis(50);
        let err = wait_for_writers(&f.leases, "t", soon).await.unwrap_err().to_api();
        assert_eq!(err.code, code::TABLE_BUSY);
        let waiting = {
            let leases = f.leases.clone();
            tokio::spawn(async move { wait_for_writers(&leases, "t", tokio::time::Instant::now() + Duration::from_secs(10)).await })
        };
        tokio::time::sleep(Duration::from_millis(100)).await;
        a.release().await;
        waiting.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn many_writers_of_one_partition_hold_it_one_at_a_time() {
        let f = Arc::new(fixture());
        let inside = Arc::new(AtomicI64::new(0));
        let mut tasks = Vec::new();
        for i in 0..8 {
            let (f, inside) = (f.clone(), inside.clone());
            tasks.push(tokio::spawn(async move {
                let lease = acquire(&f, &format!("b{i}"), &["1", "2"], 20_000).await.unwrap();
                assert_eq!(inside.fetch_add(1, Ordering::SeqCst), 0, "two writers hold the same partition");
                tokio::time::sleep(Duration::from_millis(5)).await;
                inside.fetch_sub(1, Ordering::SeqCst);
                lease.release().await;
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
    }
}
