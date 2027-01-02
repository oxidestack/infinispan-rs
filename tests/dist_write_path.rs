//! The triangle write path of a `DIST_SYNC` cache over the in-memory cluster: which commands travel where, the order
//! a backup applies them in, and what a member leaving in the middle of a write does.

use std::borrow::Cow;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use infinispan::cache::time_service::ControlledTimeService;
use infinispan::cache::write_pipeline::CacheEngine;
use infinispan::cache::testing::{Intercepted, ReplCluster, RpcInterceptor};
use infinispan::ch::address::Address;
use infinispan::ch::key_partitioner::Grouper;
use infinispan::commands::metadata::{Expiry, Metadata};
use infinispan::commands::object::{CacheObject, UserValue};
use infinispan::commands::rpc::{CacheRpcCommand, CacheRpcPayload, ClusteredGet};
use infinispan::commands::triangle::{AckResult, BackupOperation};
use infinispan::commands::write::{CommandInvocationId, PutKeyValue, Remove, ValueMatcher, WriteCommand, flags};
use infinispan::marshall::schema::{BiFunction, Schema};
use infinispan::protostream::{self, Message, TagReader, TagWriter, TypeRef};
use infinispan::topology::messages::{Response, ResponseValue};
use infinispan::topology::support::BoxFuture;
use infinispan::topology::wire::ObjectInput;
use tokio::sync::Semaphore;

mod common_dist_cache;
use common_dist_cache::*;

async fn cluster() -> Arc<ReplCluster> {
    Arc::new(ReplCluster::start_with(3, &[CACHE], |c| c.distributed(2)).await)
}

/// A key whose primary owner is node `primary` and whose backup is node `backup`, the `n`th such.
fn key_owned_by(c: &ReplCluster, primary: usize, backup: usize, n: usize) -> String {
    let (a, b) = (c.address(primary), c.address(backup));
    (0..)
        .map(|i| format!("key{i}"))
        .filter(|k| {
            let engine = c.cache(0, CACHE).engine().clone();
            let (_, owners) = engine.owners_of(&s(k)).unwrap();
            owners == [a.clone(), b.clone()]
        })
        .nth(n)
        .unwrap()
}

/// Records every cache command between nodes, and holds back the first backup write of one key until released (a
/// retried write's backup passes).
struct Record {
    c: Arc<ReplCluster>,
    seen: Mutex<Vec<(usize, usize, &'static str)>>,
    hold: Option<String>,
    held: Semaphore,
    taken: AtomicBool,
    release: Arc<Semaphore>,
}

impl Record {
    fn install(c: &Arc<ReplCluster>, hold: Option<&str>) -> Arc<Self> {
        let r = Arc::new(Self { c: c.clone(), seen: Mutex::default(), hold: hold.map(str::to_owned), held: Semaphore::new(0), taken: AtomicBool::new(false), release: Arc::new(Semaphore::new(0)) });
        c.set_interceptor(Some(r.clone()));
        r
    }

    fn seen(&self) -> Vec<(usize, usize, &'static str)> {
        self.seen.lock().unwrap().clone()
    }

    /// Waits until a backup write of the held key is in flight.
    async fn holding(&self) {
        self.held.acquire().await.unwrap().forget();
    }

    fn release(&self) {
        self.release.add_permits(1000);
    }
}

impl RpcInterceptor for Record {
    fn intercept(&self, from: &Address, to: &Address, command: &CacheRpcCommand) -> BoxFuture<'static, Intercepted> {
        let (kind, hold) = match &command.payload {
            CacheRpcPayload::Single(_) => ("single", false),
            CacheRpcPayload::ClusteredGet(_) => ("get", false),
            CacheRpcPayload::BackupWrite(b) => {
                let key = match &b.operation {
                    BackupOperation::Write { key, .. } | BackupOperation::Remove { key, .. } => Some(key),
                    BackupOperation::PutMap { entries, .. } => entries.first().map(|(k, _)| k),
                    _ => None,
                };
                ("backup", self.hold.as_deref().is_some_and(|h| key.is_some_and(|k| k.as_str() == Some(h))))
            }
            CacheRpcPayload::Ack(a) => (if matches!(a.result, AckResult::Applied { .. }) { "ack" } else { "failure" }, false),
            _ => return Box::pin(async { Intercepted::Deliver }),
        };
        self.seen.lock().unwrap().push((self.c.index_of(from), self.c.index_of(to), kind));
        if !hold || self.taken.swap(true, Ordering::SeqCst) {
            return Box::pin(async { Intercepted::Deliver });
        }
        self.held.add_permits(1);
        let release = self.release.clone();
        Box::pin(async move {
            release.acquire().await.unwrap().forget();
            Intercepted::Deliver
        })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_originator_decides_which_commands_travel() {
    let c = cluster().await;
    let key = key_owned_by(&c, 0, 1, 0);
    for (origin, expected) in [
        // the primary: a backup write, and the backup's ack back
        (0, vec![(0, 1, "backup"), (1, 0, "ack")]),
        // the backup: the write to the primary, and no ack on the wire from itself
        (1, vec![(1, 0, "single"), (0, 1, "backup")]),
        // a node that owns nothing: the triangle
        (2, vec![(2, 0, "single"), (0, 1, "backup"), (1, 2, "ack")]),
    ] {
        let record = Record::install(&c, None);
        c.cache(origin, CACHE).with_flags(infinispan::commands::write::flags::IGNORE_RETURN_VALUES).put(&s(&key), &s("v")).await.unwrap();
        assert_eq!(record.seen(), expected, "originator {origin}");
        c.set_interceptor(None);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_write_waits_for_its_backups_ack() {
    let c = cluster().await;
    for origin in 0..3 {
        let key = key_owned_by(&c, 0, 1, origin);
        let record = Record::install(&c, Some(&key));
        let cache = c.cache(origin, CACHE);
        let k = s(&key);
        let write = tokio::spawn(async move { cache.put(&k, &s("v")).await });
        record.holding().await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!write.is_finished(), "originator {origin} did not wait");
        record.release();
        write.await.unwrap().unwrap();
        assert_eq!(c.cache(1, CACHE).engine().local_get(&s(&key)), Some(s("v")));
        c.set_interceptor(None);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_backup_applies_a_segments_writes_in_the_primarys_order() {
    let c = cluster().await;
    let first = key_owned_by(&c, 0, 1, 0);
    let segment = |k: &str| c.cache(0, CACHE).engine().segment_of(&s(k)).unwrap();
    // another key of the same segment
    let second = (0..).map(|i| format!("other{i}")).find(|k| segment(k) == segment(&first)).unwrap();
    let record = Record::install(&c, Some(&first));
    let (cache, k) = (c.cache(0, CACHE), s(&first));
    let slow = tokio::spawn(async move { cache.put(&k, &s("1")).await });
    record.holding().await;
    let (cache, k) = (c.cache(0, CACHE), s(&second));
    let fast = tokio::spawn(async move { cache.put(&k, &s("2")).await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(c.cache(1, CACHE).engine().local_get(&s(&second)), None, "applied before the write numbered ahead of it");
    assert!(!fast.is_finished());
    record.release();
    slow.await.unwrap().unwrap();
    fast.await.unwrap().unwrap();
    assert_eq!(c.cache(1, CACHE).engine().local_get(&s(&second)), Some(s("2")));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_remove_of_a_missing_key_returns_from_every_originator() {
    let c = cluster().await;
    let key = key_owned_by(&c, 0, 1, 0);
    for origin in 0..3 {
        let removed = tokio::time::timeout(Duration::from_secs(5), c.cache(origin, CACHE).remove(&s(&key))).await;
        assert_eq!(removed.expect("no ack was lost").unwrap(), None, "originator {origin}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_backup_that_leaves_in_the_middle_of_a_write_is_not_waited_for() {
    for origin in [0, 2] {
        let c = cluster().await;
        let key = key_owned_by(&c, 0, 1, 0);
        let record = Record::install(&c, Some(&key));
        let (cache, k) = (c.cache(origin, CACHE), s(&key));
        let write = tokio::spawn(async move { cache.put(&k, &s("v")).await });
        record.holding().await;
        c.kill_node(1);
        write.await.unwrap().unwrap();
        record.release();
        c.nodes.wait_for_no_rebalance(&[0, 2], CACHE, Duration::from_secs(20)).await.unwrap();
        c.wait_for_engines(Duration::from_secs(20)).await;
        for node in [0, 2] {
            eventually("both survivors own the key", || c.cache(node, CACHE).engine().local_get(&s(&key)) == Some(s("v"))).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_write_whose_primary_dies_is_retried_on_the_next_one() {
    for origin in [1, 2] {
        let c = cluster().await;
        let key = key_owned_by(&c, 0, 1, 0);
        let record = Record::install(&c, Some(&key));
        let (cache, k) = (c.cache(origin, CACHE), s(&key));
        let write = tokio::spawn(async move { cache.put(&k, &s("v")).await });
        record.holding().await;
        c.kill_node(0);
        record.release();
        write.await.unwrap().unwrap();
        c.nodes.wait_for_no_rebalance(&[1, 2], CACHE, Duration::from_secs(20)).await.unwrap();
        c.wait_for_engines(Duration::from_secs(20)).await;
        for node in [1, 2] {
            eventually("both survivors own the key", || c.cache(node, CACHE).engine().local_get(&s(&key)) == Some(s("v"))).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn one_owner_keeps_one_copy_and_every_node_reads_and_writes_it() {
    let c = ReplCluster::start_with(3, &[CACHE], |c| c.distributed(1)).await;
    for i in 0..60 {
        c.cache(i % 3, CACHE).put(&s(&format!("k{i}")), &s(&i.to_string())).await.unwrap();
    }
    assert_eq!((0..3).map(|n| c.cache(n, CACHE).size()).sum::<usize>(), 60);
    for i in 0..60 {
        for node in 0..3 {
            assert_eq!(c.cache(node, CACHE).get(&s(&format!("k{i}"))).await.unwrap(), Some(s(&i.to_string())));
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn joins_and_leaves_lose_no_entry() {
    let c = ReplCluster::start_with(2, &[CACHE], |c| c.distributed(2)).await;
    let write = async |node: usize, from: usize| {
        for i in from..from + 100 {
            c.cache(node, CACHE).put(&s(&format!("k{i}")), &s(&i.to_string())).await.unwrap();
        }
    };
    let holds = async |nodes: &[usize], n: usize| {
        c.nodes.wait_for_no_rebalance(nodes, CACHE, Duration::from_secs(20)).await.unwrap();
        c.wait_for_engines(Duration::from_secs(20)).await;
        eventually("two copies of every entry, no stale one", || nodes.iter().map(|i| c.cache(*i, CACHE).size()).sum::<usize>() == 2 * n).await;
        for &node in nodes {
            for i in 0..n {
                assert_eq!(c.cache(node, CACHE).get(&s(&format!("k{i}"))).await.unwrap(), Some(s(&i.to_string())), "node {node} k{i}");
            }
        }
    };
    write(0, 0).await;
    let third = c.add_node_and_join(&[CACHE], |cfg| cfg.distributed(2)).await;
    holds(&[0, 1, third], 100).await;
    write(third, 100).await;
    let fourth = c.add_node_and_join(&[CACHE], |cfg| cfg.distributed(2)).await;
    holds(&[0, 1, third, fourth], 200).await;
    c.kill_node(0);
    holds(&[1, third, fourth], 200).await;
    c.stop_cache(third, CACHE).await;
    holds(&[1, fourth], 200).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_with_no_capacity_owns_nothing_and_reads_and_writes_everything() {
    let c = ReplCluster::start_with(2, &[CACHE], |c| c.distributed(2)).await;
    let zero = c.add_node_and_join(&[CACHE], |mut cfg| {
        cfg.capacity_factor = 0.0;
        cfg.distributed(2)
    }).await;
    c.nodes.wait_for_no_rebalance(&[0, 1, zero], CACHE, Duration::from_secs(20)).await.unwrap();
    c.wait_for_engines(Duration::from_secs(20)).await;
    for i in 0..50 {
        let key = s(&format!("k{i}"));
        assert!(!owners(&c, 0, &key).contains(&zero));
        c.cache(zero, CACHE).put(&key, &s("v")).await.unwrap();
        assert_eq!(c.cache(zero, CACHE).get(&key).await.unwrap(), Some(s("v")));
        assert_eq!(c.cache(zero, CACHE).engine().local_get(&key), None);
    }
    assert_eq!((c.cache(0, CACHE).size(), c.cache(1, CACHE).size()), (50, 50));
}

/// How often [`FailsOnBackup`] has run since a test reset it.
static APPLIED: AtomicUsize = AtomicUsize::new(0);

/// A function that works where it runs first, the primary owner, and throws on the next node.
struct FailsOnBackup;

impl Message for FailsOnBackup {
    const TYPE: TypeRef<'static> = TypeRef::Id(100_003);

    fn encode(&self, _w: &mut TagWriter) -> protostream::Result<()> {
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> protostream::Result<Self> {
        loop {
            match r.read_tag()? {
                0 => return Ok(FailsOnBackup),
                tag => _ = r.skip_field(tag)?,
            }
        }
    }
}

impl BiFunction for FailsOnBackup {
    fn apply(&self, _key: &CacheObject, _value: Option<&CacheObject>) -> infinispan::marshall::Result<Option<CacheObject>> {
        match APPLIED.fetch_add(1, Ordering::SeqCst) {
            0 => Ok(Some(s("v"))),
            _ => Err(infinispan::marshall::Error::Malformed("the backup cannot".into())),
        }
    }
}

/// `ExceptionAckCommand`: a backup's failure reaches the originator, which fails the write at once, wherever it is.
#[tokio::test(flavor = "multi_thread")]
async fn a_backup_that_fails_a_write_fails_it_on_the_originator() {
    let mut schema = Schema::default();
    schema.bi_function::<FailsOnBackup>().unwrap();
    let schema = Arc::new(schema);
    let c = ReplCluster::start_with(3, &[CACHE], move |c| c.distributed(2).with_schema(schema.clone())).await;
    for origin in 0..3 {
        let key = s(&key_owned_by(&c, 0, 1, origin));
        APPLIED.store(0, Ordering::SeqCst);
        let cache = c.cache(origin, CACHE);
        let write = cache.compute(&key, UserValue::of(&FailsOnBackup).unwrap());
        let error = tokio::time::timeout(Duration::from_secs(5), write).await.expect("no wait for the ack timeout").expect_err("the backup failed");
        assert!(error.to_string().contains("the backup cannot"), "originator {origin}: {error}");
        assert_eq!(c.cache(1, CACHE).engine().local_get(&key), None);
    }
}

/// `BaseDistributionInterceptor.visitGetCommand`: a node that does not read the key's segment does not answer "no
/// value", it answers that it cannot tell.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_does_not_read_a_segment_answers_unsure() {
    let c = cluster().await;
    let key = s(&key_owned_by(&c, 0, 1, 0));
    c.cache(0, CACHE).put(&key, &s("v")).await.unwrap();
    let engine: Arc<CacheEngine> = c.cache(2, CACHE).engine().clone();
    let get = ClusteredGet { key: key.clone(), segment: Some(engine.segment_of(&key).unwrap()), flags: 0, is_write: false, topology_id: engine.topology_id().unwrap() };
    let request = CacheRpcCommand { cache_name: CACHE.into(), payload: CacheRpcPayload::ClusteredGet(get) }.to_bytes();
    let answer = engine.handle_rpc(&request).await.unwrap().expect("a response");
    assert_eq!(ObjectInput::new(&answer).read_response().unwrap(), Response::Unsure);
}

/// `n` entries `stem0`.. with the value `value`.
fn batch(stem: &str, n: usize, value: &str) -> Vec<(CacheObject, CacheObject)> {
    (0..n).map(|i| (s(&format!("{stem}{i}")), s(value))).collect()
}

/// `putAll` from every node: each entry is on its owners alone, and `getAndPutAll` returns what was there.
#[tokio::test(flavor = "multi_thread")]
async fn put_all_writes_every_entry_on_its_owners() {
    for owners_per_key in [1, 2] {
        let c = ReplCluster::start_with(3, &[CACHE], move |c| c.distributed(owners_per_key)).await;
        for origin in 0..3 {
            let stem = format!("n{origin}-");
            c.cache(origin, CACHE).put_all(&batch(&stem, 40, "a")).await.unwrap();
            let mut previous = c.cache((origin + 1) % 3, CACHE).get_and_put_all(&batch(&stem, 41, "b")).await.unwrap();
            previous.sort_by_key(|(k, _)| k.as_str().map(str::to_owned));
            let mut expected = batch(&stem, 40, "a");
            expected.sort_by_key(|(k, _)| k.as_str().map(str::to_owned));
            assert_eq!(previous, expected, "originator {origin}");
            for i in 0..41 {
                let key = s(&format!("{stem}{i}"));
                let held_by = owners(&c, 0, &key);
                assert_eq!(held_by.len(), owners_per_key as usize);
                for node in 0..3 {
                    assert_eq!(c.cache(node, CACHE).engine().local_get(&key), held_by.contains(&node).then(|| s("b")), "node {node} {stem}{i}");
                }
            }
        }
    }
}

/// A `putAll` of a replicated cache goes to each key's primary owner and from there to every member.
#[tokio::test(flavor = "multi_thread")]
async fn put_all_writes_every_entry_of_a_replicated_cache_on_every_node() {
    let c = ReplCluster::start_with(3, &[CACHE], |c| c).await;
    for origin in 0..3 {
        let stem = format!("n{origin}-");
        c.cache(origin, CACHE).put_all(&batch(&stem, 30, "a")).await.unwrap();
        assert_eq!(c.cache((origin + 1) % 3, CACHE).get_and_put_all(&batch(&stem, 30, "b")).await.unwrap().len(), 30);
        for node in 0..3 {
            for (key, value) in batch(&stem, 30, "b") {
                assert_eq!(c.cache(node, CACHE).engine().local_get(&key), Some(value), "node {node}");
            }
        }
    }
}

/// `BackupMultiKeyAckCommand`: a `putAll` returns once the backup of every segment written has acked it.
#[tokio::test(flavor = "multi_thread")]
async fn a_put_all_waits_for_the_ack_of_every_segment() {
    let c = cluster().await;
    let keys: Vec<(String, CacheObject)> = (0..2).map(|n| (key_owned_by(&c, 0, 1, n), s("v"))).collect();
    let segment = |k: &str| c.cache(0, CACHE).engine().segment_of(&s(k)).unwrap();
    assert_ne!(segment(&keys[0].0), segment(&keys[1].0), "two segments");
    let entries: Vec<(CacheObject, CacheObject)> = keys.iter().map(|(k, v)| (s(k), v.clone())).collect();
    for origin in 0..3 {
        // holds the second segment's backup write: the first one's ack alone does not finish the command
        let record = Record::install(&c, Some(&keys[1].0));
        let (cache, entries) = (c.cache(origin, CACHE), entries.clone());
        let write = tokio::spawn(async move { cache.put_all(&entries).await });
        record.holding().await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!write.is_finished(), "originator {origin} did not wait");
        record.release();
        write.await.unwrap().unwrap();
        c.set_interceptor(None);
    }
}

/// Which command sent to which node a [`Hold`] holds.
type Matches = dyn Fn(&Address, &CacheRpcCommand) -> bool + Send + Sync;

/// Holds the first command `matches` picks until released, then does `then` with it.
struct Hold {
    matches: Box<Matches>,
    then: Mutex<Option<Intercepted>>,
    taken: AtomicBool,
    held: Semaphore,
    release: Arc<Semaphore>,
}

impl Hold {
    fn install(c: &ReplCluster, then: Intercepted, matches: impl Fn(&Address, &CacheRpcCommand) -> bool + Send + Sync + 'static) -> Arc<Self> {
        let h = Arc::new(Self { matches: Box::new(matches), then: Mutex::new(Some(then)), taken: AtomicBool::new(false), held: Semaphore::new(0), release: Arc::new(Semaphore::new(0)) });
        c.set_interceptor(Some(h.clone()));
        h
    }

    async fn holding(&self) {
        self.held.acquire().await.unwrap().forget();
    }

    fn release(&self) {
        self.release.add_permits(1);
    }
}

impl RpcInterceptor for Hold {
    fn intercept(&self, _from: &Address, to: &Address, command: &CacheRpcCommand) -> BoxFuture<'static, Intercepted> {
        if !(self.matches)(to, command) || self.taken.swap(true, Ordering::SeqCst) {
            return Box::pin(async { Intercepted::Deliver });
        }
        self.held.add_permits(1);
        let (release, then) = (self.release.clone(), self.then.lock().unwrap().take().expect("held once"));
        Box::pin(async move {
            release.acquire().await.unwrap().forget();
            then
        })
    }
}

/// One key of each primary owner, node by node, the backup of each the next node.
fn a_key_of_each_primary(c: &ReplCluster) -> Vec<String> {
    (0..3).map(|n| key_owned_by(c, n, (n + 1) % 3, 0)).collect()
}

fn entries(keys: &[String], value: &str) -> Vec<(CacheObject, CacheObject)> {
    keys.iter().map(|k| (s(k), s(value))).collect()
}

fn previous_of(previous: &[(CacheObject, CacheObject)], key: &str) -> Option<CacheObject> {
    previous.iter().find(|(k, _)| k.as_str() == Some(key)).map(|(_, v)| v.clone())
}

/// A `getAndPutAll` that meets a new topology runs again whole. As measured on three 15.0.19 members: the originator's
/// own share was not committed and one primary refused its share, so their keys report the old value; the keys of the
/// primary that had already answered report the new one.
#[tokio::test(flavor = "multi_thread")]
async fn a_put_all_retried_in_a_new_topology_reports_what_java_reports() {
    let c = Arc::new(cluster_with_timeout(Duration::from_secs(15)).await);
    let keys = a_key_of_each_primary(&c);
    c.cache(0, CACHE).put_all(&entries(&keys, "old")).await.unwrap();
    let refused = c.address(2);
    let hold = Hold::install(&c, Intercepted::Deliver, move |to, command| *to == refused && matches!(command.payload, CacheRpcPayload::Single(_)));
    let (cache, new) = (c.cache(0, CACHE), entries(&keys, "new"));
    let write = tokio::spawn(async move { cache.get_and_put_all(&new).await });
    hold.holding().await;
    let second = c.clone();
    eventually("the other primary's share is committed", || second.cache(1, CACHE).engine().local_get(&s(&keys[1])) == Some(s("new"))).await;
    assert_eq!(c.cache(0, CACHE).engine().local_get(&s(&keys[0])), Some(s("old")), "committed before every share answered");
    // a member with no capacity: a new topology, the same owners
    c.add_node_and_join(&[CACHE], |mut cfg| {
        cfg.capacity_factor = 0.0;
        cfg.distributed(2)
    })
    .await;
    c.nodes.wait_for_no_rebalance(&[0, 1, 2, 3], CACHE, Duration::from_secs(20)).await.unwrap();
    c.wait_for_engines(Duration::from_secs(20)).await;
    hold.release();
    let previous = write.await.unwrap().unwrap();
    assert_eq!(previous_of(&previous, &keys[0]), Some(s("old")));
    assert_eq!(previous_of(&previous, &keys[1]), Some(s("new")));
    assert_eq!(previous_of(&previous, &keys[2]), Some(s("old")));
    for key in &keys {
        for node in 0..3 {
            let held = c.cache(node, CACHE).engine().local_get(&s(key));
            assert_eq!(held, owners(&c, 0, &s(key)).contains(&node).then(|| s("new")), "node {node} {key}");
        }
    }
}

/// A backup that never acks fails the `putAll`. Java commits the originator's own keys only when the whole command
/// succeeded, so they keep their values; the other primaries' keys are written.
#[tokio::test(flavor = "multi_thread")]
async fn a_put_all_that_fails_leaves_the_originators_own_keys_unwritten() {
    let c = cluster_with_timeout(Duration::from_secs(1)).await;
    let keys = a_key_of_each_primary(&c);
    c.cache(0, CACHE).put_all(&entries(&keys, "old")).await.unwrap();
    // node 1's backup write of its own key, to node 2, is lost
    let (backup, lost) = (c.address(2), keys[1].clone());
    let hold = Hold::install(&c, Intercepted::Answer(None), move |to, command| {
        let CacheRpcPayload::BackupWrite(b) = &command.payload else { return false };
        *to == backup && matches!(&b.operation, BackupOperation::PutMap { entries, .. } if entries.iter().any(|(k, _)| k.as_str() == Some(&lost)))
    });
    hold.release();
    let error = c.cache(0, CACHE).put_all(&entries(&keys, "new")).await.expect_err("an ack is missing");
    assert!(error.to_string().contains("ISPN000427"), "{error}");
    let held = |node: usize, key: &str| c.cache(node, CACHE).engine().local_get(&s(key));
    assert_eq!(held(0, &keys[0]), Some(s("old")));
    assert_eq!(held(1, &keys[1]), Some(s("new")));
    assert_eq!(held(2, &keys[2]), Some(s("new")));
    // its keys are unlocked
    c.set_interceptor(None);
    c.cache(0, CACHE).put(&s(&keys[0]), &s("after")).await.unwrap();
    assert_eq!(held(0, &keys[0]), Some(s("after")));
}

/// A member that leaves in the middle of a `putAll`: a backup is not waited for, and the share of a primary is written
/// again on the next one.
#[tokio::test(flavor = "multi_thread")]
async fn a_put_all_survives_a_member_that_leaves_in_the_middle() {
    for (leaver, primary_share) in [(2, false), (2, true), (1, true)] {
        let c = cluster_with_timeout(Duration::from_secs(15)).await;
        let keys = a_key_of_each_primary(&c);
        let gone = c.address(leaver);
        let hold = Hold::install(&c, Intercepted::Deliver, move |to, command| {
            *to == gone
                && match command.payload {
                    CacheRpcPayload::Single(_) => primary_share,
                    CacheRpcPayload::BackupWrite(_) => !primary_share,
                    _ => false,
                }
        });
        let (cache, new) = (c.cache(0, CACHE), entries(&keys, "v"));
        let write = tokio::spawn(async move { cache.put_all(&new).await });
        hold.holding().await;
        c.kill_node(leaver);
        hold.release();
        write.await.unwrap().unwrap();
        let survivors: Vec<usize> = (0..3).filter(|n| *n != leaver).collect();
        c.nodes.wait_for_no_rebalance(&survivors, CACHE, Duration::from_secs(20)).await.unwrap();
        c.wait_for_engines(Duration::from_secs(20)).await;
        for &node in &survivors {
            for key in &keys {
                eventually("both survivors own every key", || c.cache(node, CACHE).engine().local_get(&s(key)) == Some(s("v"))).await;
            }
        }
    }
}

/// `putAll(map, lifespan, unit)`: every owner holds each entry for that long and no longer.
#[tokio::test(flavor = "multi_thread")]
async fn a_put_all_with_a_lifespan_expires_on_every_owner() {
    let c = ReplCluster::start_with(3, &[CACHE], |c| c.distributed(2)).await;
    let time = Arc::new(ControlledTimeService::new());
    for node in 0..3 {
        c.set_time_service(node, time.clone());
    }
    let keys = a_key_of_each_primary(&c);
    c.cache(0, CACHE).put_all_with_lifespan(&entries(&keys, "v"), Duration::from_secs(60)).await.unwrap();
    time.advance(59_000);
    for key in &keys {
        assert_eq!(c.cache(0, CACHE).get(&s(key)).await.unwrap(), Some(s("v")));
    }
    time.advance(2_000);
    for key in &keys {
        for node in 0..3 {
            assert_eq!(c.cache(node, CACHE).engine().local_get(&s(key)), None, "node {node} {key}");
        }
    }
}

async fn cluster_with_timeout(remote: Duration) -> ReplCluster {
    ReplCluster::start_with(3, &[CACHE], move |mut c| {
        c.remote_timeout = remote;
        c.distributed(2)
    })
    .await
}

/// `GroupingPartitioner`: with groups enabled, a key is where its group is.
#[tokio::test(flavor = "multi_thread")]
async fn a_grouped_key_is_on_its_groups_owners() {
    let c = ReplCluster::start_with(3, &[CACHE], |c| c.distributed(2).with_groups(vec![Arc::new(Prefix)])).await;
    for i in 0..30 {
        let key = s(&format!("g{}:{i}", i % 3));
        let group = s(&format!("g{}", i % 3));
        let engine = c.cache(0, CACHE).engine().clone();
        assert_eq!(engine.segment_of(&key).unwrap(), engine.segment_of(&group).unwrap());
        c.cache(i % 3, CACHE).put(&key, &s("v")).await.unwrap();
        for node in 0..3 {
            assert_eq!(c.cache(node, CACHE).engine().local_get(&key).is_some(), owners(&c, 0, &group).contains(&node), "node {node} group {i}");
        }
    }
}

/// The group of `group:anything` is `group`.
struct Prefix;

impl Grouper<CacheObject> for Prefix {
    fn compute_group<'a>(&self, key: &'a CacheObject, group: Option<Cow<'a, str>>) -> Option<Cow<'a, str>> {
        key.as_str().and_then(|k| k.split_once(':')).map(|(g, _)| Cow::Borrowed(g)).or(group)
    }
}

/// Holds every `SingleRpcCommand` until released.
struct Gate {
    arrived: AtomicUsize,
    release: Arc<Semaphore>,
}

impl RpcInterceptor for Gate {
    fn intercept(&self, _from: &Address, _to: &Address, command: &CacheRpcCommand) -> BoxFuture<'static, Intercepted> {
        if !matches!(command.payload, CacheRpcPayload::Single(_)) {
            return Box::pin(async { Intercepted::Deliver });
        }
        self.arrived.fetch_add(1, Ordering::SeqCst);
        let release = self.release.clone();
        Box::pin(async move {
            release.acquire().await.unwrap().forget();
            Intercepted::Deliver
        })
    }
}

/// Two members that `putAll` the same keys each keep the locks of their own keys while the other's share waits for
/// them, as in Infinispan: the lock timeout breaks the wait, and no lock stays behind.
#[tokio::test(flavor = "multi_thread")]
async fn two_members_that_put_all_the_same_keys_fail_by_the_lock_timeout() {
    const REMOTE: Duration = Duration::from_secs(60);
    let c = ReplCluster::start_with(2, &[CACHE], |mut c| {
        c.lock_acquisition_timeout = Duration::from_secs(1);
        c.remote_timeout = REMOTE;
        c.distributed(2)
    })
    .await;
    let keys: Vec<String> = (0..2).flat_map(|n| (0..3).map(move |i| (n, i))).map(|(n, i)| key_owned_by(&c, n, 1 - n, i)).collect();
    let gate = Arc::new(Gate { arrived: AtomicUsize::new(0), release: Arc::new(Semaphore::new(0)) });
    c.set_interceptor(Some(gate.clone()));
    let writes: Vec<_> = (0..2)
        .map(|n| {
            let (cache, entries) = (c.cache(n, CACHE), entries(&keys, &format!("v{n}")));
            tokio::spawn(async move { cache.put_all(&entries).await })
        })
        .collect();
    // both shares are on their way and each member holds its own keys
    eventually("each member locked its own keys", || {
        gate.arrived.load(Ordering::SeqCst) == 2 && (0..2).all(|n| keys[n * 3..(n + 1) * 3].iter().all(|k| c.cache(n, CACHE).engine().is_locked(&s(k))))
    })
    .await;
    gate.release.add_permits(2);
    let mut errors = Vec::new();
    for write in writes {
        let done = tokio::time::timeout(REMOTE / 2, write).await.expect("a putAll hung").unwrap();
        errors.extend(done.err().map(|e| e.to_string()));
    }
    // the first to give up unlocks its keys, which may let the other's share through
    assert!(!errors.is_empty(), "neither putAll met the other's locks");
    for error in &errors {
        assert!(error.contains("ISPN000299"), "{error}");
    }
    for key in &keys {
        for node in 0..2 {
            eventually("every lock is free", || !c.cache(node, CACHE).engine().is_locked(&s(key))).await;
        }
    }
    c.set_interceptor(None);
    for node in 0..2 {
        c.cache(node, CACHE).put_all(&entries(&keys, "after")).await.unwrap();
    }
    for key in &keys {
        for node in 0..2 {
            assert_eq!(c.cache(node, CACHE).engine().local_get(&s(key)), Some(s("after")), "node {node} {key}");
        }
    }
}

/// A function that returns the value it was given, which only gives the entry a new expiration.
struct Same;

impl Message for Same {
    const TYPE: TypeRef<'static> = TypeRef::Id(100_004);
    fn encode(&self, _w: &mut TagWriter) -> protostream::Result<()> {
        Ok(())
    }
    fn decode(_r: &mut TagReader<'_>) -> protostream::Result<Self> {
        Ok(Same)
    }
}

impl BiFunction for Same {
    fn apply(&self, _key: &CacheObject, value: Option<&CacheObject>) -> infinispan::marshall::Result<Option<CacheObject>> {
        Ok(value.cloned())
    }
}

/// `computeIfPresent(key, function, lifespan, unit, maxIdle, unit)` from every node: each owner expires the entry when
/// the new lifespan says.
#[tokio::test(flavor = "multi_thread")]
async fn a_compute_if_present_gives_the_entry_its_new_lifespan() {
    let mut schema = Schema::default();
    schema.bi_function::<Same>().unwrap();
    let schema = Arc::new(schema);
    let c = ReplCluster::start_with(3, &[CACHE], move |c| c.distributed(2).with_schema(schema.clone())).await;
    let time = Arc::new(ControlledTimeService::new());
    for node in 0..3 {
        c.set_time_service(node, time.clone());
    }
    let metadata = Metadata { expiry: Expiry::Expirable { lifespan: 60_000, max_idle: -1 }, version: None };
    for origin in 0..3 {
        let key = s(&key_owned_by(&c, 0, 1, origin));
        let cache = c.cache(origin, CACHE);
        cache.put(&key, &s("v")).await.unwrap();
        let function = UserValue::of(&Same).unwrap();
        assert_eq!(cache.compute_if_present_with_metadata(&key, function, metadata).await.unwrap(), Some(s("v")));
        time.advance(59_000);
        assert_eq!(cache.get(&key).await.unwrap(), Some(s("v")), "originator {origin}");
        time.advance(2_000);
        for node in 0..3 {
            assert_eq!(c.cache(node, CACHE).engine().local_get(&key), None, "originator {origin}, node {node}");
        }
    }
}

/// `putIfAbsent(key, value, lifespan, unit, maxIdle, unit)` from every node: each owner keeps the entry for that long.
#[tokio::test(flavor = "multi_thread")]
async fn a_put_if_absent_keeps_the_entry_for_its_lifespan() {
    let c = cluster().await;
    let time = Arc::new(ControlledTimeService::new());
    for node in 0..3 {
        c.set_time_service(node, time.clone());
    }
    let metadata = Metadata { expiry: Expiry::Expirable { lifespan: 60_000, max_idle: -1 }, version: None };
    for origin in 0..3 {
        let key = s(&key_owned_by(&c, 0, 1, origin));
        let cache = c.cache(origin, CACHE);
        assert_eq!(cache.put_if_absent_with_metadata(&key, &s("v"), metadata).await.unwrap(), None);
        assert_eq!(cache.put_if_absent_with_metadata(&key, &s("w"), metadata).await.unwrap(), Some(s("v")));
        time.advance(59_000);
        assert_eq!(cache.get(&key).await.unwrap(), Some(s("v")), "originator {origin}");
        time.advance(2_000);
        for node in 0..3 {
            assert_eq!(c.cache(node, CACHE).engine().local_get(&key), None, "originator {origin}, node {node}");
        }
    }
}

/// Kills the primary once it has applied a write that node `from` forwarded to it, before its answer is read.
struct DiesAfterWriting {
    c: Arc<ReplCluster>,
    from: Address,
    done: AtomicBool,
}

impl RpcInterceptor for DiesAfterWriting {
    fn intercept(&self, _from: &Address, _to: &Address, _command: &CacheRpcCommand) -> BoxFuture<'static, Intercepted> {
        Box::pin(async { Intercepted::Deliver })
    }

    fn after(&self, from: &Address, to: &Address, command: &CacheRpcCommand) -> BoxFuture<'static, ()> {
        if *from == self.from && *to == self.c.address(0) && matches!(command.payload, CacheRpcPayload::Single(_)) && !self.done.swap(true, Ordering::SeqCst) {
            self.c.kill_node(0);
        }
        Box::pin(async {})
    }
}

/// A cluster whose key `k` holds `before`, and whose primary dies after it applied the next write of node 2.
async fn primary_dies_after_writing(before: Option<&str>) -> (Arc<ReplCluster>, String) {
    let c = cluster().await;
    let key = key_owned_by(&c, 0, 1, 0);
    if let Some(v) = before {
        c.cache(2, CACHE).put(&s(&key), &s(v)).await.unwrap();
    }
    c.set_interceptor(Some(Arc::new(DiesAfterWriting { c: c.clone(), from: c.address(2), done: AtomicBool::new(false) })));
    (c, key)
}

/// `ValueMatcher.matcherForRetry`: the retried write finds its own value on the new primary, which was a backup, and
/// answers as the first attempt would have, where the command says enough to.
#[tokio::test(flavor = "multi_thread")]
async fn a_conditional_write_that_reached_the_primary_that_died_succeeds_on_retry() {
    let (c, k) = primary_dies_after_writing(None).await;
    assert_eq!(c.cache(2, CACHE).put_if_absent(&s(&k), &s("new")).await.unwrap(), None);
    assert_eq!(c.cache(1, CACHE).get(&s(&k)).await.unwrap(), Some(s("new")));

    let (c, k) = primary_dies_after_writing(Some("old")).await;
    assert!(c.cache(2, CACHE).replace_if(&s(&k), &s("old"), &s("new")).await.unwrap());
    assert_eq!(c.cache(1, CACHE).get(&s(&k)).await.unwrap(), Some(s("new")));

    let (c, k) = primary_dies_after_writing(Some("old")).await;
    assert!(c.cache(2, CACHE).remove_if(&s(&k), &s("old")).await.unwrap());
    assert_eq!(c.cache(1, CACHE).get(&s(&k)).await.unwrap(), None);
}

/// An unconditional `replace` cannot know what the entry held before its first attempt: Java lets it answer the value
/// it wrote (`ValueMatcher`'s class comment).
#[tokio::test(flavor = "multi_thread")]
async fn a_replace_that_reached_the_primary_that_died_answers_the_value_it_wrote() {
    let (c, k) = primary_dies_after_writing(Some("old")).await;
    assert_eq!(c.cache(2, CACHE).replace(&s(&k), &s("new")).await.unwrap(), Some(s("new")));
    assert_eq!(c.cache(1, CACHE).get(&s(&k)).await.unwrap(), Some(s("new")));
}

/// A retried write as a 15.0.19 originator sends it: `BaseStateTransferInterceptor` sets `COMMAND_RETRY` and leaves the
/// matcher alone, and the primary owner takes the matcher for a retry (`TriangleDistributionInterceptor.
/// remotePrimaryOwnerWrite`). The first attempt reached the backup, which is the primary owner now.
#[tokio::test(flavor = "multi_thread")]
async fn a_java_originators_retry_is_matched_as_a_retry() {
    let c = cluster().await;
    let (primary, backup) = (c.cache(0, CACHE).engine().clone(), c.cache(1, CACHE).engine().clone());
    let send = async |command: WriteCommand| {
        let request = CacheRpcCommand::single(CACHE, command).to_bytes();
        let answer = primary.handle_rpc_from(Some(&c.address(2)), &request).await.unwrap().expect("a response");
        ObjectInput::new(&answer).read_response().unwrap()
    };
    let invocation_id = || CommandInvocationId::generate(c.address(2));
    let topology_id = primary.topology_id().unwrap();
    let yes = Response::Successful(Some(Box::new(ResponseValue::Boolean(true))));

    // `remove(k, v)`: this primary applied it as a backup, the other owner did not
    let key = s(&key_owned_by(&c, 0, 1, 0));
    let segment = primary.segment_of(&key).unwrap();
    c.cache(0, CACHE).put(&key, &s("v")).await.unwrap();
    primary.container.remove(&key);
    let remove = Remove {
        key: key.clone(),
        value: s("v"),
        return_entry: false,
        segment,
        metadata: None,
        flags: flags::COMMAND_RETRY,
        value_matcher: ValueMatcher::MatchExpected,
        invocation_id: invocation_id(),
        topology_id,
        internal_metadata: None,
    };
    assert_eq!(send(WriteCommand::Remove(remove)).await, yes);
    eventually("the backup drops the entry", || backup.local_get(&key).is_none()).await;

    // `putIfAbsent(k, v)`: what it finds is its own value
    let key = s(&key_owned_by(&c, 0, 1, 1));
    c.cache(0, CACHE).put(&key, &s("new")).await.unwrap();
    backup.container.remove(&key);
    let put = PutKeyValue {
        key: key.clone(),
        value: s("new"),
        segment: primary.segment_of(&key).unwrap(),
        metadata: None,
        value_matcher: ValueMatcher::MatchExpected,
        invocation_id: invocation_id(),
        flags: flags::COMMAND_RETRY,
        put_if_absent: true,
        return_entry: false,
        topology_id,
        internal_metadata: None,
    };
    assert_eq!(send(WriteCommand::Put(put)).await, Response::Successful(None));
    eventually("the backup gets the entry", || backup.local_get(&key) == Some(s("new"))).await;
}
