//! Streams over a `DIST_SYNC` cache on the in-memory cluster, after `stream/{DistributedStreamTest,
//! DistributedStreamIteratorTest,DistributedStreamRehashTest}`: every entry exactly once from any member, filtered and
//! mapped, local only, and while members join and leave.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use infinispan::cache::encoder_cache::Cache;
use infinispan::cache::stream::{CacheStream, StreamIterator};
use infinispan::cache::time_service::ControlledTimeService;
use infinispan::commands::metadata::{Expiry, Metadata};
use infinispan::cache::testing::{Intercepted, ReplCluster, RpcInterceptor};
use infinispan::ch::address::Address;
use infinispan::commands::rpc::{CacheRpcCommand, CacheRpcPayload};
use infinispan::topology::support::BoxFuture;
use infinispan::cache::write_pipeline::CacheConfig;
use infinispan::commands::object::{CacheObject, UserValue};
use infinispan::commands::stream::{StreamCommand, StreamItem};
use infinispan::commands::write::flags;
use infinispan::marshall::Result;
use infinispan::marshall::schema::{BiFunction, CacheConsumer, EntryFunction, EntryPredicate, FlatMapper, Predicate, Schema};
use infinispan::protostream::{self, Message, TagReader, TagWriter, TypeRef};

mod common_dist_cache;
use common_dist_cache::*;

/// A message holding one string in field 1.
macro_rules! one_string_message {
    ($name:ident, $id:literal) => {
        struct $name(String);

        impl Message for $name {
            const TYPE: TypeRef<'static> = TypeRef::Id($id);

            fn encode(&self, w: &mut TagWriter) -> protostream::Result<()> {
                w.write_string(1, &self.0);
                Ok(())
            }

            fn decode(r: &mut TagReader<'_>) -> protostream::Result<Self> {
                let mut value = String::new();
                loop {
                    match r.read_tag()? {
                        0 => return Ok($name(value)),
                        10 => value = r.read_string()?.into_owned(),
                        tag => _ = r.skip_field(tag)?,
                    }
                }
            }
        }
    };
}

one_string_message!(ValuePrefix, 100100);
one_string_message!(KeyOf, 100101);
one_string_message!(EndsWith, 100102);

impl EntryPredicate for ValuePrefix {
    fn test_entry(&self, _key: &CacheObject, value: &CacheObject) -> Result<bool> {
        Ok(value.as_str().is_some_and(|v| v.starts_with(&self.0)))
    }
}

impl EntryFunction for KeyOf {
    fn apply_entry(&self, key: &CacheObject, _value: &CacheObject) -> Result<CacheObject> {
        Ok(key.clone())
    }
}

impl Predicate for EndsWith {
    fn test(&self, value: &CacheObject) -> Result<bool> {
        Ok(value.as_str().is_some_and(|v| v.ends_with(&self.0)))
    }
}

// `RemoveKeyConsumer`: removes the key it is given. The text names the test that counts its runs.
one_string_message!(RemoveKey, 100103);

/// How often the [`RemoveKey`] of the test that counts them ran, over every member of the cluster.
static REMOVED: AtomicUsize = AtomicUsize::new(0);
/// The keys the [`RemoveKey`] named `recorded` was given.
static REACHED: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());

impl CacheConsumer for RemoveKey {
    fn accept<'a>(&'a self, cache: &'a Cache, item: &'a StreamItem) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if self.0 == "counted" {
                REMOVED.fetch_add(1, Ordering::SeqCst);
            }
            let StreamItem::Object(key) = item else { panic!("a key") };
            if self.0 == "recorded" {
                REACHED.lock().unwrap().insert(key_of(item));
            }
            let silently = flags::ZERO_LOCK_ACQUISITION_TIMEOUT | flags::FAIL_SILENTLY | flags::IGNORE_RETURN_VALUES;
            cache.with_flags(silently).remove(key).await.expect("removed");
            Ok(())
        })
    }
}

/// `ValueIdentityBiFunction`.
struct Keep;

one_string_message!(Relifespan, 100105);

impl Message for Keep {
    const TYPE: TypeRef<'static> = TypeRef::Id(100104);

    fn encode(&self, _w: &mut TagWriter) -> protostream::Result<()> {
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> protostream::Result<Self> {
        loop {
            match r.read_tag()? {
                0 => return Ok(Keep),
                tag => _ = r.skip_field(tag)?,
            }
        }
    }
}

impl BiFunction for Keep {
    fn apply(&self, _key: &CacheObject, value: Option<&CacheObject>) -> Result<Option<CacheObject>> {
        Ok(value.cloned())
    }
}

/// A `flatMap`: each character of a result.
struct Letters;
/// `GroupAndCountCollectorSupplier`.
struct GroupAndCount;

macro_rules! empty_message {
    ($name:ident, $id:literal) => {
        impl Message for $name {
            const TYPE: TypeRef<'static> = TypeRef::Id($id);

            fn encode(&self, _w: &mut TagWriter) -> protostream::Result<()> {
                Ok(())
            }

            fn decode(r: &mut TagReader<'_>) -> protostream::Result<Self> {
                loop {
                    match r.read_tag()? {
                        0 => return Ok($name),
                        tag => _ = r.skip_field(tag)?,
                    }
                }
            }
        }
    };
}

empty_message!(Letters, 100106);
empty_message!(GroupAndCount, 100107);

impl FlatMapper for Letters {
    fn apply(&self, value: &CacheObject) -> Result<Vec<CacheObject>> {
        Ok(value.as_str().unwrap().chars().map(|c| s(&c.to_string())).collect())
    }
}

/// `LoginFailuresLifespanUpdate`: gives the entry it is given the lifespan it names, in milliseconds.
impl CacheConsumer for Relifespan {
    fn accept<'a>(&'a self, cache: &'a Cache, item: &'a StreamItem) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let StreamItem::Entry(e) = item else { panic!("an entry") };
            let lifespan = self.0.parse().unwrap();
            let metadata = Metadata { expiry: Expiry::Expirable { lifespan, max_idle: -1 }, version: None };
            cache.compute_if_present_with_metadata(&e.key, of(Keep), metadata).await.expect("written");
            Ok(())
        })
    }
}

fn configure(owners: i32) -> impl Fn(CacheConfig) -> CacheConfig {
    move |c| {
        let mut schema = Schema::default();
        schema.entry_predicate::<ValuePrefix>().unwrap();
        schema.entry_function::<KeyOf>().unwrap();
        schema.predicate::<EndsWith>().unwrap();
        schema.cache_consumer::<RemoveKey>().unwrap();
        schema.cache_consumer::<Relifespan>().unwrap();
        schema.bi_function::<Keep>().unwrap();
        schema.flat_mapper::<Letters>().unwrap();
        schema.group_and_count::<GroupAndCount>().unwrap();
        c.distributed(owners).with_schema(Arc::new(schema))
    }
}

fn of<M: Message>(m: M) -> UserValue {
    UserValue::of(&m).unwrap()
}

/// `k<i>` with the value `v<i>`.
async fn fill(c: &ReplCluster, n: usize) {
    let entries: Vec<_> = (0..n).map(|i| (s(&format!("k{i}")), s(&format!("v{i}")))).collect();
    c.cache(0, CACHE).put_all(&entries).await.unwrap();
}

fn key_of(item: &StreamItem) -> String {
    match item {
        StreamItem::Entry(e) => e.key.as_str().unwrap().to_string(),
        StreamItem::Object(o) => o.as_str().unwrap().to_string(),
    }
}

/// How often the iterator gave each key.
async fn drain(mut i: StreamIterator, seen: &mut BTreeMap<String, usize>) {
    while let Some(item) = i.next().await.unwrap() {
        *seen.entry(key_of(&item)).or_default() += 1;
    }
}

fn each_once(seen: &BTreeMap<String, usize>, keys: impl IntoIterator<Item = usize>) {
    let want: BTreeMap<String, usize> = keys.into_iter().map(|i| (format!("k{i}"), 1)).collect();
    let twice: Vec<_> = seen.iter().filter(|(_, n)| **n != 1).collect();
    let missing: BTreeSet<_> = want.keys().filter(|k| !seen.contains_key(*k)).collect();
    assert!(twice.is_empty() && missing.is_empty(), "twice {twice:?}, missing {missing:?}");
    assert_eq!(seen, &want);
}

async fn all(stream: &CacheStream) -> BTreeMap<String, usize> {
    let mut seen = BTreeMap::new();
    drain(stream.iterator(), &mut seen).await;
    seen
}

#[tokio::test(flavor = "multi_thread")]
async fn every_member_iterates_and_counts_every_entry_once() {
    for owners in [1, 2] {
        let c = ReplCluster::start_with(3, &[CACHE], configure(owners)).await;
        fill(&c, 200).await;
        for node in 0..3 {
            let stream = c.cache(node, CACHE).entry_stream().distributed_batch_size(7);
            assert_eq!(stream.count().await.unwrap(), 200, "node {node}, owners {owners}");
            each_once(&all(&stream).await, 0..200);
            // v1, v10..v19, v100..v199
            let filtered = stream.clone().filter(of(ValuePrefix("v1".into())));
            let want = (0..200).filter(|i| format!("v{i}").starts_with("v1"));
            assert_eq!(filtered.count().await.unwrap(), 111, "node {node}");
            each_once(&all(&filtered).await, want.clone());
            let keys = filtered.clone().map(of(KeyOf(String::new())));
            assert_eq!(keys.count().await.unwrap(), 111, "node {node}");
            each_once(&all(&keys).await, want.clone());
            let ending = keys.clone().filter(of(EndsWith("7".into())));
            assert_eq!(ending.count().await.unwrap(), 11, "node {node}");
            each_once(&all(&ending).await, want.filter(|i| i % 10 == 7));
        }
        for node in 0..3 {
            assert_eq!(c.cache(node, CACHE).engine().open_publishers(), 0, "node {node}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_local_stream_gives_what_the_member_holds() {
    let c = ReplCluster::start_with(3, &[CACHE], configure(2)).await;
    fill(&c, 100).await;
    let mut held = 0;
    for node in 0..3 {
        let cache = c.cache(node, CACHE);
        let local = cache.with_flags(flags::CACHE_MODE_LOCAL).entry_stream();
        let seen = all(&local).await;
        assert!(seen.keys().all(|k| cache.engine().local_get(&s(k)).is_some()), "node {node}");
        assert_eq!(seen.len(), cache.size(), "node {node}");
        assert_eq!(local.count().await.unwrap() as usize, cache.size(), "node {node}");
        held += seen.len();
    }
    assert_eq!(held, 200, "two owners of each entry");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_iterator_closes_what_it_holds_open() {
    let c = ReplCluster::start_with(2, &[CACHE], configure(1)).await;
    fill(&c, 100).await;
    let mut i = c.cache(0, CACHE).entry_stream().distributed_batch_size(1).iterator();
    i.next().await.unwrap().unwrap();
    let open = || (0..2).map(|n| c.cache(n, CACHE).engine().open_publishers()).sum::<usize>();
    assert_eq!(open(), 1);
    drop(i);
    eventually("the iteration is closed", || open() == 0).await;
}

/// `PublisherHandler`'s view listener: nobody will ask for the rest of an iteration whose originator left.
#[tokio::test(flavor = "multi_thread")]
async fn an_iteration_whose_originator_left_is_dropped() {
    let c = ReplCluster::start_with(3, &[CACHE], configure(1)).await;
    fill(&c, 100).await;
    let mut i = c.cache(2, CACHE).entry_stream().distributed_batch_size(1).iterator();
    i.next().await.unwrap().unwrap();
    let open = || (0..2).map(|n| c.cache(n, CACHE).engine().open_publishers()).sum::<usize>();
    assert_eq!(open(), 1);
    c.kill_node(2);
    eventually("the iteration is dropped", || open() == 0).await;
}

/// `DistributedStreamRehashTest`: a member joins and one leaves while two members iterate and count. The iterations
/// are half way when the members change, and read on while segments move.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_entry_once_through_a_join_and_a_leave() {
    const N: usize = 400;
    let c = Arc::new(ReplCluster::start_with(3, &[CACHE], configure(2)).await);
    fill(&c, N).await;
    let streams = [
        c.cache(0, CACHE).entry_stream().distributed_batch_size(3),
        c.cache(1, CACHE).entry_stream().distributed_batch_size(3).map(of(KeyOf(String::new()))),
    ];
    let mut iterators = Vec::new();
    for stream in &streams {
        let mut i = stream.iterator();
        let mut seen = BTreeMap::new();
        for _ in 0..N / 4 {
            let item = i.next().await.unwrap().expect("more entries");
            *seen.entry(key_of(&item)).or_default() += 1;
        }
        iterators.push((i, seen));
    }
    let counting = {
        let stream = streams[0].clone();
        tokio::spawn(async move {
            for round in 0..20 {
                assert_eq!(stream.count().await.unwrap() as usize, N, "count {round}");
            }
        })
    };
    let changing = {
        let c = c.clone();
        tokio::spawn(async move {
            let joiner = c.add_node_and_join(&[CACHE], configure(2)).await;
            c.nodes.wait_for_no_rebalance(&[0, 1, 2, joiner], CACHE, Duration::from_secs(30)).await.unwrap();
            c.stop_cache(2, CACHE).await;
            c.nodes.wait_for_no_rebalance(&[0, 1, joiner], CACHE, Duration::from_secs(30)).await.unwrap();
        })
    };
    let reading: Vec<_> = iterators
        .into_iter()
        .map(|(mut i, mut seen)| {
            tokio::spawn(async move {
                // some of the iteration runs while the members change, the rest after
                while let Some(item) = i.next().await.unwrap() {
                    *seen.entry(key_of(&item)).or_default() += 1;
                    if seen.len().is_multiple_of(5) {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                }
                seen
            })
        })
        .collect();
    for task in reading {
        each_once(&task.await.unwrap(), 0..N);
    }
    changing.await.unwrap();
    counting.await.unwrap();
}

/// Holds every request for a next batch.
struct NoNextBatch;

impl RpcInterceptor for NoNextBatch {
    fn intercept(&self, _from: &Address, _to: &Address, command: &CacheRpcCommand) -> BoxFuture<'static, Intercepted> {
        let hold = matches!(command.payload, CacheRpcPayload::Stream(StreamCommand::Next { .. }));
        Box::pin(async move {
            if hold {
                std::future::pending::<()>().await;
            }
            Intercepted::Deliver
        })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_next_dropped_while_it_waits_closes_the_iteration_it_asked() {
    let c = ReplCluster::start_with(2, &[CACHE], configure(1)).await;
    fill(&c, 100).await;
    c.set_interceptor(Some(Arc::new(NoNextBatch)));
    let mut i = c.cache(0, CACHE).entry_stream().distributed_batch_size(1).iterator();
    i.next().await.unwrap().unwrap();
    assert_eq!(c.cache(1, CACHE).engine().open_publishers(), 1);
    assert!(tokio::time::timeout(Duration::from_millis(100), i.next()).await.is_err(), "the next batch is held");
    eventually("the iteration is closed", || c.cache(1, CACHE).engine().open_publishers() == 0).await;
}

/// `forEach` with a cache: the consumer runs once for each result, on the member that holds it, and writes from there.
#[tokio::test(flavor = "multi_thread")]
async fn for_each_writes_to_the_cache_from_the_member_that_holds_the_result() {
    for owners in [1, 2] {
        let c = ReplCluster::start_with(3, &[CACHE], configure(owners)).await;
        let time = Arc::new(ControlledTimeService::new());
        for node in 0..3 {
            c.set_time_service(node, time.clone());
        }
        for origin in 0..3 {
            fill(&c, 100).await;
            let cache = c.cache(origin, CACHE);
            // `k1`, `k10`..`k19`
            let ones = cache.entry_stream().filter(of(ValuePrefix("v1".into())));
            REMOVED.store(0, Ordering::SeqCst);
            ones.clone().map(of(KeyOf("key".into()))).distributed_batch_size(3).for_each(of(RemoveKey("counted".into()))).await.unwrap();
            assert_eq!(REMOVED.load(Ordering::SeqCst), 11, "owners {owners}, origin {origin}");
            assert_eq!(cache.entry_stream().count().await.unwrap(), 89);
            assert_eq!(ones.count().await.unwrap(), 0);

            cache.entry_stream().filter(of(ValuePrefix("v2".into()))).for_each(of(Relifespan("60000".into()))).await.unwrap();
            assert_eq!(cache.entry_stream().count().await.unwrap(), 89);
            time.advance(60_001);
            assert_eq!(cache.entry_stream().filter(of(ValuePrefix("v2".into()))).count().await.unwrap(), 0, "`k2`, `k20`..`k29` expired");
            assert_eq!(cache.entry_stream().count().await.unwrap(), 78);
        }
    }
}

/// A `CACHE_MODE_LOCAL` `forEach` runs on what this member holds, and here.
#[tokio::test(flavor = "multi_thread")]
async fn a_local_for_each_consumes_what_the_member_holds() {
    let c = ReplCluster::start_with(2, &[CACHE], configure(1)).await;
    fill(&c, 100).await;
    let cache = c.cache(0, CACHE);
    let held = cache.size();
    let local = cache.with_flags(flags::CACHE_MODE_LOCAL);
    local.entry_stream().map(of(KeyOf("key".into()))).for_each(of(RemoveKey("uncounted".into()))).await.unwrap();
    assert_eq!(cache.size(), 0);
    assert_eq!(cache.entry_stream().count().await.unwrap() as usize, 100 - held);
}

/// `DistributedStreamRehashTest`'s shape for `forEach`: every entry is reached when members join and leave under it.
#[tokio::test(flavor = "multi_thread")]
async fn for_each_reaches_every_entry_through_a_join_and_a_leave() {
    let c = Arc::new(ReplCluster::start_with(3, &[CACHE], configure(2)).await);
    fill(&c, 300).await;
    let removing = {
        let cache = c.cache(0, CACHE);
        tokio::spawn(async move { cache.entry_stream().map(of(KeyOf("key".into()))).distributed_batch_size(1).for_each(of(RemoveKey("recorded".into()))).await })
    };
    c.add_node_and_join(&[CACHE], configure(2)).await;
    c.kill_node(2);
    removing.await.unwrap().unwrap();
    assert_eq!(*REACHED.lock().unwrap(), (0..300).map(|i| format!("k{i}")).collect());
    c.nodes.wait_for_no_rebalance(&[0, 1, 3], CACHE, Duration::from_secs(20)).await.unwrap();
    c.wait_for_engines(Duration::from_secs(20)).await;
    // and none comes back on a member that received state while they were removed
    eventually("no removed entry is held", || [0, 1, 3].iter().all(|n| c.cache(*n, CACHE).size() == 0)).await;
}

/// How often each letter of `k<i>` occurs.
fn letters(keys: std::ops::Range<usize>) -> BTreeMap<String, u64> {
    let mut want = BTreeMap::new();
    for c in keys.flat_map(|i| format!("k{i}").chars().collect::<Vec<_>>()) {
        *want.entry(c.to_string()).or_default() += 1;
    }
    want
}

async fn grouped(stream: &CacheStream) -> BTreeMap<String, u64> {
    let groups = stream.group_and_count(of(GroupAndCount)).await.unwrap();
    groups.into_iter().map(|(value, n)| (value.as_str().unwrap().to_string(), n)).collect()
}

/// The shape of the authenticated-client-sessions count of an application: `filter`, `map`, `flatMap`, then
/// `collect(CacheCollectors.collector(GroupAndCountCollectorSupplier))`.
#[tokio::test(flavor = "multi_thread")]
async fn every_member_collects_the_same_groups() {
    for owners in [1, 2] {
        let c = ReplCluster::start_with(3, &[CACHE], configure(owners)).await;
        fill(&c, 200).await;
        for node in 0..3 {
            let stream = c.cache(node, CACHE).entry_stream().map(of(KeyOf(String::new()))).flat_map(of(Letters));
            assert_eq!(grouped(&stream).await, letters(0..200), "node {node}, owners {owners}");
            assert_eq!(stream.count().await.unwrap(), letters(0..200).values().sum::<u64>());
        }
    }
}
