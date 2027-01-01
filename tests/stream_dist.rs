//! Streams over a `DIST_SYNC` cache on the in-memory cluster, after `stream/{DistributedStreamTest,
//! DistributedStreamIteratorTest,DistributedStreamRehashTest}`: every entry exactly once from any member, filtered and
//! mapped, local only, and while members join and leave.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use infinispan::cache::stream::{CacheStream, StreamIterator};
use infinispan::cache::testing::{Intercepted, ReplCluster, RpcInterceptor};
use infinispan::ch::address::Address;
use infinispan::commands::rpc::{CacheRpcCommand, CacheRpcPayload};
use infinispan::topology::support::BoxFuture;
use infinispan::topology::transport::RemoteError;
use infinispan::cache::write_pipeline::CacheConfig;
use infinispan::commands::object::{CacheObject, UserValue};
use infinispan::commands::stream::{StreamCommand, StreamItem};
use infinispan::commands::write::flags;
use infinispan::marshall::Result;
use infinispan::marshall::schema::{EntryFunction, EntryPredicate, Predicate, Schema};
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

fn configure(owners: i32) -> impl Fn(CacheConfig) -> CacheConfig {
    move |c| {
        let mut schema = Schema::default();
        schema.entry_predicate::<ValuePrefix>().unwrap();
        schema.entry_function::<KeyOf>().unwrap();
        schema.predicate::<EndsWith>().unwrap();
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

/// The real transport answers a request to a member that has gone with an error of its own, not with a suspicion.
struct Unreachable(Address);

impl RpcInterceptor for Unreachable {
    fn intercept(&self, _from: &Address, to: &Address, _command: &CacheRpcCommand) -> BoxFuture<'static, Intercepted> {
        let gone = *to == self.0;
        Box::pin(async move {
            if gone { Intercepted::Fail(RemoteError::Other("connect timed out".into())) } else { Intercepted::Deliver }
        })
    }
}

/// A member has died and the others do not know yet: what is sent to it fails, and the view follows.
#[tokio::test(flavor = "multi_thread")]
async fn a_member_that_cannot_be_reached_is_asked_again_after_the_view_without_it() {
    let c = Arc::new(ReplCluster::start_with(3, &[CACHE], configure(2)).await);
    fill(&c, 200).await;
    let mut iterators: Vec<_> = (0..2).map(|n| (c.cache(n, CACHE).entry_stream().distributed_batch_size(1).iterator(), BTreeMap::new())).collect();
    for (i, seen) in &mut iterators {
        let item = i.next().await.unwrap().unwrap();
        *seen.entry(key_of(&item)).or_default() += 1;
    }
    c.set_interceptor(Some(Arc::new(Unreachable(c.address(2)))));
    let reading: Vec<_> = iterators
        .into_iter()
        .map(|(i, mut seen)| {
            tokio::spawn(async move {
                drain(i, &mut seen).await;
                seen
            })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(100)).await;
    c.kill_node(2);
    for task in reading {
        each_once(&task.await.unwrap(), 0..200);
    }
    assert_eq!(c.cache(0, CACHE).entry_stream().count().await.unwrap(), 200);
}
