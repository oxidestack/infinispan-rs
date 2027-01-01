//! `distribution/DistSyncFuncTest` (the methods without L1): a `DIST_SYNC` cache with two owners on four nodes of the
//! in-memory cluster, which marshals every command and ack. Functions are registered ones of the application's schema,
//! where upstream passes lambdas.

use std::collections::BTreeSet;
use std::sync::Arc;

use infinispan::cache::testing::ReplCluster;
use infinispan::commands::object::{CacheObject, UserValue};
use infinispan::marshall::schema::{BiFunction, Schema};
use infinispan::protostream::{self, Message, TagReader, TagWriter, TypeRef};

mod common_dist_cache;
use common_dist_cache::*;

/// A function that appends its suffix; an empty suffix removes the entry, `!` throws.
struct Append(String);

impl Message for Append {
    const TYPE: TypeRef<'static> = TypeRef::Id(100_003);

    fn encode(&self, w: &mut TagWriter) -> protostream::Result<()> {
        w.write_string(1, &self.0);
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> protostream::Result<Self> {
        let mut suffix = String::new();
        loop {
            match r.read_tag()? {
                0 => return Ok(Append(suffix)),
                10 => suffix = r.read_string()?.into_owned(),
                tag => _ = r.skip_field(tag)?,
            }
        }
    }
}

impl BiFunction for Append {
    fn apply(&self, _key: &CacheObject, value: Option<&CacheObject>) -> infinispan::marshall::Result<Option<CacheObject>> {
        match self.0.as_str() {
            "" => Ok(None),
            "!" => Err(infinispan::marshall::Error::Malformed("hi there".into())),
            suffix => Ok(Some(s(&format!("{}{suffix}", value.and_then(CacheObject::as_str).unwrap_or_default())))),
        }
    }
}

fn append(suffix: &str) -> UserValue {
    UserValue::of(&Append(suffix.into())).unwrap()
}

async fn cluster() -> ReplCluster {
    let mut schema = Schema::default();
    schema.bi_function::<Append>().unwrap();
    let schema = Arc::new(schema);
    ReplCluster::start_with(4, &[CACHE], move |c| c.distributed(2).with_schema(schema.clone())).await
}

/// `initAndTest`: `k1` = `value`, written on the first node.
async fn init_and_test() -> ReplCluster {
    let c = cluster().await;
    c.cache(0, CACHE).put(&s("k1"), &s("value")).await.unwrap();
    assert_on_all_caches_and_ownership(&c, 4, "k1", "value").await;
    c
}

#[tokio::test(flavor = "multi_thread")]
async fn test_location_consensus() {
    let c = cluster().await;
    for i in 0..100u32 {
        let key = s(&format!("{:x}", i.wrapping_mul(0x9e37_79b9)));
        let owners: BTreeSet<usize> = owners(&c, 0, &key);
        assert_eq!(owners.len(), 2);
        for node in 1..4 {
            assert_eq!(self::owners(&c, node, &key), owners, "node {node}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_basic_distribution() {
    let c = cluster().await;
    for i in 0..4 {
        assert_eq!(c.cache(i, CACHE).size(), 0);
    }
    let owner = *owners(&c, 0, &s("k1")).first().unwrap();
    c.cache(owner, CACHE).put(&s("k1"), &s("value")).await.unwrap();
    assert_on_all_caches_and_ownership(&c, 4, "k1", "value").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_put_from_non_owner() {
    let c = init_and_test().await;
    let previous = c.cache(non_owner(&c, 4, "k1"), CACHE).put(&s("k1"), &s("value2")).await.unwrap();
    assert_eq!(previous, Some(s("value")));
    assert_on_all_caches_and_ownership(&c, 4, "k1", "value2").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_put_if_absent_from_non_owner() {
    let c = init_and_test().await;
    let node = non_owner(&c, 4, "k1");
    assert_eq!(c.cache(node, CACHE).put_if_absent(&s("k1"), &s("value2")).await.unwrap(), Some(s("value")));
    assert_on_all_caches_and_ownership(&c, 4, "k1", "value").await;

    c.cache(0, CACHE).clear().await.unwrap();
    assert_eq!(c.cache(node, CACHE).put_if_absent(&s("k1"), &s("value2")).await.unwrap(), None);
    assert_on_all_caches_and_ownership(&c, 4, "k1", "value2").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_remove_from_non_owner() {
    let c = init_and_test().await;
    assert_eq!(c.cache(non_owner(&c, 4, "k1"), CACHE).remove(&s("k1")).await.unwrap(), Some(s("value")));
    assert_removed_on_all_caches(&c, 4, "k1").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_conditional_remove_from_non_owner() {
    let c = init_and_test().await;
    let node = non_owner(&c, 4, "k1");
    assert!(!c.cache(node, CACHE).remove_if(&s("k1"), &s("value2")).await.unwrap(), "should not have removed entry");
    assert_on_all_caches_and_ownership(&c, 4, "k1", "value").await;
    assert_eq!(c.cache(1, CACHE).get(&s("k1")).await.unwrap(), Some(s("value")));

    assert!(c.cache(node, CACHE).remove_if(&s("k1"), &s("value")).await.unwrap(), "should have removed entry");
    assert_eq!(c.cache(1, CACHE).get(&s("k1")).await.unwrap(), None);
    assert_removed_on_all_caches(&c, 4, "k1").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_replace_from_non_owner() {
    let c = init_and_test().await;
    let node = non_owner(&c, 4, "k1");
    assert_eq!(c.cache(node, CACHE).replace(&s("k1"), &s("value2")).await.unwrap(), Some(s("value")));
    assert_on_all_caches_and_ownership(&c, 4, "k1", "value2").await;

    c.cache(0, CACHE).clear().await.unwrap();
    assert_eq!(c.cache(node, CACHE).replace(&s("k1"), &s("value2")).await.unwrap(), None);
    assert_removed_on_all_caches(&c, 4, "k1").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_conditional_replace_from_non_owner() {
    let c = init_and_test().await;
    let node = non_owner(&c, 4, "k1");
    assert!(!c.cache(node, CACHE).replace_if(&s("k1"), &s("valueX"), &s("value2")).await.unwrap(), "should not have replaced");
    assert_on_all_caches_and_ownership(&c, 4, "k1", "value").await;

    assert!(c.cache(node, CACHE).replace_if(&s("k1"), &s("value"), &s("value2")).await.unwrap(), "should have replaced");
    assert_on_all_caches_and_ownership(&c, 4, "k1", "value2").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_clear() {
    let c = cluster().await;
    for i in 0..10 {
        let key = format!("k{i}");
        let owner = *owners(&c, 0, &s(&key)).first().unwrap();
        c.cache(owner, CACHE).put(&s(&key), &s(&format!("value{i}"))).await.unwrap();
        assert_on_all_caches_and_ownership(&c, 4, &key, &format!("value{i}")).await;
    }
    for i in 0..4 {
        assert!(c.cache(i, CACHE).size() > 0, "node {i}");
    }
    c.cache(0, CACHE).clear().await.unwrap();
    for i in 0..4 {
        assert_eq!(c.cache(i, CACHE).size(), 0, "node {i}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_key_value_entry_collections() {
    let c = cluster().await;
    for (node, (key, value)) in [("1", "one"), ("2", "two"), ("3", "three"), ("4", "four")].into_iter().enumerate() {
        c.cache(node, CACHE).put(&s(key), &s(value)).await.unwrap();
    }
    for node in 0..4 {
        let engine = c.cache(node, CACHE).engine().clone();
        let mine: BTreeSet<String> = ["1", "2", "3", "4"].into_iter().filter(|k| owners(&c, node, &s(k)).contains(&node)).map(str::to_owned).collect();
        let held: BTreeSet<String> = engine.keys().iter().map(|k| k.as_str().unwrap().to_owned()).collect();
        assert_eq!(held, mine, "node {node}");
        assert_eq!(engine.entries().len(), mine.len(), "node {node}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_compute_from_non_owner() {
    let c = init_and_test().await;
    let node = non_owner(&c, 4, "k1");
    assert_eq!(c.cache(node, CACHE).compute(&s("k1"), append("+")).await.unwrap(), Some(s("value+")));
    assert_on_all_caches_and_ownership(&c, 4, "k1", "value+").await;

    assert_eq!(c.cache(node, CACHE).compute(&s("k1"), append("")).await.unwrap(), None);
    assert_removed_on_all_caches(&c, 4, "k1").await;

    let node = non_owner(&c, 4, "notThere");
    assert_eq!(c.cache(node, CACHE).compute(&s("notThere"), append("add")).await.unwrap(), Some(s("add")));
    assert_on_all_caches_and_ownership(&c, 4, "notThere", "add").await;

    assert!(c.cache(node, CACHE).compute(&s("notThere"), append("!")).await.is_err());
    assert_on_all_caches_and_ownership(&c, 4, "notThere", "add").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_compute_if_present_from_non_owner() {
    let c = init_and_test().await;
    let node = non_owner(&c, 4, "k1");
    assert_eq!(c.cache(node, CACHE).compute_if_present(&s("k1"), append("+")).await.unwrap(), Some(s("value+")));
    assert_on_all_caches_and_ownership(&c, 4, "k1", "value+").await;

    assert!(c.cache(node, CACHE).compute_if_present(&s("k1"), append("!")).await.is_err());

    assert_eq!(c.cache(node, CACHE).compute_if_present(&s("k1"), append("")).await.unwrap(), None);
    assert_removed_on_all_caches(&c, 4, "k1").await;

    let node = non_owner(&c, 4, "notThere");
    assert_eq!(c.cache(node, CACHE).compute_if_present(&s("notThere"), append("add")).await.unwrap(), None);
    assert_removed_on_all_caches(&c, 4, "notThere").await;
}
