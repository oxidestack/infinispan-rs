//! `BaseDistFunctionalTest`'s helpers over the in-memory cluster.

use std::collections::BTreeSet;
use std::time::Duration;

use infinispan::cache::testing::ReplCluster;
use infinispan::commands::object::CacheObject;

pub const CACHE: &str = "dist";

pub fn s(v: &str) -> CacheObject {
    CacheObject::string(v)
}

/// The write owners of `key` as node `node` sees them, as node indices.
pub fn owners(c: &ReplCluster, node: usize, key: &CacheObject) -> BTreeSet<usize> {
    let (_, owners) = c.cache(node, CACHE).engine().owners_of(key).unwrap();
    owners.iter().map(|a| c.index_of(a)).collect()
}

/// `getFirstNonOwner`.
#[allow(dead_code)]
pub fn non_owner(c: &ReplCluster, nodes: usize, key: &str) -> usize {
    let owners = owners(c, 0, &s(key));
    (0..nodes).find(|i| !owners.contains(i)).expect("a non-owner")
}

/// Every owner holds `value`, no other node holds the key, and every node reads it. The write returned, so the owners
/// have applied it.
#[allow(dead_code)]
pub async fn assert_on_all_caches_and_ownership(c: &ReplCluster, nodes: usize, key: &str, value: &str) {
    let owners = owners(c, 0, &s(key));
    for i in 0..nodes {
        let cache = c.cache(i, CACHE);
        let held = cache.engine().local_get(&s(key));
        assert_eq!(held, owners.contains(&i).then(|| s(value)), "node {i}, owners {owners:?}, key {key}");
        assert_eq!(cache.get(&s(key)).await.unwrap(), Some(s(value)), "node {i} reads {key}");
    }
}

#[allow(dead_code)]
pub async fn assert_removed_on_all_caches(c: &ReplCluster, nodes: usize, key: &str) {
    for i in 0..nodes {
        let cache = c.cache(i, CACHE);
        assert_eq!(cache.engine().local_get(&s(key)), None, "node {i} key {key}");
        assert_eq!(cache.get(&s(key)).await.unwrap(), None, "node {i} reads {key}");
    }
}

/// Waits until `done` holds.
#[allow(dead_code)]
pub async fn eventually(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(tokio::time::Instant::now() < deadline, "{what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}
