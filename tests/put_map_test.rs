//! `distribution/PutMapReturnValueTest`, `commands/PutMapCommandTest` and `commands/PutMapCommandNonTxTest`: `putAll`
//! and `getAndPutAll` on a clustered cache, in the in-memory cluster, which marshals every command and answer.

use infinispan::cache::testing::ReplCluster;
use infinispan::commands::object::CacheObject;
use infinispan::commands::write::flags;

mod common_dist_cache;
use common_dist_cache::*;

/// A key whose primary owner is node `primary`, not one of `taken`.
fn magic_key(c: &ReplCluster, primary: usize, taken: &[CacheObject]) -> CacheObject {
    let address = c.address(primary);
    (0..).map(|i| s(&format!("key{i}"))).find(|k| !taken.contains(k) && c.cache(0, CACHE).engine().owners_of(k).unwrap().0 == address).unwrap()
}

fn sorted(mut entries: Vec<(CacheObject, CacheObject)>) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = entries.drain(..).map(|(k, v)| (k.as_str().unwrap().into(), v.as_str().unwrap().into())).collect();
    out.sort();
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn test_get_and_put_all() {
    for distributed in [true, false] {
        let c = ReplCluster::start_with(2, &[CACHE], move |c| if distributed { c.distributed(2) } else { c }).await;
        let (c1, c2) = (c.cache(0, CACHE), c.cache(1, CACHE));
        let mut keys = Vec::new();
        for primary in [0, 0, 1, 1] {
            let key = magic_key(&c, primary, &keys);
            keys.push(key);
        }
        let map = |n: usize| -> Vec<(CacheObject, CacheObject)> { keys.iter().enumerate().map(|(i, k)| (k.clone(), s(&format!("v{}-{n}", i + 1)))).collect() };

        c1.put(&keys[0], &s("v1-0")).await.unwrap();
        c2.put(&keys[2], &s("v3-0")).await.unwrap();

        let result = c1.get_and_put_all(&map(1)).await.unwrap();
        assert_eq!(sorted(result), sorted(vec![(keys[0].clone(), s("v1-0")), (keys[2].clone(), s("v3-0"))]), "distributed {distributed}");

        let result = c1.get_and_put_all(&map(2)).await.unwrap();
        assert_eq!(sorted(result), sorted(map(1)), "distributed {distributed}");

        for (key, value) in map(2) {
            assert_eq!(c1.get(&key).await.unwrap(), Some(value));
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_put_on_non_owner() {
    let c = ReplCluster::start_with(4, &[CACHE], |c| c.distributed(1)).await;
    let key = magic_key(&c, 0, &[]);
    c.cache(3, CACHE).with_flags(flags::SKIP_CACHE_LOAD).put(&key, &s("value")).await.unwrap();
    assert!(c.cache(0, CACHE).engine().local_get(&key).is_some());
    for node in 1..4 {
        assert_eq!(c.cache(node, CACHE).engine().local_get(&key), None, "node {node}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_put_map_command() {
    let c = ReplCluster::start_with(4, &[CACHE], |c| c.distributed(1)).await;
    let map: Vec<(CacheObject, CacheObject)> = (0..10).map(|i| (s(&format!("key{i}")), s(&format!("value{i}")))).collect();
    for (key, _) in &map {
        for node in 0..4 {
            assert_eq!(c.cache(node, CACHE).get(key).await.unwrap(), None);
        }
    }
    c.cache(0, CACHE).put_all(&map).await.unwrap();
    for (key, value) in &map {
        for node in 0..4 {
            assert_eq!(c.cache(node, CACHE).get(key).await.unwrap(), Some(value.clone()), "node {node}");
        }
    }
}

/// `PutMapCommandNonTxTest`: a `DIST_SYNC` cache with three owners on three nodes; one entry written from node
/// `origin`, the primary owner of its key or a backup, is held by every node. `spawned` is the asynchronous form: the
/// write is a task of its own, as `putAllAsync`'s future.
async fn put_map_command_non_tx(origin: usize, spawned: bool) {
    let c = ReplCluster::start_with(3, &[CACHE], |c| c.distributed(3)).await;
    let key = magic_key(&c, 0, &[]);
    let (cache, map) = (c.cache(origin, CACHE), vec![(key.clone(), s("value"))]);
    if spawned {
        tokio::spawn(async move { cache.put_all(&map).await }).await.unwrap().unwrap();
    } else {
        cache.put_all(&map).await.unwrap();
    }
    for node in 0..3 {
        assert_eq!(c.cache(node, CACHE).engine().local_get(&key), Some(s("value")), "node {node}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_put_map_command_sync_on_primary_owner() {
    put_map_command_non_tx(0, false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_put_map_command_async_on_primary_owner() {
    put_map_command_non_tx(0, true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_put_map_command_sync_on_backup_owner() {
    put_map_command_non_tx(1, false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_put_map_command_async_on_backup_owner() {
    put_map_command_non_tx(1, true).await;
}
