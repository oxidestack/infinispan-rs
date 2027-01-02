//! `distribution/rehash/RehashTestBase#testNonTransactional` as its five subclasses run it: a `DIST_SYNC` cache on four
//! nodes of the in-memory cluster holds one entry with each node as primary owner, members join or leave, and once the
//! rebalance is over every entry is on its owners alone and every node reads it.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use infinispan::cache::testing::ReplCluster;

mod common_dist_cache;
use common_dist_cache::*;

/// Four nodes, `owners` copies of each entry, and `init()`: one key per node, with it as primary, set to `v0`.
async fn cluster(owners: i32) -> (ReplCluster, Vec<String>) {
    let c = ReplCluster::start_with(4, &[CACHE], move |c| c.distributed(owners)).await;
    let keys: Vec<String> = (0..4)
        .map(|node| {
            let address = c.address(node);
            (0..).map(|i| format!("k{node}-{i}")).find(|k| c.cache(0, CACHE).engine().owners_of(&s(k)).unwrap().0 == address).unwrap()
        })
        .collect();
    for (node, key) in keys.iter().enumerate() {
        c.cache(node, CACHE).put(&s(key), &s("v0")).await.unwrap();
    }
    for key in &keys {
        assert_on_all_caches_and_ownership(&c, 4, key, "v0").await;
    }
    (c, keys)
}

/// `waitForRehashCompletion`.
async fn settled(c: &ReplCluster, nodes: &[usize]) {
    c.nodes.wait_for_no_rebalance(nodes, CACHE, Duration::from_secs(30)).await.unwrap();
    c.wait_for_engines(Duration::from_secs(30)).await;
}

/// `assertOnAllCachesAndOwnership` over the members `nodes`. A former owner drops its copy when it learns the
/// rebalance is over, so the ownership is awaited.
async fn check(c: &ReplCluster, nodes: &[usize], key: &str, value: &str) {
    let key = s(key);
    let owners = owners(c, nodes[0], &key);
    eventually("the entry is on its owners alone", || {
        nodes.iter().all(|n| c.cache(*n, CACHE).engine().local_get(&key) == owners.contains(n).then(|| s(value)))
    })
    .await;
    for &node in nodes {
        assert_eq!(c.cache(node, CACHE).get(&key).await.unwrap(), Some(s(value)), "node {node}");
    }
}

/// `SingleJoinTest` runs the stress form: every key is written from node 0 while the fifth member joins.
#[tokio::test(flavor = "multi_thread")]
async fn test_non_transactional_single_join() {
    let (c, keys) = cluster(2).await;
    let c = Arc::new(c);
    let stop = Arc::new(AtomicBool::new(false));
    let updaters: Vec<_> = keys
        .iter()
        .map(|key| {
            let (cache, key, stop) = (c.cache(0, CACHE), s(key), stop.clone());
            let written = Arc::new(AtomicUsize::new(0));
            let last = written.clone();
            let task = tokio::spawn(async move {
                let mut n = 0;
                while !stop.load(Ordering::SeqCst) {
                    n += 1;
                    cache.put(&key, &s(&format!("v{n}"))).await.unwrap();
                    written.store(n, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            });
            (task, last)
        })
        .collect();
    let joiner = c.add_node_and_join(&[CACHE], |cfg| cfg.distributed(2)).await;
    stop.store(true, Ordering::SeqCst);
    let mut values = Vec::new();
    for (task, last) in updaters {
        task.await.unwrap();
        values.push(format!("v{}", last.load(Ordering::SeqCst)));
    }
    let nodes = [0, 1, 2, 3, joiner];
    settled(&c, &nodes).await;
    for (key, value) in keys.iter().zip(&values) {
        check(&c, &nodes, key, value).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_non_transactional_single_leave() {
    let (c, keys) = cluster(2).await;
    c.kill_node(3);
    settled(&c, &[0, 1, 2]).await;
    for key in &keys {
        check(&c, &[0, 1, 2], key, "v0").await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_non_transactional_concurrent_join() {
    let (c, keys) = cluster(2).await;
    let join = || c.add_node_and_join(&[CACHE], |cfg| cfg.distributed(2));
    let (a, b, d, e) = tokio::join!(join(), join(), join(), join());
    let nodes = [0, 1, 2, 3, a, b, d, e];
    settled(&c, &nodes).await;
    for key in &keys {
        check(&c, &nodes, key, "v0").await;
    }
}

/// Two of the four leave at once: a segment both of them owned is lost.
#[tokio::test(flavor = "multi_thread")]
async fn test_non_transactional_concurrent_non_overlapping_leave() {
    let (c, keys) = cluster(2).await;
    let kept: Vec<&String> = keys.iter().filter(|k| !owners(&c, 0, &s(k)).iter().all(|n| *n == 1 || *n == 3)).collect();
    assert!(!kept.is_empty());
    c.stop_node_abruptly(1);
    c.stop_node_abruptly(3);
    c.nodes.install_view(&[0, 2], false);
    settled(&c, &[0, 2]).await;
    for key in kept {
        check(&c, &[0, 2], key, "v0").await;
    }
}

/// Two leave at once from a cache with three owners: nothing is lost.
#[tokio::test(flavor = "multi_thread")]
async fn test_non_transactional_concurrent_overlapping_leave() {
    let (c, keys) = cluster(3).await;
    c.stop_node_abruptly(2);
    c.stop_node_abruptly(3);
    c.nodes.install_view(&[0, 1], false);
    settled(&c, &[0, 1]).await;
    for key in &keys {
        check(&c, &[0, 1], key, "v0").await;
    }
}
