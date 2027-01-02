//! `distribution/ch/CapacityFactorsFunctionalTest` and `distribution/ZeroCapacityNodeTest`'s `DIST_SYNC` tests: members
//! with capacity factors joining the in-memory cluster, as the installed topology sees them.

use std::sync::Arc;
use std::time::Duration;

use infinispan::cache::testing::ReplCluster;
use infinispan::cache::write_pipeline::{CacheConfig, CacheError};
use infinispan::ch::address::CapacityFactors;
use infinispan::ch::ownership_statistics::OwnershipStatistics;
use infinispan::topology::cache_topology::ConsistentHash;

mod common_dist_cache;
use common_dist_cache::*;

const SEGMENTS: i32 = 60;

fn member(factor: f32) -> impl Fn(CacheConfig) -> CacheConfig {
    move |mut c| {
        c.num_segments = SEGMENTS;
        c.capacity_factor = factor;
        c.distributed(2)
    }
}

/// The read consistent hash node 0 has once the first `nodes` members are in and the rebalance is over.
async fn read_hash(c: &ReplCluster, nodes: usize) -> ConsistentHash {
    let all: Vec<usize> = (0..nodes).collect();
    c.nodes.wait_for_no_rebalance(&all, CACHE, Duration::from_secs(20)).await.unwrap();
    c.wait_for_engines(Duration::from_secs(20)).await;
    c.nodes.cache_topology(0, CACHE).unwrap().read_consistent_hash().unwrap().clone()
}

#[tokio::test(flavor = "multi_thread")]
async fn test_capacity_factors() {
    let factors = [0.5f32, 1.5, 0.0, 1.0];
    let primary: [&[i32]; 4] = [&[60], &[15, 45], &[15, 45, 0], &[10, 30, 0, 20]];
    let owned: [&[i32]; 4] = [&[60], &[60, 60], &[60, 60, 0], &[20, 60, 0, 40]];
    let c = ReplCluster::start_with(1, &[CACHE], member(factors[0])).await;
    for n in 1..=4 {
        if n > 1 {
            c.add_node_and_join(&[CACHE], member(factors[n - 1])).await;
        }
        let ConsistentHash::Distributed(ch) = read_hash(&c, n).await else { panic!("a distributed hash") };
        let mut expected = CapacityFactors::default();
        for (i, factor) in factors.iter().take(n).enumerate() {
            expected.put(c.address(i), *factor);
        }
        assert_eq!(ch.capacity_factors(), Some(expected), "{n} members");
        let stats = OwnershipStatistics::new(&ch, ch.members());
        let between = |expected: i32, delta: f64, got: i32| {
            let d = expected as f64 * delta;
            assert!(got as f64 >= expected as f64 - 2.0 * d && got as f64 <= expected as f64 + d, "{n} members: {expected} {got}");
        };
        for i in 0..n {
            between(primary[n - 1][i], 0.15, stats.primary_owned(&c.address(i)));
            between(owned[n - 1][i], 0.25, stats.owned(&c.address(i)));
        }
    }
}

/// `testCapacityFactors` with its `DIST_SYNC` data: a member of capacity 0 owns nothing, before and after another
/// member stops, and writes and reads through the others.
#[tokio::test(flavor = "multi_thread")]
async fn test_zero_capacity_node_capacity_factors() {
    let c = ReplCluster::start_with(2, &[CACHE], member(1.0)).await;
    let zero = c.add_node_and_join(&[CACHE], member(0.0)).await;
    let check = |ch: &ConsistentHash| {
        let address = c.address(zero);
        for segment in 0..SEGMENTS as usize {
            assert!(!ch.locate_owners_for_segment(segment).contains(&address), "segment {segment}");
        }
    };
    check(&read_hash(&c, 3).await);
    c.stop_cache(0, CACHE).await;
    c.nodes.wait_for_no_rebalance(&[1, zero], CACHE, Duration::from_secs(20)).await.unwrap();
    c.wait_for_engines(Duration::from_secs(20)).await;
    check(c.nodes.cache_topology(1, CACHE).unwrap().read_consistent_hash().unwrap());
    c.cache(zero, CACHE).put(&s("key"), &s("value")).await.unwrap();
    assert_eq!(c.cache(zero, CACHE).get(&s("key")).await.unwrap(), Some(s("value")));
}

/// `testZeroCapacityFactorNodeStartsFirst`: members of capacity 0 wait for one that can hold the cache.
#[tokio::test(flavor = "multi_thread")]
async fn test_zero_capacity_factor_node_starts_first() {
    let c = Arc::new(ReplCluster::start(3, &[]).await);
    let start = |node: usize, factor: f32| {
        let c = c.clone();
        tokio::spawn(async move { c.start_cache_with(node, CACHE, member(factor)(CacheConfig::new(CACHE))).await.map(drop) })
    };
    let (first, second) = (start(0, 0.0), start(2, 0.0));
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!first.is_finished() && !second.is_finished(), "a cache without capacity started");
    start(1, 1.0).await.unwrap().expect("the member with capacity starts");
    for waiting in [first, second] {
        tokio::time::timeout(Duration::from_secs(10), waiting).await.expect("the waiting member starts").unwrap().unwrap();
    }
    let ConsistentHash::Distributed(ch) = read_hash(&c, 3).await else { panic!("a distributed hash") };
    let factors = ch.capacity_factors().unwrap();
    for (node, factor) in [(0, 0.0), (1, 1.0), (2, 0.0)] {
        assert_eq!(factors.get(&c.address(node)), Some(factor), "node {node}");
    }
    c.cache(0, CACHE).put(&s("key"), &s("value")).await.unwrap();
    assert_eq!(c.cache(0, CACHE).get(&s("key")).await.unwrap(), Some(s("value")));
}

/// `testOnlyZeroCapacityNodesRemain`: without a member of capacity there is no new topology and a read times out; one
/// that joins makes the cache work again, empty.
#[tokio::test(flavor = "multi_thread")]
async fn test_only_zero_capacity_nodes_remain() {
    let configure = |factor: f32| move |c: CacheConfig| member(factor)(CacheConfig { remote_timeout: Duration::from_millis(500), ..c });
    let c = ReplCluster::start(3, &[]).await;
    for (node, factor) in [(1, 1.0), (0, 0.0), (2, 0.0)] {
        c.start_cache_with(node, CACHE, configure(factor)(CacheConfig::new(CACHE))).await.expect("started");
    }
    read_hash(&c, 3).await;
    c.cache(2, CACHE).put(&s("key"), &s("value")).await.unwrap();
    c.kill_node(1);
    let read = c.cache(2, CACHE).get(&s("key")).await;
    assert!(matches!(read, Err(CacheError::Timeout(_))), "{read:?}");

    let node = c.nodes.add_node();
    c.nodes.install_view(&[0, 2, node], false);
    c.nodes.start_node(node).await;
    c.start_cache_with(node, CACHE, configure(1.0)(CacheConfig::new(CACHE))).await.expect("joined");
    c.nodes.wait_for_no_rebalance(&[0, 2, node], CACHE, Duration::from_secs(20)).await.unwrap();
    c.wait_for_engines(Duration::from_secs(20)).await;
    assert_eq!(c.cache(2, CACHE).get(&s("key")).await.unwrap(), None);
    c.cache(2, CACHE).put(&s("key"), &s("again")).await.unwrap();
    assert_eq!(c.cache(0, CACHE).get(&s("key")).await.unwrap(), Some(s("again")));
}
