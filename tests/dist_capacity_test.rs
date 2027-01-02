//! `distribution/ch/CapacityFactorsFunctionalTest` and `distribution/ZeroCapacityNodeTest#testCapacityFactors`: members
//! with capacity factors joining the in-memory cluster, as the installed topology sees them.

use std::time::Duration;

use infinispan::cache::testing::ReplCluster;
use infinispan::cache::write_pipeline::CacheConfig;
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
