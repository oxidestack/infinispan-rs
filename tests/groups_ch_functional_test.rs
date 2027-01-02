//! `distribution/groups/GroupsChFunctionalTest`: keys of one group are on the group's owners, also after one of them
//! leaves. Its `testIntrinsicGrouping` needs `@Group` on a message type, which the crate does not have.

use std::borrow::Cow;
use std::sync::Arc;
use std::time::Duration;

use infinispan::cache::testing::ReplCluster;
use infinispan::ch::key_partitioner::Grouper;
use infinispan::commands::object::CacheObject;

mod common_dist_cache;
use common_dist_cache::*;

/// `KXGrouper`: the group of `k<digit>` is the digit modulo 2.
struct KxGrouper;

impl Grouper<CacheObject> for KxGrouper {
    fn compute_group<'a>(&self, key: &'a CacheObject, group: Option<Cow<'a, str>>) -> Option<Cow<'a, str>> {
        let digit = key.as_str().and_then(|k| k.strip_prefix('k')).filter(|d| d.len() == 1).and_then(|d| d.parse::<u8>().ok());
        digit.map(|d| Cow::Borrowed(if d % 2 == 0 { "0" } else { "1" })).or(group)
    }
}

async fn cluster() -> ReplCluster {
    ReplCluster::start_with(4, &[CACHE], |c| c.distributed(2).with_groups(vec![Arc::new(KxGrouper)])).await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_grouper() {
    let c = cluster().await;
    for i in 1..5 {
        c.cache(0, CACHE).put(&s(&format!("k{i}")), &s("v")).await.unwrap();
    }
    let segment = |k: &str| c.cache(0, CACHE).engine().segment_of(&s(k)).unwrap();
    assert_ne!(segment("k1"), segment("k2"));
    for (key, group) in [("k1", "1"), ("k2", "0"), ("k3", "1"), ("k4", "0")] {
        assert_eq!(segment(key), segment(group), "{key}");
        for node in 0..4 {
            assert_eq!(c.cache(node, CACHE).engine().local_get(&s(key)).is_some(), owners(&c, 0, &s(group)).contains(&node), "{key} node {node}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_rehash() {
    let c = cluster().await;
    // `k<digit>` keys of one group, and the group's name as a key, which is in the group's segment
    let keys = [s("k1"), s("k3"), s("k5"), s("k7")];
    for key in &keys {
        c.cache(0, CACHE).put(key, &s("v")).await.unwrap();
    }
    let (primary, before) = c.cache(0, CACHE).engine().owners_of(&s("1")).unwrap();
    let (leaver, before) = (c.index_of(&primary), before.iter().map(|a| c.index_of(a)).collect::<std::collections::BTreeSet<_>>());
    c.kill_node(leaver);
    let survivors: Vec<usize> = (0..4).filter(|n| *n != leaver).collect();
    c.nodes.wait_for_no_rebalance(&survivors, CACHE, Duration::from_secs(20)).await.unwrap();
    c.wait_for_engines(Duration::from_secs(20)).await;
    let after = owners(&c, survivors[0], &s("1"));
    assert_ne!(after, before);
    for key in &keys {
        assert_eq!(owners(&c, survivors[0], key), after);
        for &node in &survivors {
            eventually("the entry is on its group's owners alone", || c.cache(node, CACHE).engine().local_get(key).is_some() == after.contains(&node)).await;
            assert_eq!(c.cache(node, CACHE).get(key).await.unwrap(), Some(s("v")));
        }
    }
}
