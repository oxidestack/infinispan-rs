//! The `DIST_SYNC` instances of `distribution/rehash/{DataLossOnJoinOneOwnerTest,RehashCompletedOnJoinTest,
//! WorkDuringJoinTest,WriteOperationDuringLeaverTest}` and `statetransfer/{PutAllDuringJoinTest,
//! StateTransferLargeObjectTest}` on the in-memory cluster. Where upstream blocks topology updates, these tests hold
//! the requests for state, so the rebalance stays in `READ_OLD_WRITE_ALL`.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use infinispan::cache::testing::{Intercepted, ReplCluster, RpcInterceptor};
use infinispan::ch::address::Address;
use infinispan::commands::object::CacheObject;
use infinispan::commands::rpc::{CacheRpcCommand, CacheRpcPayload};
use infinispan::topology::cache_topology::Phase;
use infinispan::topology::support::BoxFuture;
use tokio::sync::Semaphore;

mod common_dist_cache;
use common_dist_cache::*;

/// Holds every request for state until [`StateGate::open`].
struct StateGate {
    held: AtomicUsize,
    open: Semaphore,
}

impl StateGate {
    fn install(c: &ReplCluster) -> Arc<Self> {
        let gate = Arc::new(Self { held: AtomicUsize::new(0), open: Semaphore::new(0) });
        c.set_interceptor(Some(Arc::new(Gated(gate.clone()))));
        gate
    }

    /// Waits until the members `nodes` are in `READ_OLD_WRITE_ALL` and a request for state is held.
    async fn rebalancing(&self, c: &ReplCluster, nodes: &[usize]) {
        eventually("the rebalance waits for state", || {
            self.held.load(Ordering::SeqCst) > 0 && nodes.iter().all(|n| c.nodes.cache_topology(*n, CACHE).is_some_and(|t| t.phase == Phase::ReadOldWriteAll))
        })
        .await;
        c.wait_for_engines(Duration::from_secs(20)).await;
    }

    fn open(&self) {
        self.open.close();
    }
}

struct Gated(Arc<StateGate>);

impl RpcInterceptor for Gated {
    fn intercept(&self, _from: &Address, _to: &Address, command: &CacheRpcCommand) -> BoxFuture<'static, Intercepted> {
        let hold = matches!(command.payload, CacheRpcPayload::StateStart(_));
        let gate = self.0.clone();
        Box::pin(async move {
            if hold {
                gate.held.fetch_add(1, Ordering::SeqCst);
                // ends when the gate opens
                let _ = gate.open.acquire().await;
            }
            Intercepted::Deliver
        })
    }
}

async fn settled(c: &ReplCluster, nodes: &[usize]) {
    c.nodes.wait_for_no_rebalance(nodes, CACHE, Duration::from_secs(30)).await.unwrap();
    c.wait_for_engines(Duration::from_secs(30)).await;
}

async fn assert_reads(c: &ReplCluster, nodes: &[usize], key: &CacheObject, value: &str) {
    for &node in nodes {
        assert_eq!(c.cache(node, CACHE).get(key).await.unwrap(), Some(s(value)), "node {node}");
    }
}

/// `DataLossOnJoinOneOwnerTest#testDataLossOnJoin`.
#[tokio::test(flavor = "multi_thread")]
async fn test_data_loss_on_join() {
    let c = ReplCluster::start_with(1, &[CACHE], |c| c.distributed(1)).await;
    let keys: Vec<CacheObject> = (0..20).map(|i| s(&format!("key{i}"))).collect();
    for key in &keys {
        c.cache(0, CACHE).put(key, &s("value")).await.unwrap();
    }
    c.add_node_and_join(&[CACHE], |c| c.distributed(1)).await;
    for key in &keys {
        assert_reads(&c, &[0, 1], key, "value").await;
    }
}

/// `RehashCompletedOnJoinTest#testJoinComplete`: a join returns once the joiner is an owner.
#[tokio::test(flavor = "multi_thread")]
async fn test_join_complete() {
    let c = ReplCluster::start_with(2, &[CACHE], |c| c.distributed(2)).await;
    for (node, key) in ["k1", "k2"].iter().enumerate() {
        c.cache(node, CACHE).put(&s(key), &s("v")).await.unwrap();
    }
    let joiner = c.add_node_and_join(&[CACHE], |c| c.distributed(2)).await;
    let topology = c.nodes.cache_topology(joiner, CACHE).expect("a topology");
    assert!(topology.current_ch.is_some_and(|ch| ch.members().contains(&c.address(joiner))));
}

/// `WorkDuringJoinTest#testJoinAndGet`: the joiner reads a key that moved to it.
#[tokio::test(flavor = "multi_thread")]
async fn test_join_and_get() {
    let c = ReplCluster::start_with(2, &[CACHE], |c| c.distributed(2)).await;
    let keys: Vec<CacheObject> = (0..20).map(|i| s(&format!("k{i}"))).collect();
    for key in &keys {
        c.cache(0, CACHE).put(key, &s("v")).await.unwrap();
    }
    let joiner = c.add_node_and_join(&[CACHE], |c| c.distributed(2)).await;
    settled(&c, &[0, 1, joiner]).await;
    let moved = keys.iter().find(|k| owners(&c, 0, k).contains(&joiner)).expect("a key that moved to the joiner");
    assert_reads(&c, &[joiner], moved, "v").await;
}

/// `WriteOperationDuringLeaverTest`: a member leaves, and a write reaches a key while its new owner, which may not
/// read it yet, waits for its state.
async fn write_during_leave(multiple_keys: bool, existing: bool) {
    let c = ReplCluster::start_with(3, &[CACHE], |c| c.distributed(2)).await;
    let wanted = [c.address(1), c.address(2)];
    let key = (0..).map(|i| s(&format!("key{i}"))).find(|k| c.cache(0, CACHE).engine().owners_of(k).unwrap().1 == wanted).unwrap();
    if existing {
        c.cache(0, CACHE).put(&key, &s("v1")).await.unwrap();
        assert_reads(&c, &[0, 1, 2], &key, "v1").await;
    }
    let gate = StateGate::install(&c);
    c.kill_node(2);
    gate.rebalancing(&c, &[0, 1]).await;
    assert_eq!(owners(&c, 0, &key), [0, 1].into());
    assert_eq!(c.cache(1, CACHE).engine().owners_of(&key).unwrap().0, c.address(1), "node 1 is the primary");
    if multiple_keys {
        c.cache(1, CACHE).put_all(&[(key.clone(), s("v2"))]).await.unwrap();
    } else {
        c.cache(1, CACHE).put(&key, &s("v2")).await.unwrap();
    }
    assert_eq!(c.cache(0, CACHE).engine().local_get(&key), Some(s("v2")), "the new owner takes the write");
    gate.open();
    settled(&c, &[0, 1]).await;
    assert_reads(&c, &[0, 1], &key, "v2").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_single_key_command_with_existing_key() {
    write_during_leave(false, true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_multiple_key_command_with_existing_key() {
    write_during_leave(true, true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_single_key_command_with_new_key() {
    write_during_leave(false, false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_multiple_key_command_with_new_key() {
    write_during_leave(true, false).await;
}

/// `PutAllDuringJoinTest`: a `putAll` while a joiner takes writes but may not read yet.
async fn put_all_during_state_transfer(populated: bool) {
    let configure = |mut c: infinispan::cache::write_pipeline::CacheConfig| {
        c.num_segments = 6;
        c.distributed(2)
    };
    let c = Arc::new(ReplCluster::start_with(1, &[CACHE], configure).await);
    let entries: Vec<(CacheObject, CacheObject)> = (0..18).map(|i| (s(&format!("k{i}")), s(&format!("value{i}")))).collect();
    if populated {
        for (key, _) in &entries {
            c.cache(0, CACHE).put(key, &s("value")).await.unwrap();
        }
    }
    let gate = StateGate::install(&c);
    let cluster = c.clone();
    let join = tokio::spawn(async move { cluster.add_node_and_join(&[CACHE], configure).await });
    gate.rebalancing(&c, &[0]).await;
    c.cache(0, CACHE).put_all(&entries).await.unwrap();
    for (key, value) in &entries {
        assert_eq!(c.cache(0, CACHE).get(key).await.unwrap().as_ref(), Some(value));
    }
    gate.open();
    let joiner = tokio::time::timeout(Duration::from_secs(20), join).await.expect("the join returns").unwrap();
    settled(&c, &[0, joiner]).await;
    for (key, value) in &entries {
        for node in [0, joiner] {
            assert_eq!(c.cache(node, CACHE).engine().local_get(key).as_ref(), Some(value), "node {node}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_put_map_during_state_transfer_with_empty_cache() {
    put_all_during_state_transfer(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_put_map_during_state_transfer_with_populated_cache() {
    put_all_during_state_transfer(true).await;
}

/// `StateTransferLargeObjectTest#testForFailure`: four members with three owners, large values, one member stops.
#[tokio::test(flavor = "multi_thread")]
async fn test_for_failure() {
    let c = ReplCluster::start_with(4, &[CACHE], |mut c| {
        c.num_segments = 60;
        c.state_chunk_size = 50;
        c.distributed(3)
    })
    .await;
    let entries: Vec<(CacheObject, String)> = (0..500).map(|i| (s(&format!("key{i}")), format!("[{i}|prefix|{}|{}]{}", i * 3, i * 7, "x".repeat(2000)))).collect();
    for (key, value) in &entries {
        c.cache(0, CACHE).put(key, &s(value)).await.unwrap();
    }
    c.stop_cache(3, CACHE).await;
    for (key, value) in &entries {
        assert_reads(&c, &[0, 1, 2], key, value).await;
    }
}
