//! `distribution/rehash/{RehashAfterPartitionMergeTest,StateResponseOrderingTest}` and the `DIST_SYNC` instance of
//! `statetransfer/MergeDuringReplaceTest` on the in-memory cluster.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use infinispan::cache::testing::{Intercepted, ReplCluster, RpcInterceptor};
use infinispan::cache::write_pipeline::CacheConfig;
use infinispan::ch::address::Address;
use infinispan::commands::object::CacheObject;
use infinispan::commands::rpc::{CacheRpcCommand, CacheRpcPayload, StateResponse};
use infinispan::statetransfer::chunk::{InternalCacheEntry, StateChunk};
use infinispan::topology::support::BoxFuture;
use tokio::sync::watch;

mod common_dist_cache;
use common_dist_cache::*;

const TIMEOUT: Duration = Duration::from_secs(20);

async fn settled(c: &ReplCluster, nodes: &[usize]) {
    c.nodes.wait_for_no_rebalance(nodes, CACHE, TIMEOUT).await.unwrap();
    c.wait_for_engines(TIMEOUT).await;
}

type Matches = Box<dyn Fn(&Address, &Address, &CacheRpcPayload) -> bool + Send + Sync>;

/// Holds the requests `matches` picks until `open`, and notes their senders.
struct Hold {
    matches: Matches,
    from: Mutex<Vec<Address>>,
    open: watch::Sender<bool>,
}

impl Hold {
    fn install(c: &ReplCluster, matches: impl Fn(&Address, &Address, &CacheRpcPayload) -> bool + Send + Sync + 'static) -> Arc<Self> {
        let hold = Arc::new(Self { matches: Box::new(matches), from: Mutex::default(), open: watch::channel(false).0 });
        c.set_interceptor(Some(hold.clone()));
        hold
    }

    async fn arrived(&self) {
        eventually("a request is held", || !self.from.lock().unwrap().is_empty()).await;
    }
}

impl RpcInterceptor for Hold {
    fn intercept(&self, from: &Address, to: &Address, command: &CacheRpcCommand) -> BoxFuture<'static, Intercepted> {
        let hold = (self.matches)(from, to, &command.payload);
        if hold {
            self.from.lock().unwrap().push(from.clone());
        }
        let mut open = self.open.subscribe();
        Box::pin(async move {
            if hold {
                _ = open.wait_for(|v| *v).await;
            }
            Intercepted::Deliver
        })
    }
}

/// `RehashAfterPartitionMergeTest#testCachePartition`.
#[tokio::test(flavor = "multi_thread")]
async fn test_cache_partition() {
    let c = ReplCluster::start_with(2, &[CACHE], |c| c.distributed(2)).await;
    let put = async |node: usize, key: &str| _ = c.cache(node, CACHE).put(&s(key), &s("value")).await.unwrap();
    let get = async |node: usize, key: &str| c.cache(node, CACHE).get(&s(key)).await.unwrap();
    put(0, "1").await;
    put(1, "2").await;
    for node in [0, 1] {
        assert_eq!(get(node, "1").await, Some(s("value")));
        assert_eq!(get(node, "2").await, Some(s("value")));
    }
    c.nodes.install_view(&[0], false);
    c.nodes.install_view(&[1], false);
    for node in [0, 1] {
        settled_alone(&c, node).await;
    }
    put(0, "3").await;
    put(1, "4").await;
    assert_eq!((get(0, "3").await, get(1, "3").await), (Some(s("value")), None));
    assert_eq!((get(1, "4").await, get(0, "4").await), (Some(s("value")), None));

    c.nodes.install_view(&[0, 1], true);
    eventually("one cache again", || members(&c, 0) == 2 && members(&c, 1) == 2).await;
    settled(&c, &[0, 1]).await;
    put(0, "5").await;
    put(1, "6").await;
    for node in [0, 1] {
        assert_eq!(get(node, "5").await, Some(s("value")));
        assert_eq!(get(node, "6").await, Some(s("value")));
    }
}

fn members(c: &ReplCluster, node: usize) -> usize {
    c.nodes.cache_topology(node, CACHE).map_or(0, |t| t.members().len())
}

async fn settled_alone(c: &ReplCluster, node: usize) {
    eventually("the partition has a member", || members(c, node) == 1).await;
    c.nodes.wait_for_no_rebalance(&[node], CACHE, TIMEOUT).await.unwrap();
    c.wait_for_engines(TIMEOUT).await;
}

/// Three members that own everything, and a fourth, without waiting for its state.
async fn joining(hold: impl Fn(&Address, &Address, &CacheRpcPayload) -> bool + Send + Sync + 'static) -> (ReplCluster, usize, i32, Arc<Hold>, Vec<CacheObject>) {
    let configure = |c: CacheConfig| CacheConfig { num_segments: 8, await_initial_transfer: false, ..c }.distributed(3);
    let c = ReplCluster::start_with(3, &[CACHE], configure).await;
    let keys: Vec<_> = (0..64).map(|i| s(&format!("k{i}"))).collect();
    for key in &keys {
        c.cache(0, CACHE).put(key, &s("v")).await.unwrap();
    }
    let before = c.cache(0, CACHE).engine().topology_id().unwrap();
    let hold = Hold::install(&c, hold);
    let joiner = c.add_started_node();
    c.nodes.start_node(joiner).await;
    c.start_cache_with(joiner, CACHE, configure(CacheConfig::new(CACHE))).await.expect("joined");
    hold.arrived().await;
    (c, joiner, before, hold, keys)
}

async fn assert_nothing_lost(c: &ReplCluster, nodes: &[usize], keys: &[CacheObject]) {
    for key in keys {
        let owners: BTreeSet<_> = owners(c, nodes[0], key);
        for &node in nodes {
            let engine = c.cache(node, CACHE).engine().clone();
            assert_eq!(engine.local_get(key), owners.contains(&node).then(|| s("v")), "node {node} of {owners:?}, {key:?}");
        }
    }
}

/// `StateResponseOrderingTest#testSimulatedOldStateResponse`: state of an older topology reaches a joiner that waits
/// for its own.
#[tokio::test(flavor = "multi_thread")]
async fn test_simulated_old_state_response() {
    let (c, joiner, before, hold, keys) = joining(|_, _, p| matches!(p, CacheRpcPayload::StateStart(_))).await;
    let engine = c.cache(joiner, CACHE).engine().clone();
    let chunks = (0..8).map(|segment| StateChunk { segment, entries: vec![InternalCacheEntry::immortal(s("old"), s("v0"))], is_last: true }).collect();
    let old = CacheRpcCommand { cache_name: CACHE.into(), payload: CacheRpcPayload::StateResponse(StateResponse { topology_id: before, chunks, apply_state: true }) };
    engine.handle_rpc_from(Some(&c.address(2)), &old.to_bytes()).await.unwrap();
    assert!(engine.state_transfer().unwrap().consumer.has_active_transfers(), "the old state ended a transfer");
    hold.open.send_replace(true);
    settled(&c, &[0, 1, 2, joiner]).await;
    assert_nothing_lost(&c, &[0, 1, 2, joiner], &keys).await;
    assert_eq!(engine.local_get(&s("old")), None);
}

/// `StateResponseOrderingTest#testStateResponseWhileRestartingBrokenTransfers`: the first state is held on its way to
/// the joiner while another provider leaves, and arrives before the joiner asks again for what that one had.
#[tokio::test(flavor = "multi_thread")]
async fn test_state_response_while_restarting_broken_transfers() {
    let asked = Arc::new(AtomicBool::new(false));
    let first = asked.clone();
    // only the first provider's state is held
    let (c, joiner, before, hold, keys) =
        joining(move |_, _, p| matches!(p, CacheRpcPayload::StateResponse(_)) && !first.swap(true, Ordering::SeqCst)).await;
    let sender = c.index_of(&hold.from.lock().unwrap()[0].clone());
    // not the coordinator: this test is about the joiner's transfers, not about a new coordinator
    let leaver = if sender == 2 { 1 } else { 2 };
    let engine = c.cache(joiner, CACHE).engine().clone();
    c.stop_cache(leaver, CACHE).await;
    eventually("the joiner learns of the leave", || engine.topology_id().unwrap() > before + 1).await;
    assert!(engine.state_transfer().unwrap().consumer.is_state_transfer_in_progress(), "the transfer ended without its state");
    hold.open.send_replace(true);
    let live: Vec<_> = (0..4).filter(|n| *n != leaver).collect();
    settled(&c, &live).await;
    assert_nothing_lost(&c, &live, &keys).await;
}

/// `MergeDuringReplaceTest#testMergeDuringReplace`: a conditional replace by a node that does not own the key, sent
/// only when the node is alone.
#[tokio::test(flavor = "multi_thread")]
async fn test_merge_during_replace() {
    let c = ReplCluster::start_with(3, &[CACHE], |c| c.distributed(2)).await;
    let (key, old) = (s("myKey"), s("myValue"));
    c.cache(0, CACHE).put(&key, &old).await.unwrap();
    let alone = non_owner(&c, 3, "myKey");
    let rest: Vec<_> = (0..3).filter(|n| *n != alone).collect();
    let me = c.address(alone);
    let hold = Hold::install(&c, move |from, _, p| *from == me && matches!(p, CacheRpcPayload::Single(_)));
    let (cache, k) = (c.cache(alone, CACHE), key.clone());
    let write = tokio::spawn(async move { cache.replace_if(&k, &s("myValue"), &s("myNewValue")).await });
    hold.arrived().await;
    c.nodes.install_view(&[alone], false);
    c.nodes.install_view(&rest, false);
    eventually("the partitions form", || members(&c, alone) == 1 && rest.iter().all(|n| members(&c, *n) == 2)).await;
    c.nodes.wait_for_no_rebalance(&[alone], CACHE, TIMEOUT).await.unwrap();
    c.nodes.wait_for_no_rebalance(&rest, CACHE, TIMEOUT).await.unwrap();
    hold.open.send_replace(true);
    // the node that is alone never had the value, so the replace cannot take effect
    assert!(!tokio::time::timeout(TIMEOUT, write).await.expect("the replace returns").unwrap().unwrap());
    for node in rest {
        assert_eq!(c.cache(node, CACHE).engine().local_get(&key), Some(old.clone()), "node {node}");
    }
}
