//! The `DIST_SYNC` instances of `distribution/rehash/{NonTxBackupOwnerBecomingPrimaryOwnerTest,
//! NonTxJoinerBecomingBackupOwnerTest,NonTxOriginatorBecomingPrimaryOwnerTest,NonTxPrimaryOwnerBecomingNonOwnerTest,
//! NonTxPrimaryOwnerLeavingTest,StateTransferOverwritingValueTest}`: a write is held at a named point while the owners
//! of its key change, and every owner must hold what the write left. Upstream assigns the owners with a consistent
//! hash factory of its own; these tests pick a key whose owners change that way.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use infinispan::cache::testing::{Intercepted, ReplCluster, RpcInterceptor};
use infinispan::cache::write_pipeline::{AfterApplyHook, CacheConfig, ExecuteHook};
use infinispan::ch::address::Address;
use infinispan::commands::object::CacheObject;
use infinispan::commands::rpc::{CacheRpcCommand, CacheRpcPayload};
use infinispan::commands::write::{WriteCommand, flags};
use infinispan::topology::cache_topology::{CacheTopology, Phase};
use infinispan::topology::local_topology_manager::LocalTopologyInterceptor;
use infinispan::topology::support::BoxFuture;
use tokio::sync::watch;
use tokio::task::JoinHandle;

mod common_dist_cache;
use common_dist_cache::*;

const TIMEOUT: Duration = Duration::from_secs(20);

/// `TestWriteOperation`.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Op {
    PutCreate,
    PutOverwrite,
    PutIfAbsent,
    Replace,
    ReplaceExact,
    Remove,
    RemoveExact,
    PutMapCreate,
}

/// What an operation returned.
#[derive(Debug, PartialEq)]
enum Returned {
    Value(Option<CacheObject>),
    Did(bool),
}

fn value(v: Option<&str>) -> Returned {
    Returned::Value(v.map(s))
}

impl Op {
    fn previous(self) -> Option<&'static str> {
        (!matches!(self, Op::PutCreate | Op::PutIfAbsent | Op::PutMapCreate)).then_some("v0")
    }

    fn value(self) -> Option<&'static str> {
        (!matches!(self, Op::Remove | Op::RemoveExact)).then_some("v1")
    }

    fn returned(self) -> Returned {
        match self {
            Op::ReplaceExact | Op::RemoveExact => Returned::Did(true),
            _ => value(self.previous()),
        }
    }

    /// `getReturnValueWithRetry`: a retry finds the value the first attempt wrote.
    fn returned_with_retry(self) -> Returned {
        match self {
            Op::ReplaceExact | Op::RemoveExact => Returned::Did(true),
            Op::PutCreate | Op::PutOverwrite | Op::Replace => value(Some("v1")),
            Op::PutIfAbsent | Op::Remove | Op::PutMapCreate => value(None),
        }
    }

    async fn perform(self, c: &ReplCluster, node: usize, key: &CacheObject) -> Returned {
        let (cache, v0, v1) = (c.cache(node, CACHE), s("v0"), s("v1"));
        match self {
            Op::PutCreate | Op::PutOverwrite => Returned::Value(cache.put(key, &v1).await.unwrap()),
            Op::PutIfAbsent => Returned::Value(cache.put_if_absent(key, &v1).await.unwrap()),
            Op::Replace => Returned::Value(cache.replace(key, &v1).await.unwrap()),
            Op::ReplaceExact => Returned::Did(cache.replace_if(key, &v0, &v1).await.unwrap()),
            Op::Remove => Returned::Value(cache.remove(key).await.unwrap()),
            Op::RemoveExact => Returned::Did(cache.remove_if(key, &v0).await.unwrap()),
            Op::PutMapCreate => {
                cache.put_all(&[(key.clone(), v1)]).await.unwrap();
                Returned::Value(None)
            }
        }
    }

    fn start(self, c: &Arc<ReplCluster>, node: usize, key: &CacheObject) -> JoinHandle<Returned> {
        let (c, key) = (c.clone(), key.clone());
        tokio::spawn(async move { self.perform(&c, node, &key).await })
    }
}

/// A point something arrives at once and stays until it is let through.
struct Gate {
    arrived: watch::Sender<bool>,
    open: watch::Sender<bool>,
}

impl Gate {
    fn new() -> Arc<Self> {
        Arc::new(Self { arrived: watch::channel(false).0, open: watch::channel(false).0 })
    }

    async fn hold(&self) {
        self.arrived.send_replace(true);
        _ = self.open.subscribe().wait_for(|v| *v).await;
    }

    async fn arrived(&self, what: &str) {
        tokio::time::timeout(TIMEOUT, self.arrived.subscribe().wait_for(|v| *v)).await.unwrap_or_else(|_| panic!("{what}")).unwrap();
    }

    fn open(&self) {
        self.open.send_replace(true);
    }
}

/// Lets a node install only the topologies up to an id (`addBlockingLocalTopologyManager`).
struct Topologies(watch::Sender<i32>);

impl Topologies {
    fn up_to(c: &ReplCluster, node: usize, id: i32) -> Arc<Self> {
        let t = Arc::new(Self(watch::channel(id).0));
        c.nodes.set_local_interceptor(node, Some(t.clone()));
        t
    }

    fn allow(&self, id: i32) {
        self.0.send_replace(id);
    }

    fn wait(&self, topology: &CacheTopology) -> BoxFuture<'static, ()> {
        let (mut allowed, id) = (self.0.subscribe(), topology.topology_id);
        Box::pin(async move { _ = allowed.wait_for(|a| *a >= id).await })
    }
}

impl LocalTopologyInterceptor for Topologies {
    fn before_handle_topology_update(&self, _cache: &str, topology: &CacheTopology, _view_id: i32) -> BoxFuture<'static, ()> {
        self.wait(topology)
    }

    fn before_handle_rebalance(&self, _cache: &str, topology: &CacheTopology, _view_id: i32) -> BoxFuture<'static, ()> {
        self.wait(topology)
    }
}

/// Holds the writes issued on a node, one gate for each attempt in turn, after the attempt read its topology
/// (`BlockingInterceptor` before the distribution interceptor). An attempt past the last gate is not held.
struct Attempts(Mutex<VecDeque<Arc<Gate>>>);

impl Attempts {
    fn new(gates: &[&Arc<Gate>]) -> Arc<Self> {
        Arc::new(Self(Mutex::new(gates.iter().map(|g| Arc::clone(g)).collect())))
    }
}

impl ExecuteHook for Attempts {
    fn before_write(self: Arc<Self>, _local: &Address, _command: &WriteCommand) -> BoxFuture<'static, ()> {
        let gate = self.0.lock().unwrap().pop_front();
        Box::pin(async move {
            if let Some(gate) = gate {
                gate.hold().await;
            }
        })
    }
}

/// Holds the first write a node applied, before it commits it.
struct Applied(Arc<Gate>, AtomicBool);

impl AfterApplyHook for Applied {
    fn after_apply(self: Arc<Self>, _local: &Address, _command: &WriteCommand, _origin_local: bool) -> BoxFuture<'static, ()> {
        let first = !self.1.swap(true, Ordering::SeqCst);
        Box::pin(async move {
            if first {
                self.0.hold().await;
            }
        })
    }
}

/// Holds the requests `matches` picks at `gate`.
struct Requests<F> {
    gate: Arc<Gate>,
    matches: F,
}

impl<F: Fn(&Address, &Address, &CacheRpcPayload) -> bool + Send + Sync> RpcInterceptor for Requests<F> {
    fn intercept(&self, from: &Address, to: &Address, command: &CacheRpcCommand) -> BoxFuture<'static, Intercepted> {
        let gate = (self.matches)(from, to, &command.payload).then(|| self.gate.clone());
        Box::pin(async move {
            if let Some(gate) = gate {
                gate.hold().await;
            }
            Intercepted::Deliver
        })
    }
}

fn hold_requests(c: &ReplCluster, matches: impl Fn(&Address, &Address, &CacheRpcPayload) -> bool + Send + Sync + 'static) -> Arc<Gate> {
    let gate = Gate::new();
    c.set_interceptor(Some(Arc::new(Requests { gate: gate.clone(), matches })));
    gate
}

async fn cluster(nodes: usize) -> Arc<ReplCluster> {
    Arc::new(ReplCluster::start_with(nodes, &[CACHE], |c| c.distributed(2)).await)
}

fn topology_id(c: &ReplCluster, node: usize) -> i32 {
    c.cache(node, CACHE).engine().topology_id().unwrap()
}

/// Starts the cache on another node without waiting for its state.
async fn join(c: &ReplCluster) -> usize {
    let joiner = c.add_started_node();
    c.nodes.start_node(joiner).await;
    join_started(c, joiner).await;
    joiner
}

async fn join_started(c: &ReplCluster, joiner: usize) {
    let cfg = CacheConfig { await_initial_transfer: false, ..CacheConfig::new(CACHE) }.distributed(2);
    c.start_cache_with(joiner, CACHE, cfg).await.expect("joined");
}

/// Waits until every engine of `nodes` runs on the topology `id`.
async fn on_topology(c: &ReplCluster, nodes: &[usize], id: i32) {
    eventually("the topology is installed", || nodes.iter().all(|n| c.cache(*n, CACHE).engine().topology_id() == Some(id))).await;
}

/// The owners a rebalance moves `key` from and to, primary first.
fn moves(c: &ReplCluster, key: &CacheObject) -> (Vec<usize>, Vec<usize>) {
    let segment = c.cache(0, CACHE).engine().segment_of(key).unwrap() as usize;
    let t = c.nodes.cache_topology(0, CACHE).unwrap();
    let owners = |ch: &infinispan::topology::cache_topology::ConsistentHash| ch.locate_owners_for_segment(segment).iter().map(|a| c.index_of(a)).collect();
    (owners(t.current_ch.as_ref().unwrap()), owners(t.pending_ch.as_ref().expect("a rebalance")))
}

fn key_that_moves(c: &ReplCluster, from: &[usize], to: &[usize]) -> CacheObject {
    (0..20_000).map(|i| s(&format!("k{i}"))).find(|k| moves(c, k) == (from.to_vec(), to.to_vec())).expect("a key whose owners change so")
}

async fn settled(c: &ReplCluster, nodes: &[usize]) {
    c.nodes.wait_for_no_rebalance(nodes, CACHE, TIMEOUT).await.unwrap();
    c.wait_for_engines(TIMEOUT).await;
}

async fn result(write: JoinHandle<Returned>) -> Returned {
    tokio::time::timeout(TIMEOUT, write).await.expect("the write returns").unwrap()
}

/// Every node reads `op`'s value, every owner holds it, nobody else does, and no lock on the key is left.
async fn assert_written(c: &ReplCluster, nodes: &[usize], key: &CacheObject, op: Op) {
    let expected = op.value().map(s);
    let owners = owners(c, nodes[0], key);
    for &node in nodes {
        let cache = c.cache(node, CACHE);
        assert_eq!(cache.get(key).await.unwrap(), expected, "{op:?}: node {node} reads");
        let held = expected.clone().filter(|_| owners.contains(&node));
        assert_eq!(cache.engine().local_get(key), held, "{op:?}: node {node} of owners {owners:?} holds");
        assert!(!cache.engine().is_locked(key), "{op:?}: node {node} leaks a lock");
    }
}

/// Two members and a joiner. The state the joiner asks for is held: the value the operation replaces is written on
/// both owners by hand, which the state does not hold.
struct Joining {
    c: Arc<ReplCluster>,
    topologies: Vec<Arc<Topologies>>,
    /// the id of the topology with the joiner among the write owners
    rebalance: i32,
    joiner: usize,
}

impl Joining {
    /// The topology that lets the joiner read is not installed anywhere before [`Joining::finish`].
    async fn start() -> Self {
        let c = cluster(2).await;
        let rebalance = topology_id(&c, 0) + 1;
        let mut topologies: Vec<_> = (0..2).map(|n| Topologies::up_to(&c, n, rebalance)).collect();
        let joiner = c.add_started_node();
        c.nodes.start_node(joiner).await;
        topologies.push(Topologies::up_to(&c, joiner, rebalance));
        join_started(&c, joiner).await;
        on_topology(&c, &[0, 1, joiner], rebalance).await;
        assert_eq!(c.nodes.cache_topology(0, CACHE).unwrap().phase, Phase::ReadOldWriteAll);
        Self { c, topologies, rebalance, joiner }
    }

    /// The value `op` replaces, on every member as the state transfer would leave it.
    async fn insert_previous(&self, key: &CacheObject, op: Op) {
        if let Some(previous) = op.previous() {
            self.c.cache(0, CACHE).put(key, &s(previous)).await.unwrap();
        }
    }

    fn finish(&self) {
        self.topologies.iter().for_each(|t| t.allow(i32::MAX));
    }
}

async fn state_applied(c: &ReplCluster, node: usize) {
    let engine = c.cache(node, CACHE).engine().clone();
    eventually("the state is applied", || engine.state_transfer().is_some_and(|m| !m.consumer.has_active_transfers())).await;
}

/// `NonTxBackupOwnerBecomingPrimaryOwnerTest.doTest`: the backup owner answers a write only when the joiner, which
/// has applied it, has become the primary owner.
async fn backup_owner_becomes_primary(op: Op) {
    let j = Joining::start().await;
    let c = &j.c;
    let key = key_that_moves(c, &[0, 1], &[j.joiner, 0]);
    state_applied(c, j.joiner).await;
    j.insert_previous(&key, op).await;

    let backup = c.address(1);
    let held = hold_requests(c, move |_, to, p| *to == backup && matches!(p, CacheRpcPayload::BackupWrite(_)));
    let applied = Arc::new(Applied(Gate::new(), AtomicBool::new(false)));
    c.cache(j.joiner, CACHE).engine().set_after_apply_hook(Some(applied.clone()));
    let write = op.start(c, 0, &key);
    applied.0.arrived("the joiner applies the write").await;
    applied.0.open();
    held.arrived("the write reaches the backup owner").await;
    let joiner = c.cache(j.joiner, CACHE).engine().clone();
    eventually("the joiner commits the write", || joiner.local_get(&key) == op.value().map(s)).await;

    j.finish();
    settled(c, &[0, 1, j.joiner]).await;
    assert_eq!(c.index_of(&c.cache(0, CACHE).engine().owners_of(&key).unwrap().0), j.joiner);
    held.open();
    assert_eq!(result(write).await, op.returned_with_retry(), "{op:?}");
    assert_written(c, &[0, 1, j.joiner], &key, op).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_backup_becomes_primary_during_put() {
    backup_owner_becomes_primary(Op::PutCreate).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_backup_becomes_primary_during_put_overwrite() {
    backup_owner_becomes_primary(Op::PutOverwrite).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_backup_becomes_primary_during_put_if_absent() {
    backup_owner_becomes_primary(Op::PutIfAbsent).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_backup_becomes_primary_during_replace() {
    backup_owner_becomes_primary(Op::Replace).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_backup_becomes_primary_during_replace_exact() {
    backup_owner_becomes_primary(Op::ReplaceExact).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_backup_becomes_primary_during_remove() {
    backup_owner_becomes_primary(Op::Remove).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_backup_becomes_primary_during_remove_exact() {
    backup_owner_becomes_primary(Op::RemoveExact).await;
}

/// `NonTxJoinerBecomingBackupOwnerTest.doTest`: the joiner applies a write while the state it asked for is held, asks
/// nobody for the value replaced, and the state then leaves the write alone.
async fn joiner_becomes_backup(op: Op) {
    let c = cluster(2).await;
    let gate = hold_requests(&c, |_, _, p| matches!(p, CacheRpcPayload::StateResponse(_)));
    let joiner = join(&c).await;
    gate.arrived("state is sent").await;
    eventually("the rebalance begins", || (0..3).all(|n| c.nodes.cache_topology(n, CACHE).is_some_and(|t| t.pending_ch.is_some()))).await;
    c.wait_for_engines(TIMEOUT).await;
    let key = key_that_moves(&c, &[0, 1], &[0, joiner]);
    if let Some(previous) = op.previous() {
        for node in [0, 1] {
            c.cache(node, CACHE).with_flags(flags::CACHE_MODE_LOCAL).put(&key, &s(previous)).await.unwrap();
        }
    }
    let asks = Arc::new(AtomicBool::new(false));
    let (asked, me, state) = (asks.clone(), c.address(joiner), gate.clone());
    c.set_interceptor(Some(Arc::new(Requests {
        gate: state,
        matches: move |from: &Address, _: &Address, p: &CacheRpcPayload| {
            if *from == me && matches!(p, CacheRpcPayload::ClusteredGet(_)) {
                asked.store(true, Ordering::SeqCst);
            }
            matches!(p, CacheRpcPayload::StateResponse(_))
        },
    })));
    assert_eq!(result(op.start(&c, 0, &key)).await, op.returned(), "{op:?}");
    assert!(!asks.load(Ordering::SeqCst), "{op:?}: the joiner asked an owner");
    gate.open();
    settled(&c, &[0, 1, joiner]).await;
    assert_written(&c, &[0, 1, joiner], &key, op).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_backup_owner_joining_during_put() {
    joiner_becomes_backup(Op::PutCreate).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_backup_owner_joining_during_put_if_absent() {
    joiner_becomes_backup(Op::PutIfAbsent).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_backup_owner_joining_during_replace() {
    joiner_becomes_backup(Op::Replace).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_backup_owner_joining_during_replace_with_previous_value() {
    joiner_becomes_backup(Op::ReplaceExact).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_backup_owner_joining_during_remove() {
    joiner_becomes_backup(Op::Remove).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_backup_owner_joining_during_remove_with_previous_value() {
    joiner_becomes_backup(Op::RemoveExact).await;
}

/// `NonTxOriginatorBecomingPrimaryOwnerTest.doTest`: the primary owner leaves between the originator's look at the
/// topology and its message.
async fn originator_becomes_primary(op: Op) {
    let c = cluster(3).await;
    for i in 0..10 {
        let engine = c.cache(0, CACHE).engine().clone();
        let key = (0..).map(|n| s(&format!("key{i}-{n}"))).find(|k| engine.owners_of(k).unwrap().0 == c.address(1)).unwrap();
        let (first, retry) = (Gate::new(), Gate::new());
        engine.set_execute_hook(Some(Attempts::new(&[&first, &retry])));
        let write = op.start(&c, 0, &key);
        first.arrived("the first attempt").await;
        c.stop_cache(1, CACHE).await;
        settled(&c, &[0, 2]).await;
        first.open();
        retry.arrived("the retry").await;
        retry.open();
        assert_eq!(result(write).await, value(None));
        assert_written(&c, &[0, 2], &key, op).await;
        c.start_cache_with(1, CACHE, CacheConfig::new(CACHE).distributed(2)).await.expect("joined again");
        settled(&c, &[0, 1, 2]).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_originator_becomes_primary_during_put() {
    originator_becomes_primary(Op::PutCreate).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_originator_becomes_primary_during_put_if_absent() {
    originator_becomes_primary(Op::PutIfAbsent).await;
}

/// `NonTxPrimaryOwnerBecomingNonOwnerTest.doTest`: the originator, which is the primary owner, moves to the topology
/// where the joiner reads the key before the others do, so its retry meets members of an older topology.
async fn primary_becomes_non_owner(op: Op) {
    let j = Joining::start().await;
    let c = &j.c;
    let key = key_that_moves(c, &[0, 1], &[j.joiner, 0]);
    state_applied(c, j.joiner).await;
    j.insert_previous(&key, op).await;
    let (first, retry) = (Gate::new(), Gate::new());
    c.cache(0, CACHE).engine().set_execute_hook(Some(Attempts::new(&[&first, &retry])));
    let write = op.start(c, 0, &key);
    first.arrived("the first attempt").await;
    j.topologies[0].allow(j.rebalance + 1);
    on_topology(c, &[0], j.rebalance + 1).await;
    assert_eq!(c.nodes.cache_topology(0, CACHE).unwrap().phase, Phase::ReadAllWriteAll);
    first.open();
    retry.arrived("the retry").await;
    retry.open();
    j.finish();
    settled(c, &[0, 1, j.joiner]).await;
    // what the write returns is not reliable: a retry may find what the first attempt wrote (ISPN-7590)
    result(write).await;
    assert_written(c, &[0, 1, j.joiner], &key, op).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_primary_owner_changing_during_put() {
    primary_becomes_non_owner(Op::PutCreate).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_primary_owner_changing_during_put_if_absent() {
    primary_becomes_non_owner(Op::PutIfAbsent).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_primary_owner_changing_during_replace() {
    primary_becomes_non_owner(Op::Replace).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_primary_owner_changing_during_replace_exact() {
    primary_becomes_non_owner(Op::ReplaceExact).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_primary_owner_changing_during_remove() {
    primary_becomes_non_owner(Op::Remove).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_primary_owner_changing_during_remove_exact() {
    primary_becomes_non_owner(Op::RemoveExact).await;
}

/// The primary owner has the backups' acks and is about to commit when the rebalance ends and takes the segment away
/// from it. It must not put the entry into a container whose segment has been removed
/// (`DistributionLogic.commitSingleEntry`).
#[tokio::test(flavor = "multi_thread")]
async fn a_former_owner_does_not_commit() {
    for op in [Op::PutCreate, Op::PutOverwrite, Op::PutMapCreate] {
        let j = Joining::start().await;
        let c = &j.c;
        let key = (0..20_000)
            .map(|i| s(&format!("k{i}")))
            .find(|k| {
                let (from, to) = moves(c, k);
                from[0] == 0 && !to.contains(&0)
            })
            .expect("a key node 0 gives up");
        state_applied(c, j.joiner).await;
        j.insert_previous(&key, op).await;
        let applied = Arc::new(Applied(Gate::new(), AtomicBool::new(false)));
        c.cache(0, CACHE).engine().set_after_apply_hook(Some(applied.clone()));
        let write = op.start(c, 0, &key);
        applied.0.arrived("the primary owner applied the write").await;
        j.finish();
        settled(c, &[0, 1, j.joiner]).await;
        let former = c.cache(0, CACHE).engine().clone();
        eventually("the former owner drops the segment", || former.local_get(&key).is_none()).await;
        applied.0.open();
        assert_eq!(result(write).await, op.returned(), "{op:?}");
        assert_written(c, &[0, 1, j.joiner], &key, op).await;
    }
}

/// `NonTxPrimaryOwnerLeavingTest.doTest`: the primary owner stops before the write reaches it. The originator retries
/// once it has the topology without it, and not before.
async fn primary_leaves(op: Op, originator_learns_late: bool) {
    let c = cluster(3).await;
    let engine = c.cache(0, CACHE).engine().clone();
    let key = (0..).map(|n| s(&format!("k{n}"))).find(|k| engine.owners_of(k).unwrap().0 == c.address(1)).unwrap();
    let left = topology_id(&c, 0) + 1;
    let topologies: Vec<_> = [0, 2].into_iter().map(|n| Topologies::up_to(&c, n, left - 1)).collect();
    let (me, writes) = (c.address(0), Arc::new(Mutex::new(Vec::new())));
    let (sent, primary) = (writes.clone(), c.address(1));
    let held = hold_requests(&c, move |from, to, p| {
        let write = *from == me && matches!(p, CacheRpcPayload::Single(_));
        if write {
            sent.lock().unwrap().push(to.clone());
        }
        write && *to == primary
    });
    let write = op.start(&c, 0, &key);
    held.arrived("the write is sent to its primary owner").await;
    c.stop_cache(1, CACHE).await;
    if !originator_learns_late {
        topologies[0].allow(left);
        on_topology(&c, &[0], left).await;
    }
    held.open();
    if originator_learns_late {
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(*writes.lock().unwrap(), [c.address(1)], "the retry waits for the topology");
        assert!(!write.is_finished());
        topologies[0].allow(left);
        on_topology(&c, &[0], left).await;
    }
    topologies[1].allow(left);
    assert_eq!(result(write).await, value(None));
    topologies.iter().for_each(|t| t.allow(i32::MAX));
    settled(&c, &[0, 2]).await;
    assert_written(&c, &[0, 2], &key, op).await;
}

/// In upstream's `unstable` group.
#[tokio::test(flavor = "multi_thread")]
async fn test_primary_owner_leaving_during_put() {
    primary_leaves(Op::PutCreate, false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_primary_owner_leaving_during_put_if_absent() {
    primary_leaves(Op::PutIfAbsent, false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_primary_owner_leave_during_put_all() {
    primary_leaves(Op::PutMapCreate, false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_primary_owner_leave_during_put_all2() {
    primary_leaves(Op::PutMapCreate, true).await;
}

/// `StateTransferOverwritingValueTest.doTest`: the joiner has looked a write up when the state arrives with the value
/// the write replaces, and commits the write after it.
async fn state_before_the_commit(op: Op) {
    let c = cluster(1).await;
    let key = s("key");
    if let Some(previous) = op.previous() {
        c.cache(0, CACHE).put(&key, &s(previous)).await.unwrap();
    }
    let rebalance = topology_id(&c, 0) + 1;
    let state = hold_requests(&c, |_, _, p| matches!(p, CacheRpcPayload::StateResponse(_)));
    let joiner = c.add_started_node();
    c.nodes.start_node(joiner).await;
    let topologies: Vec<_> = [0, joiner].into_iter().map(|n| Topologies::up_to(&c, n, rebalance)).collect();
    join_started(&c, joiner).await;
    on_topology(&c, &[0, joiner], rebalance).await;
    state.arrived("state is sent").await;

    let applied = Arc::new(Applied(Gate::new(), AtomicBool::new(false)));
    let engine = c.cache(joiner, CACHE).engine().clone();
    engine.set_after_apply_hook(Some(applied.clone()));
    let write = op.start(&c, 0, &key);
    applied.0.arrived("the joiner applies the write").await;
    state.open();
    state_applied(&c, joiner).await;
    assert_eq!(engine.local_get(&key), op.previous().map(s), "{op:?}: the state's value");
    applied.0.open();
    assert_eq!(result(write).await, op.returned(), "{op:?}");
    topologies.iter().for_each(|t| t.allow(i32::MAX));
    settled(&c, &[0, joiner]).await;
    assert_written(&c, &[0, joiner], &key, op).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_state_overtakes_put() {
    state_before_the_commit(Op::PutCreate).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_state_overtakes_put_overwrite() {
    state_before_the_commit(Op::PutOverwrite).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_state_overtakes_put_if_absent() {
    state_before_the_commit(Op::PutIfAbsent).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_state_overtakes_replace() {
    state_before_the_commit(Op::Replace).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_state_overtakes_replace_with_previous_value() {
    state_before_the_commit(Op::ReplaceExact).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_state_overtakes_remove() {
    state_before_the_commit(Op::Remove).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_state_overtakes_remove_with_previous_value() {
    state_before_the_commit(Op::RemoveExact).await;
}
