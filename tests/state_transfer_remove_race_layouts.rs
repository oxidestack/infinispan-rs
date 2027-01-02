//! A removal that reaches a joining member while the state holding the removed entry is on its way to it: the member
//! looks the key up, finds nothing to remove, the state puts the entry, and only then the removal commits. Infinispan
//! commits the removal of a missing key (`CallInterceptor.visitRemoveCommand` marks the entry removed), so the order
//! of the two does not matter. Each test holds the messages in that order instead of hoping for it. A member receives
//! state when it joins and when another member leaves and its segments move to it.

use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use infinispan::cache::encoder_cache::Cache;
use infinispan::cache::testing::{Intercepted, ReplCluster, RpcInterceptor};
use infinispan::cache::time_service::ControlledTimeService;
use infinispan::cache::write_pipeline::{AfterApplyHook, CacheConfig, ExecuteHook};
use infinispan::ch::address::Address;
use infinispan::commands::object::{CacheObject, UserValue};
use infinispan::commands::rpc::{CacheRpcCommand, CacheRpcPayload};
use infinispan::commands::write::WriteCommand;
use infinispan::marshall::schema::{BiFunction, Schema};
use infinispan::protostream::{self, Message, TagReader, TagWriter, TypeRef};
use infinispan::topology::support::BoxFuture;
use tokio::sync::watch;

mod common_dist_cache;
use common_dist_cache::*;

/// A function that returns no value: a compute with it removes the entry.
struct Nothing;

impl Message for Nothing {
    const TYPE: TypeRef<'static> = TypeRef::Id(100_003);

    fn encode(&self, _w: &mut TagWriter) -> protostream::Result<()> {
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> protostream::Result<Self> {
        loop {
            match r.read_tag()? {
                0 => return Ok(Nothing),
                tag => _ = r.skip_field(tag)?,
            }
        }
    }
}

impl BiFunction for Nothing {
    fn apply(&self, _key: &CacheObject, _value: Option<&CacheObject>) -> infinispan::marshall::Result<Option<CacheObject>> {
        Ok(None)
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
        self.open.subscribe().wait_for(|v| *v).await.unwrap();
    }

    async fn arrived(&self) {
        tokio::time::timeout(Duration::from_secs(10), self.arrived.subscribe().wait_for(|v| *v)).await.expect("arrived").unwrap();
    }

    fn open(&self) {
        self.open.send_replace(true);
    }
}

/// Holds the first chunk of state the joiner is about to apply and remembers its segment.
struct HoldState {
    gate: Arc<Gate>,
    segment: AtomicI32,
}

impl ExecuteHook for HoldState {
    fn before_state_apply(self: Arc<Self>, _local: &Address, segment: i32) -> BoxFuture<'static, ()> {
        let _ = self.segment.compare_exchange(-1, segment, Ordering::SeqCst, Ordering::SeqCst);
        Box::pin(async move { self.gate.hold().await })
    }
}

/// Holds the write of `key` on the joiner after it was applied there and before it is committed.
struct HoldWrite {
    gate: Arc<Gate>,
    key: CacheObject,
    held: AtomicBool,
}

impl AfterApplyHook for HoldWrite {
    fn after_apply(self: Arc<Self>, _local: &Address, command: &WriteCommand, _origin_local: bool) -> BoxFuture<'static, ()> {
        let hit = command.key() == Some(&self.key) && !self.held.swap(true, Ordering::SeqCst);
        Box::pin(async move {
            if hit {
                self.gate.hold().await;
            }
        })
    }
}

/// How a member comes to receive state.
#[derive(Clone, Copy, PartialEq)]
enum Change {
    /// A third member joins two, and receives.
    Join,
    /// The third of three members dies, and the second receives what it now owns.
    Leave,
}

#[derive(Clone, Copy, PartialEq)]
enum Op {
    Remove,
    RemoveIf,
    Replace,
    Compute,
    ComputeIfPresent,
    Expire,
}

const LIFESPAN: Duration = Duration::from_secs(60);

/// `owners` is `None` for a `REPL_SYNC` cache, else the owners of a `DIST_SYNC` one.
async fn race(owners: Option<i32>, change: Change, op: Op) {
    let mut schema = Schema::default();
    schema.bi_function::<Nothing>().unwrap();
    let schema = Arc::new(schema);
    let configure = move |c: CacheConfig| {
        let c = CacheConfig { num_segments: 8, await_initial_transfer: false, ..c }.with_schema(schema.clone());
        match owners {
            Some(n) => c.distributed(n),
            None => c,
        }
    };
    let members = if change == Change::Join { 2 } else { 3 };
    let c = Arc::new(ReplCluster::start_with(members, &[CACHE], &configure).await);
    let ts = Arc::new(ControlledTimeService::new());
    for node in 0..members {
        c.set_time_service(node, ts.clone());
    }
    let keys: Vec<CacheObject> = (0..64).map(|i| s(&format!("k{i}"))).collect();
    for key in &keys {
        c.cache(0, CACHE).put_with_lifespan(key, &s("old"), LIFESPAN).await.unwrap();
    }

    let state = Arc::new(HoldState { gate: Gate::new(), segment: AtomicI32::new(-1) });
    let (receiver, nodes) = match change {
        Change::Join => {
            let joiner = c.add_started_node();
            c.nodes.start_node(joiner).await;
            c.start_cache_with_engine_hook(joiner, CACHE, configure(CacheConfig::new(CACHE)), state.clone()).await.expect("joined");
            c.set_time_service(joiner, ts.clone());
            (joiner, vec![0, 1, 2])
        }
        Change::Leave => {
            c.cache(1, CACHE).engine().set_execute_hook(Some(state.clone()));
            c.kill_node(2);
            (1, vec![0, 1])
        }
    };
    state.gate.arrived().await;
    let cache: Cache = c.cache(receiver, CACHE);
    let segment = state.segment.load(Ordering::SeqCst);
    let key = keys.iter().find(|k| cache.engine().segment_of(k).unwrap() == segment).expect("a key of the held segment").clone();

    let write = Arc::new(HoldWrite { gate: Gate::new(), key: key.clone(), held: AtomicBool::new(false) });
    cache.engine().set_after_apply_hook(Some(write.clone()));
    let (c2, k2) = (c.clone(), key.clone());
    let primary = c.index_of(&c.cache(0, CACHE).engine().owners_of(&key).unwrap().0);
    if op == Op::Expire {
        ts.advance(LIFESPAN.as_millis() as i64 + 1);
    }
    let running = tokio::spawn(async move {
        let cache = c2.cache(0, CACHE);
        match op {
            Op::Remove => _ = cache.remove(&k2).await.unwrap(),
            Op::RemoveIf => assert!(cache.remove_if(&k2, &s("old")).await.unwrap()),
            Op::Replace => _ = cache.replace(&k2, &s("new")).await.unwrap(),
            Op::Compute => _ = cache.compute(&k2, UserValue::of(&Nothing).unwrap()).await.unwrap(),
            Op::ComputeIfPresent => _ = cache.compute_if_present(&k2, UserValue::of(&Nothing).unwrap()).await.unwrap(),
            // a read of an expired entry on its primary starts the removal
            Op::Expire => assert_eq!(c2.cache(primary, CACHE).get(&k2).await.unwrap(), None),
        }
    });

    // the write has looked the key up on the receiving member, which does not hold it yet
    write.gate.arrived().await;
    state.gate.open();
    eventually("the state is applied", || cache.engine().container.peek_including_expired(&key).is_some()).await;
    write.gate.open();
    running.await.unwrap();

    c.nodes.wait_for_no_rebalance(&nodes, CACHE, Duration::from_secs(20)).await.unwrap();
    c.wait_for_engines(Duration::from_secs(20)).await;
    let write_owners = common_dist_cache::owners(&c, 0, &key);
    for node in nodes {
        let engine = c.cache(node, CACHE).engine().clone();
        if op == Op::Replace {
            assert_eq!(engine.local_get(&key), write_owners.contains(&node).then(|| s("new")), "node {node}");
        } else {
            eventually("the removed entry is gone from every node", || engine.container.peek_including_expired(&key).is_none()).await;
        }
    }
}

macro_rules! races {
    ($($module:ident: $owners:expr, $change:expr);*) => {$(
        mod $module {
            use super::*;

            #[tokio::test(flavor = "multi_thread")]
            async fn remove() {
                race($owners, $change, Op::Remove).await;
            }
            #[tokio::test(flavor = "multi_thread")]
            async fn remove_if() {
                race($owners, $change, Op::RemoveIf).await;
            }
            #[tokio::test(flavor = "multi_thread")]
            async fn replace() {
                race($owners, $change, Op::Replace).await;
            }
            #[tokio::test(flavor = "multi_thread")]
            async fn compute() {
                race($owners, $change, Op::Compute).await;
            }
            #[tokio::test(flavor = "multi_thread")]
            async fn compute_if_present() {
                race($owners, $change, Op::ComputeIfPresent).await;
            }
            #[tokio::test(flavor = "multi_thread")]
            async fn expiration() {
                race($owners, $change, Op::Expire).await;
            }
        }
    )*};
}

// With one owner the segments of a member that dies go with it, and a `REPL_SYNC` member already holds everything:
// neither moves state on a leave.
races!(
    repl_sync: None, Change::Join;
    one_owner: Some(1), Change::Join;
    two_owners: Some(2), Change::Join;
    two_owners_leave: Some(2), Change::Leave
);

/// Reports what leaves the first member for the second or the joiner, and holds the first write to the second.
struct HoldBackup {
    primary: Address,
    second: Address,
    joiner: Address,
    held: Arc<Gate>,
    taken: AtomicBool,
    joiner_applied: Arc<Gate>,
}

fn is_write(command: &CacheRpcCommand) -> bool {
    matches!(&command.payload, CacheRpcPayload::BackupWrite(_) | CacheRpcPayload::Single(WriteCommand::Remove(_) | WriteCommand::Compute(_)))
}

impl RpcInterceptor for HoldBackup {
    fn intercept(&self, from: &Address, to: &Address, command: &CacheRpcCommand) -> BoxFuture<'static, Intercepted> {
        let hold = (*from == self.primary && *to == self.second && is_write(command) && !self.taken.swap(true, Ordering::SeqCst)).then(|| self.held.clone());
        Box::pin(async move {
            if let Some(gate) = hold {
                gate.hold().await;
            }
            Intercepted::Deliver
        })
    }

    fn after(&self, from: &Address, to: &Address, command: &CacheRpcCommand) -> BoxFuture<'static, ()> {
        if *from == self.primary && *to == self.joiner && is_write(command) {
            self.joiner_applied.arrived.send_replace(true);
        }
        Box::pin(async {})
    }
}

/// The removal is applied by the joiner as a backup and refused by another backup, which is in a newer topology by then,
/// so it is run again. The joiner has become the primary owner and holds nothing to remove; the members that refused
/// the first attempt, or never committed it, still hold the entry, so the removal is sent to them all the same.
async fn retried_on_a_new_primary(owners: Option<i32>, op: Op) {
    let mut schema = Schema::default();
    schema.bi_function::<Nothing>().unwrap();
    let schema = Arc::new(schema);
    let configure = move |c: CacheConfig| {
        let c = CacheConfig { await_initial_transfer: false, ..c }.with_schema(schema.clone());
        match owners {
            Some(n) => c.distributed(n),
            None => c,
        }
    };
    let c = Arc::new(ReplCluster::start_with(2, &[CACHE], &configure).await);
    let keys: Vec<CacheObject> = (0..256).map(|i| s(&format!("k{i}"))).collect();
    for key in &keys {
        c.cache(0, CACHE).put(key, &s("old")).await.unwrap();
    }

    // the state is held, so the rebalance stays in its first phase and the next consistent hash is known
    let state = Arc::new(HoldState { gate: Gate::new(), segment: AtomicI32::new(-1) });
    let joiner = c.add_started_node();
    c.nodes.start_node(joiner).await;
    c.start_cache_with_engine_hook(joiner, CACHE, configure(CacheConfig::new(CACHE)), state.clone()).await.expect("joined");
    state.gate.arrived().await;
    c.wait_for_engines(Duration::from_secs(20)).await;
    let topology = c.nodes.cache_topology(0, CACHE).unwrap();
    let (current, pending) = (topology.current_ch.unwrap(), topology.pending_ch.unwrap());
    let engine = c.cache(0, CACHE).engine().clone();
    let key = keys
        .iter()
        .find(|k| {
            let segment = engine.segment_of(k).unwrap() as usize;
            *current.locate_primary_owner_for_segment(segment) == c.address(0)
                && *pending.locate_primary_owner_for_segment(segment) == c.address(joiner)
                && pending.locate_owners_for_segment(segment).contains(&c.address(1))
        })
        .expect("a key whose primary moves to the joiner")
        .clone();

    let hold = Arc::new(HoldBackup {
        primary: c.address(0),
        second: c.address(1),
        joiner: c.address(joiner),
        held: Gate::new(),
        taken: AtomicBool::new(false),
        joiner_applied: Gate::new(),
    });
    c.set_interceptor(Some(hold.clone()));
    // a DIST_SYNC write sends backups to nobody from an originator that is its primary: the joiner originates it
    let originator = if owners.is_some() { joiner } else { 0 };
    let (c2, k2) = (c.clone(), key.clone());
    let running = tokio::spawn(async move {
        let cache = c2.cache(originator, CACHE);
        match op {
            Op::Remove => _ = cache.remove(&k2).await.unwrap(),
            Op::ComputeIfPresent => _ = cache.compute_if_present(&k2, UserValue::of(&Nothing).unwrap()).await.unwrap(),
            _ => unreachable!(),
        }
    });
    hold.held.arrived().await;
    hold.joiner_applied.arrived().await;
    state.gate.open();
    c.nodes.wait_for_no_rebalance(&[0, 1, joiner], CACHE, Duration::from_secs(20)).await.unwrap();
    c.wait_for_engines(Duration::from_secs(20)).await;
    hold.held.open();
    running.await.unwrap();

    for node in [0, 1, joiner] {
        let engine = c.cache(node, CACHE).engine().clone();
        eventually("the removed entry is gone from every node", || engine.container.peek_including_expired(&key).is_none()).await;
    }
}

mod retried {
    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn repl_sync_remove() {
        retried_on_a_new_primary(None, Op::Remove).await;
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn repl_sync_compute_if_present() {
        retried_on_a_new_primary(None, Op::ComputeIfPresent).await;
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn dist_sync_remove() {
        retried_on_a_new_primary(Some(2), Op::Remove).await;
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn dist_sync_compute_if_present() {
        retried_on_a_new_primary(Some(2), Op::ComputeIfPresent).await;
    }
}
