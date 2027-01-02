//! A compute while a member joins a `DIST_SYNC` cache. The joiner is a backup owner before it holds the segment. In
//! Infinispan 15.0.19 it gets the function and asks a read owner for the value to run it on (`ComputeCommand.loadType`
//! is `OWNER`), but the primary owner commits without waiting for the backups, so the joiner may be told the new
//! value and apply the function a second time. State transfer never mends the entry: a write during the transfer
//! outranks the state. This port's primary owner sends such a backup the result instead.

use std::borrow::Cow;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use infinispan::cache::testing::{Intercepted, ReplCluster, RpcInterceptor};
use infinispan::cache::write_pipeline::{CacheConfig, ExecuteHook};
use infinispan::ch::address::Address;
use infinispan::commands::compute_function::BiFunctionMapper;
use infinispan::commands::object::{CacheObject, UserValue};
use infinispan::commands::rpc::{CacheRpcCommand, CacheRpcPayload};
use infinispan::commands::triangle::BackupOperation;
use infinispan::commands::write::{Compute, CommandInvocationId, WriteCommand, flags};
use infinispan::marshall::schema::{BiFunction, Schema};
use infinispan::protostream::{self, Message, TagReader, TagWriter, TypeRef};
use infinispan::topology::support::BoxFuture;
use tokio::sync::watch;

mod common_dist_cache;
use common_dist_cache::*;

/// Appends `+` to the value; removes the entry when the value is `drop`.
struct Append;

impl Message for Append {
    const TYPE: TypeRef<'static> = TypeRef::Id(100_003);

    fn encode(&self, _w: &mut TagWriter) -> protostream::Result<()> {
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> protostream::Result<Self> {
        loop {
            match r.read_tag()? {
                0 => return Ok(Append),
                tag => _ = r.skip_field(tag)?,
            }
        }
    }
}

impl BiFunction for Append {
    fn apply(&self, _key: &CacheObject, value: Option<&CacheObject>) -> infinispan::marshall::Result<Option<CacheObject>> {
        let value = value.map(|v| Cow::from(v.as_str().unwrap().to_owned())).unwrap_or_default();
        Ok((value != "drop").then(|| s(&format!("{value}+"))))
    }
}

fn append() -> UserValue {
    UserValue::of(&Append).unwrap()
}

/// Keeps the joiner's state from being applied until opened.
struct HoldState(watch::Sender<bool>);

impl ExecuteHook for HoldState {
    fn before_state_apply(self: Arc<Self>, _local: &Address, _segment: i32) -> BoxFuture<'static, ()> {
        Box::pin(async move { _ = self.0.subscribe().wait_for(|v| *v).await })
    }
}

/// Holds what the joiner asks for until the primary owner has answered the write, and records the backups' operations.
struct AnswersFirst {
    joiner: Address,
    primary: Address,
    answered: watch::Sender<bool>,
    asked: AtomicUsize,
    backups: Mutex<Vec<&'static str>>,
}

impl RpcInterceptor for AnswersFirst {
    fn intercept(&self, from: &Address, to: &Address, command: &CacheRpcCommand) -> BoxFuture<'static, Intercepted> {
        if *to == self.joiner && let CacheRpcPayload::BackupWrite(b) = &command.payload {
            self.backups.lock().unwrap().push(match b.operation {
                BackupOperation::Compute { .. } => "compute",
                BackupOperation::Write { .. } => "write",
                BackupOperation::Remove { .. } => "remove",
                _ => "other",
            });
        }
        let get = *from == self.joiner && matches!(command.payload, CacheRpcPayload::ClusteredGet(_));
        let mut answered = self.answered.subscribe();
        if get {
            self.asked.fetch_add(1, Ordering::SeqCst);
        }
        Box::pin(async move {
            if get {
                _ = answered.wait_for(|v| *v).await;
            }
            Intercepted::Deliver
        })
    }

    fn after(&self, _from: &Address, to: &Address, command: &CacheRpcCommand) -> BoxFuture<'static, ()> {
        if *to == self.primary && matches!(command.payload, CacheRpcPayload::Single(_)) {
            self.answered.send_replace(true);
        }
        Box::pin(async {})
    }
}

struct Joining {
    c: Arc<ReplCluster>,
    joiner: usize,
    state: Arc<HoldState>,
    key: CacheObject,
}

fn configure(c: CacheConfig) -> CacheConfig {
    let mut schema = Schema::default();
    schema.bi_function::<Append>().unwrap();
    CacheConfig { await_initial_transfer: false, ..c }.with_schema(Arc::new(schema)).distributed(2)
}

/// Two members, and a third that joins and becomes an owner of `key`, which holds `value` and whose primary owner is
/// node 0. The joiner's state is held.
async fn joining(value: &str) -> Joining {
    let c = Arc::new(ReplCluster::start_with(2, &[CACHE], configure).await);
    for i in 0..256 {
        c.cache(0, CACHE).put(&s(&format!("k{i}")), &s(value)).await.unwrap();
    }
    let state = Arc::new(HoldState(watch::channel(false).0));
    let joiner = c.add_started_node();
    c.nodes.start_node(joiner).await;
    c.start_cache_with_engine_hook(joiner, CACHE, configure(CacheConfig::new(CACHE)), state.clone()).await.expect("joined");
    eventually("the rebalance begins", || c.nodes.cache_topology(0, CACHE).is_some_and(|t| t.pending_ch.is_some())).await;
    c.wait_for_engines(Duration::from_secs(20)).await;
    let engine = c.cache(0, CACHE).engine().clone();
    let key = (0..256)
        .map(|i| s(&format!("k{i}")))
        .find(|k| {
            let (primary, owners) = engine.owners_of(k).unwrap();
            primary == c.address(0) && owners.contains(&c.address(joiner))
        })
        .expect("a key the joiner gains");
    Joining { c, joiner, state, key }
}

impl Joining {
    fn watch(&self) -> Arc<AnswersFirst> {
        let w = Arc::new(AnswersFirst {
            joiner: self.c.address(self.joiner),
            primary: self.c.address(0),
            answered: watch::channel(false).0,
            asked: AtomicUsize::new(0),
            backups: Mutex::default(),
        });
        self.c.set_interceptor(Some(w.clone()));
        w
    }

    fn held(&self, node: usize) -> Option<CacheObject> {
        self.c.cache(node, CACHE).engine().local_get(&self.key)
    }

    /// Every write owner holds `value`, now and when the joiner has its state.
    async fn ends_with(&self, value: Option<&str>) {
        let value = value.map(s);
        for node in owners(&self.c, 0, &self.key) {
            assert_eq!(self.held(node), value, "node {node}, the joiner is {}", self.joiner);
        }
        self.state.0.send_replace(true);
        self.c.nodes.wait_for_no_rebalance(&[0, 1, self.joiner], CACHE, Duration::from_secs(20)).await.unwrap();
        self.c.wait_for_engines(Duration::from_secs(20)).await;
        for node in owners(&self.c, 0, &self.key) {
            assert_eq!(self.held(node), value, "node {node} after the rebalance, the joiner is {}", self.joiner);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_joiner_applies_a_compute_once() {
    let j = joining("v").await;
    let watch = j.watch();
    let cache = j.c.cache(1, CACHE);
    assert_eq!(cache.compute(&j.key, append()).await.unwrap(), Some(s("v+")));
    assert_eq!(cache.compute_if_present(&j.key, append()).await.unwrap(), Some(s("v++")));
    assert_eq!(*watch.backups.lock().unwrap(), ["write", "write"]);
    j.ends_with(Some("v++")).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_compute_that_removes_reaches_a_joiner_as_a_removal() {
    let j = joining("drop").await;
    let watch = j.watch();
    assert_eq!(j.c.cache(1, CACHE).compute(&j.key, append()).await.unwrap(), None);
    assert_eq!(*watch.backups.lock().unwrap(), ["remove"]);
    j.ends_with(None).await;
}

/// The function a Java primary owner sends a joiner that an earlier write of the rebalance already gave the value: the
/// joiner runs it on that. Java asks an owner here too, and may be told the function's own result.
#[tokio::test(flavor = "multi_thread")]
async fn a_joiner_that_holds_the_entry_computes_from_it() {
    let j = joining("old").await;
    j.c.cache(1, CACHE).put(&j.key, &s("v")).await.unwrap();
    let watch = j.watch();
    let (from, engine) = (j.c.address(0), j.c.cache(j.joiner, CACHE).engine().clone());
    let compute = WriteCommand::Compute(Compute {
        key: j.key.clone(),
        compute_if_present: false,
        function: BiFunctionMapper::for_default_cache(append()),
        segment: engine.segment_of(&j.key).unwrap(),
        metadata: None,
        invocation_id: CommandInvocationId::generate(j.c.address(1)),
        flags: flags::IGNORE_RETURN_VALUES,
        topology_id: engine.topology_id().unwrap(),
        internal_metadata: None,
    });
    // the one number of the segment's order after the put's
    let backup = infinispan::commands::triangle::BackupWrite::from_command(&compute, 2).unwrap();
    let request = CacheRpcCommand { cache_name: CACHE.into(), payload: CacheRpcPayload::BackupWrite(backup) }.to_bytes();
    engine.handle_rpc_from(Some(&from), &request).await.unwrap();
    assert_eq!(j.held(j.joiner), Some(s("v+")));
    assert_eq!(watch.asked.load(Ordering::SeqCst), 0);
}

/// The first attempt reached one backup and not the other, and the function runs again: every owner ends with the value
/// the writer is told. In Java each runs the function on what it holds.
#[tokio::test(flavor = "multi_thread")]
async fn a_retried_compute_leaves_one_value_on_every_owner() {
    let c = ReplCluster::start_with(3, &[CACHE], |c| configure(c).distributed(3)).await;
    let key = s("k");
    c.cache(0, CACHE).put(&key, &s("v")).await.unwrap();
    let (primary, _) = c.cache(0, CACHE).engine().owners_of(&key).unwrap();
    let primary = c.index_of(&primary);
    let engine = c.cache(primary, CACHE).engine().clone();
    let (ahead, other) = ((primary + 1) % 3, (primary + 2) % 3);
    let value = infinispan::cache::write_pipeline::CacheEngine::local_get;
    c.cache(ahead, CACHE).with_flags(flags::CACHE_MODE_LOCAL).put(&key, &s("v+")).await.unwrap();
    let retry = WriteCommand::Compute(Compute {
        key: key.clone(),
        compute_if_present: false,
        function: BiFunctionMapper::for_default_cache(append()),
        segment: engine.segment_of(&key).unwrap(),
        metadata: None,
        invocation_id: CommandInvocationId::generate(c.address(other)),
        flags: flags::COMMAND_RETRY,
        topology_id: engine.topology_id().unwrap(),
        internal_metadata: None,
    });
    engine.handle_rpc_from(Some(&c.address(other)), &CacheRpcCommand::single(CACHE, retry).to_bytes()).await.unwrap();
    for node in [primary, ahead, other] {
        let engine = c.cache(node, CACHE).engine().clone();
        eventually("every owner holds the primary's result", || value(&engine, &key) == Some(s("v+"))).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    for node in [primary, ahead, other] {
        assert_eq!(value(c.cache(node, CACHE).engine(), &key), Some(s("v+")), "node {node}");
    }
}
