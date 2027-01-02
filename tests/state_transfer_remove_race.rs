//! A write that reaches a member while it is still receiving state: the member has to end up as the others do,
//! though it does not hold the key yet. `REPL_SYNC`.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::repl::{key_with_primary, s};
use infinispan::cache::testing::ReplCluster;
use infinispan::cache::write_pipeline::{AfterApplyHook, CacheConfig, ExecuteHook};
use infinispan::ch::address::Address;
use infinispan::commands::compute_function::BiFunctionMapper;
use infinispan::commands::metadata::{Expiry, Metadata};
use infinispan::commands::object::{CacheObject, UserValue};
use infinispan::marshall::primitives::PrimitiveValue;
use infinispan::commands::write::{CommandInvocationId, Compute, Remove, RemoveExpired, ValueMatcher, WriteCommand, flags};
use infinispan::marshall::schema::{BiFunction, Schema};
use infinispan::protostream::{Message, TagReader, TagWriter, TypeRef};
use infinispan::topology::support::BoxFuture;
use tokio::sync::watch;

const CACHE: &str = "removals";
const WAIT: Duration = Duration::from_secs(20);

/// The function of a `compute`: appends its text to the value, or removes the entry when the text is empty.
#[derive(Debug)]
struct Append(String);

impl Message for Append {
    const TYPE: TypeRef<'static> = TypeRef::Id(100003);

    fn encode(&self, w: &mut TagWriter) -> infinispan::protostream::Result<()> {
        w.write_string(1, &self.0);
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> infinispan::protostream::Result<Self> {
        let mut text = String::new();
        loop {
            match r.read_tag()? {
                0 => return Ok(Append(text)),
                10 => text = r.read_string()?.into_owned(),
                tag => {
                    r.skip_field(tag)?;
                }
            }
        }
    }
}

impl BiFunction for Append {
    fn apply(&self, _key: &CacheObject, value: Option<&CacheObject>) -> infinispan::marshall::Result<Option<CacheObject>> {
        if self.0.is_empty() {
            return Ok(None);
        }
        let old = match value {
            Some(CacheObject::Primitive(PrimitiveValue::Str(v))) => v.to_string(),
            _ => String::new(),
        };
        Ok(Some(CacheObject::string(&(old + &self.0))))
    }
}

fn config(c: CacheConfig) -> CacheConfig {
    let mut schema = Schema::default();
    schema.bi_function::<Append>().unwrap();
    c.with_schema(Arc::new(schema))
}

/// A gate a test opens once: whoever waits on it goes on from then on.
#[derive(Clone)]
struct Gate(Arc<watch::Sender<bool>>);

impl Gate {
    fn new() -> Self {
        Self(Arc::new(watch::channel(false).0))
    }

    fn open(&self) {
        self.0.send_replace(true);
    }

    async fn wait(&self) {
        let mut open = self.0.subscribe();
        tokio::time::timeout(WAIT, open.wait_for(|open| *open)).await.expect("the gate opens").expect("the gate lives");
    }
}

/// Holds the state on the joiner before it is applied.
struct HoldState {
    arrived: Gate,
    proceed: Gate,
}

impl ExecuteHook for HoldState {
    fn before_state_apply(self: Arc<Self>, _local: &Address, _segment: i32) -> BoxFuture<'static, ()> {
        Box::pin(async move {
            self.arrived.open();
            self.proceed.wait().await;
        })
    }
}

/// Lets the state in between the joiner's look-up of the key and its commit.
struct StateArrivesBeforeCommit {
    cluster: Arc<ReplCluster>,
    node: usize,
    key: CacheObject,
    proceed: Gate,
}

impl AfterApplyHook for StateArrivesBeforeCommit {
    fn after_apply(self: Arc<Self>, local: &Address, _command: &WriteCommand, _origin_local: bool) -> BoxFuture<'static, ()> {
        let joiner = *local == self.cluster.address(self.node);
        Box::pin(async move {
            if !joiner {
                return;
            }
            self.proceed.open();
            let engine = self.cluster.cache(self.node, CACHE).engine().clone();
            tokio::time::timeout(WAIT, async {
                while engine.local_get(&self.key).is_none() {
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            })
            .await
            .expect("the state is applied");
        })
    }
}

/// Node 0 holds `key`; node 1 has joined and received the state that holds it, which is not applied yet.
struct Joining {
    cluster: Arc<ReplCluster>,
    key: CacheObject,
    proceed: Gate,
}

impl Joining {
    async fn new() -> Self {
        let cluster = Arc::new(ReplCluster::start_with(1, &[CACHE], config).await);
        let key = s("k");
        let lifespan = Metadata { expiry: Expiry::Expirable { lifespan: 600_000, max_idle: -1 }, version: None };
        cluster.cache(0, CACHE).put_with_metadata(&key, &s("v"), lifespan).await.unwrap();
        let idx = cluster.add_started_node();
        cluster.nodes.start_node(idx).await;
        let (arrived, proceed) = (Gate::new(), Gate::new());
        let hold = Arc::new(HoldState { arrived: arrived.clone(), proceed: proceed.clone() });
        let cfg = CacheConfig { await_initial_transfer: false, ..config(CacheConfig::new(CACHE)) };
        cluster.start_cache_with_engine_hook(idx, CACHE, cfg, hold).await.expect("joins");
        arrived.wait().await;
        Self { cluster, key, proceed }
    }

    /// Apply the state and let the rebalance finish.
    async fn finish(&self) {
        self.proceed.open();
        self.cluster.nodes.wait_for_no_rebalance(&[0, 1], CACHE, WAIT).await.expect("the rebalance ends");
        self.cluster.wait_for_engines(WAIT).await;
    }

    fn assert_both(&self, expected: Option<CacheObject>) {
        for node in [0, 1] {
            assert_eq!(self.cluster.cache(node, CACHE).engine().local_get(&self.key), expected, "node {node}");
        }
    }

    async fn run(&self, cmd: WriteCommand) {
        let outcome = self.cluster.cache(0, CACHE).engine().execute(cmd).await.unwrap();
        assert!(outcome.successful);
    }

    fn compute(&self, text: &str, compute_if_present: bool) -> WriteCommand {
        compute(&self.cluster, &self.key, text, compute_if_present, 0, 0)
    }
}

fn compute(cluster: &ReplCluster, key: &CacheObject, text: &str, compute_if_present: bool, node: usize, command_flags: i64) -> WriteCommand {
    WriteCommand::Compute(Compute {
        internal_metadata: None,
        key: key.clone(),
        compute_if_present,
        function: BiFunctionMapper::for_default_cache(UserValue::of(&Append(text.into())).unwrap()),
        segment: cluster.cache(node, CACHE).engine().segment_of(key).unwrap(),
        metadata: Some(Metadata::DEFAULT),
        invocation_id: CommandInvocationId::generate(cluster.address(node)),
        flags: command_flags,
        topology_id: -1,
    })
}

#[tokio::test]
async fn a_remove_while_a_member_joins_stays_removed() {
    let j = Joining::new().await;
    assert_eq!(j.cluster.cache(0, CACHE).remove(&j.key).await.unwrap(), Some(s("v")));
    j.finish().await;
    j.assert_both(None);
}

#[tokio::test]
async fn a_conditional_remove_while_a_member_joins_stays_removed() {
    let j = Joining::new().await;
    assert!(j.cluster.cache(0, CACHE).remove_if(&j.key, &s("v")).await.unwrap());
    j.finish().await;
    j.assert_both(None);
}

#[tokio::test]
async fn a_compute_that_removes_while_a_member_joins_stays_removed() {
    let j = Joining::new().await;
    j.run(j.compute("", false)).await;
    j.finish().await;
    j.assert_both(None);
}

#[tokio::test]
async fn a_compute_if_present_that_removes_while_a_member_joins_stays_removed() {
    let j = Joining::new().await;
    j.run(j.compute("", true)).await;
    j.finish().await;
    j.assert_both(None);
}

#[tokio::test]
async fn a_compute_while_a_member_joins_computes_from_the_value_the_others_hold() {
    for compute_if_present in [false, true] {
        let j = Joining::new().await;
        j.run(j.compute("+w", compute_if_present)).await;
        j.finish().await;
        j.assert_both(Some(s("v+w")));
    }
}

#[tokio::test]
async fn an_expiration_while_a_member_joins_stays_removed() {
    let j = Joining::new().await;
    let segment = j.cluster.cache(0, CACHE).engine().segment_of(&j.key).unwrap();
    j.run(WriteCommand::RemoveExpired(RemoveExpired {
        internal_metadata: None,
        key: j.key.clone(),
        value: s("v"),
        lifespan: None,
        max_idle: false,
        segment,
        flags: 0,
        invocation_id: CommandInvocationId::generate(j.cluster.address(0)),
        topology_id: -1,
    }))
    .await;
    j.finish().await;
    j.assert_both(None);
}

#[tokio::test]
async fn state_applied_between_a_remove_and_its_commit_does_not_bring_the_entry_back() {
    let j = Joining::new().await;
    let hook = Arc::new(StateArrivesBeforeCommit { cluster: j.cluster.clone(), node: 1, key: j.key.clone(), proceed: j.proceed.clone() });
    let engine = j.cluster.cache(1, CACHE).engine().clone();
    engine.set_after_apply_hook(Some(hook));
    j.cluster.cache(0, CACHE).remove(&j.key).await.unwrap();
    engine.set_after_apply_hook(None);
    j.finish().await;
    j.assert_both(None);
}

// A retried command finds nothing on a primary that applied the first attempt as a backup. The other owners may
// not have seen that attempt. Evicting the primary's copy leaves the cluster in that state.

/// Two members holding `key` on node 1 only, node 0 being its primary.
async fn applied_on_the_primary_only() -> (ReplCluster, CacheObject) {
    let c = ReplCluster::start_with(2, &[CACHE], config).await;
    let key = key_with_primary(&c, CACHE, 0);
    c.cache(0, CACHE).put(&key, &s("v")).await.unwrap();
    assert!(c.cache(0, CACHE).evict(&key));
    assert_eq!(c.cache(1, CACHE).engine().local_get(&key), Some(s("v")));
    (c, key)
}

fn remove_retried(c: &ReplCluster, key: &CacheObject, expected: CacheObject, matcher: ValueMatcher) -> WriteCommand {
    WriteCommand::Remove(Remove {
        internal_metadata: None,
        key: key.clone(),
        value: expected,
        return_entry: false,
        segment: c.cache(0, CACHE).engine().segment_of(key).unwrap(),
        metadata: None,
        flags: flags::COMMAND_RETRY,
        value_matcher: matcher,
        invocation_id: CommandInvocationId::generate(c.address(1)),
        topology_id: -1,
    })
}

#[tokio::test]
async fn a_retried_removal_reaches_every_owner() {
    // from the primary (node 0) and from another member (node 1), which forwards to it
    for originator in [0, 1] {
        for case in ["remove", "remove_if", "compute", "compute_if_present"] {
            let (c, key) = applied_on_the_primary_only().await;
            let cmd = match case {
                "remove" => remove_retried(&c, &key, CacheObject::Null, ValueMatcher::MatchAlways),
                "remove_if" => remove_retried(&c, &key, s("v"), ValueMatcher::MatchExpectedOrNew),
                _ => compute(&c, &key, "", case == "compute_if_present", originator, flags::COMMAND_RETRY),
            };
            c.cache(originator, CACHE).engine().execute(cmd).await.unwrap();
            assert_eq!(c.cache(1, CACHE).engine().local_get(&key), None, "{case} from node {originator}");
        }
    }
}

// A split and its merge, with the default merge policy (none): the larger partition's topology wins, and the other
// member rejoins with an empty container. Java keeps that member's entries (`docs/behaviour-15.md`); here a key the
// majority removed must not survive on it.
#[tokio::test]
async fn a_member_merged_back_drops_what_the_majority_removed() {
    let c = ReplCluster::start(3, &[CACHE]).await;
    for k in ["k1", "k2"] {
        c.cache(0, CACHE).put(&s(k), &s("v")).await.unwrap();
    }
    c.nodes.install_view(&[0, 1], false);
    c.nodes.install_view(&[2], false);
    c.nodes.wait_for_no_rebalance(&[0, 1], CACHE, WAIT).await.expect("the majority settles");
    c.nodes.wait_for_no_rebalance(&[2], CACHE, WAIT).await.expect("the minority settles");
    c.wait_for_engines(WAIT).await;
    c.cache(0, CACHE).remove(&s("k1")).await.unwrap();
    // written where the majority does not see it
    c.cache(2, CACHE).put(&s("minority"), &s("v")).await.unwrap();
    c.nodes.install_view(&[0, 1, 2], true);
    c.nodes.wait_for_no_rebalance(&[0, 1, 2], CACHE, WAIT).await.expect("the merge settles");
    c.wait_for_engines(WAIT).await;

    for node in [0, 1, 2] {
        let held = ["k1", "k2", "minority"].map(|k| c.cache(node, CACHE).engine().local_get(&s(k)).is_some());
        assert_eq!(held, [false, true, false], "node {node}");
    }
}
