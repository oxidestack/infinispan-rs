//! Upstream's cluster executor tests (`core/manager/*ClusterExecutor*Test`, 15.0.19.Final) over an in-memory
//! transport that marshals every command and answer, and cases upstream has no test for.
//!
//! `SingleClusterExecutorTest` is `AllClusterExecutorTest` run with one member, local or remote: each test here runs
//! the three executors.

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use infinispan::cache::cluster_node::ClusterNode;
use infinispan::ch::address::Address;
use infinispan::commands::object::CacheObject;
use infinispan::manager::{CacheManager, ClusterExecutionPolicy, ClusterExecutor, CommandTransport};
use infinispan::marshall::primitives::PrimitiveValue;
use infinispan::marshall::schema::{ManagerFunction, Runnable, Schema};
use infinispan::protostream::{self, Message, TagReader, TagWriter, TypeRef};
use infinispan::remoting::transport::TransportTopology;
use infinispan::topology::messages::{ExceptionKind, Response, TIMEOUT_EXCEPTION, Throwable};
use infinispan::topology::support::BoxFuture;
use infinispan::topology::transport::{RemoteError, TopologyTransport};
use infinispan::topology::wire::ObjectInput;
use jgroups::wire::address::Address as JAddress;

/// What the operations of one test share, as Java's lambdas capture it.
#[derive(Default)]
struct Shared {
    invocations: AtomicUsize,
    failures_left: AtomicUsize,
    gate: Mutex<bool>,
    opened: Condvar,
}

impl Shared {
    fn open(&self) {
        *self.gate.lock().unwrap() = true;
        self.opened.notify_all();
    }

    /// Blocks until the gate opens, at most 10 s.
    fn pass(&self) {
        let gate = self.gate.lock().unwrap();
        drop(self.opened.wait_timeout_while(gate, Duration::from_secs(10), |open| !*open).unwrap());
    }
}

/// `siteId`, `rackId` and `machineId` of a node's transport configuration, joined.
struct Place(String);

fn shared(m: &CacheManager) -> Arc<Shared> {
    m.component::<Shared>().expect("registered on every node")
}

fn test_exception() -> Throwable {
    Throwable::new(ExceptionKind::Generic("org.infinispan.commons.test.TestException".into()), None)
}

macro_rules! operation {
    ($name:ident, $id:literal) => {
        struct $name;

        impl Message for $name {
            const TYPE: TypeRef<'static> = TypeRef::Id($id);

            fn encode(&self, _w: &mut TagWriter) -> protostream::Result<()> {
                Ok(())
            }

            fn decode(r: &mut TagReader<'_>) -> protostream::Result<Self> {
                loop {
                    match r.read_tag()? {
                        0 => return Ok($name),
                        tag => _ = r.skip_field(tag)?,
                    }
                }
            }
        }
    };
}

macro_rules! runnable {
    ($name:ident, $id:literal, |$m:ident| $body:expr) => {
        operation!($name, $id);

        impl Runnable for $name {
            fn run(&self, $m: &CacheManager) -> Result<(), Throwable> {
                $body
            }
        }
    };
}

macro_rules! function {
    ($name:ident, $id:literal, |$m:ident| $body:expr) => {
        operation!($name, $id);

        impl ManagerFunction for $name {
            fn apply(&self, $m: &CacheManager) -> Result<CacheObject, Throwable> {
                $body
            }
        }
    };
}

runnable!(Increment, 200001, |m| {
    shared(m).invocations.fetch_add(1, Ordering::SeqCst);
    Ok(())
});
runnable!(Throws, 200002, |_m| Err(test_exception()));
runnable!(Blocks, 200003, |m| {
    shared(m).pass();
    Ok(())
});
runnable!(FailsAFewTimes, 200004, |m| {
    match shared(m).failures_left.fetch_sub(1, Ordering::SeqCst) {
        1 => Ok(()),
        _ => Err(test_exception()),
    }
});
runnable!(Panics, 200005, |_m| panic!("a panic of the application's code"));
runnable!(Occupies, 200006, |m| {
    shared(m).invocations.fetch_add(1, Ordering::SeqCst);
    shared(m).pass();
    Ok(())
});
function!(WhoAmI, 200011, |m| Ok(CacheObject::string(&format!("{:?}", m.address()))));
function!(ThrowsFunction, 200012, |_m| Err(test_exception()));
function!(BlocksFunction, 200013, |m| {
    shared(m).pass();
    Ok(CacheObject::Null)
});
function!(Nothing, 200014, |_m| Ok(CacheObject::Null));
function!(Where, 200015, |m| Ok(CacheObject::string(&m.component::<Place>().expect("a placed node").0)));
function!(PanicsFunction, 200016, |_m| panic!("a panic of the application's code"));

fn schema() -> Arc<Schema> {
    let mut s = Schema::default();
    s.runnable::<Increment>().unwrap();
    s.runnable::<Throws>().unwrap();
    s.runnable::<Blocks>().unwrap();
    s.runnable::<FailsAFewTimes>().unwrap();
    s.runnable::<Panics>().unwrap();
    s.runnable::<Occupies>().unwrap();
    s.manager_function::<WhoAmI>().unwrap();
    s.manager_function::<ThrowsFunction>().unwrap();
    s.manager_function::<BlocksFunction>().unwrap();
    s.manager_function::<Nothing>().unwrap();
    s.manager_function::<Where>().unwrap();
    s.manager_function::<PanicsFunction>().unwrap();
    Arc::new(s)
}

/// The members of one in-memory view.
struct Network {
    managers: Vec<Arc<CacheManager>>,
    addresses: Vec<Address>,
}

struct Node {
    me: usize,
    network: Arc<Network>,
}

impl CommandTransport for Node {
    fn address(&self) -> Address {
        self.network.addresses[self.me].clone()
    }

    fn view_id(&self) -> i32 {
        1
    }

    fn members(&self) -> Vec<Address> {
        self.network.addresses.clone()
    }

    fn with_view(&self, _view_id: i32) -> BoxFuture<'static, ()> {
        Box::pin(std::future::pending())
    }

    fn invoke(&self, target: &Address, request: Vec<u8>, timeout: Duration) -> BoxFuture<'static, Result<Option<Response>, RemoteError>> {
        let i = self.network.addresses.iter().position(|a| a == target).expect("a member");
        let manager = self.network.managers[i].clone();
        let task = tokio::spawn(async move { manager.handle_command(&request).await });
        Box::pin(async move {
            let bytes = tokio::time::timeout(timeout, task).await.map_err(|_| RemoteError::Timeout)?.expect("handled");
            if bytes == [0] {
                return Ok(None);
            }
            ObjectInput::new(&bytes).read_response().map(Some).map_err(|e| RemoteError::Other(e.to_string()))
        })
    }

    fn send(&self, target: &Address, request: Vec<u8>) {
        drop(self.invoke(target, request, Duration::from_secs(10)));
    }
}

/// A cluster of nodes, or one node that is not clustered.
struct Cluster {
    network: Arc<Network>,
    clustered: bool,
    shared: Arc<Shared>,
}

impl Cluster {
    fn with_addresses(addresses: Vec<Address>) -> Self {
        Self::start(addresses, true)
    }

    fn start(addresses: Vec<Address>, clustered: bool) -> Self {
        let (schema, shared) = (schema(), Arc::new(Shared::default()));
        let managers = addresses
            .iter()
            .map(|a| {
                let m = CacheManager::new(clustered.then(|| a.clone()), schema.clone());
                m.register_component(shared.clone());
                m
            })
            .collect();
        Self { network: Arc::new(Network { managers, addresses }), clustered, shared }
    }

    fn of(size: i64) -> Self {
        Self::with_addresses((1..=size).map(|i| Address::uuid(i, i)).collect())
    }

    fn local() -> Self {
        Self::start(vec![Address::uuid(1, 1)], false)
    }

    fn address(&self, i: usize) -> Address {
        self.network.addresses[i].clone()
    }

    fn size(&self) -> usize {
        self.network.addresses.len()
    }

    /// `cms[i].executor()`.
    fn executor(&self, i: usize) -> ClusterExecutor {
        let manager = self.network.managers[i].clone();
        if self.clustered {
            ClusterExecutor::new(manager, Arc::new(Node { me: i, network: self.network.clone() }))
        } else {
            ClusterExecutor::local(manager)
        }
    }

    fn invocations(&self) -> usize {
        self.shared.invocations.load(Ordering::SeqCst)
    }
}

/// `AllClusterExecutorTest.executor`, and `SingleClusterExecutorTest`'s two overrides of it.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Variant {
    All,
    SingleLocal,
    SingleRemote,
}

const VARIANTS: [Variant; 3] = [Variant::All, Variant::SingleLocal, Variant::SingleRemote];

impl Variant {
    fn executor(self, c: &Cluster) -> ClusterExecutor {
        let (executor, me) = (c.executor(0), c.address(0));
        match self {
            Self::All => executor,
            Self::SingleLocal => executor.single_node_submission().filter_targets(move |a| *a == me),
            Self::SingleRemote => executor.single_node_submission().filter_targets(move |a| *a != me),
        }
    }

    /// `assertSize`.
    fn expected(self, c: &Cluster) -> usize {
        if self == Self::All { c.size() } else { 1 }
    }
}

fn thrown(t: &Throwable) -> &str {
    match &t.kind {
        ExceptionKind::Generic(class) => class,
        other => panic!("{other:?}"),
    }
}

async fn within<F: std::future::Future>(f: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(10), f).await.expect("done within 10 s")
}

async fn eventually(what: impl Fn() -> bool) {
    within(async {
        while !what() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
}

async fn run_everywhere(c: &Cluster, v: Variant) {
    within(v.executor(c).submit(Increment)).await.unwrap();
    assert_eq!(c.invocations(), v.expected(c), "{v:?}");
}

#[tokio::test]
async fn test_executor_runnable() {
    for v in VARIANTS {
        run_everywhere(&Cluster::of(2), v).await;
    }
}

#[tokio::test]
async fn test_executor_local_runnable() {
    for v in VARIANTS {
        run_everywhere(&Cluster::local(), v).await;
    }
}

#[tokio::test]
async fn test_executor_3_nodes_runnable() {
    for v in VARIANTS {
        run_everywhere(&Cluster::of(3), v).await;
    }
}

#[tokio::test]
async fn test_executor_runnable_predicate_filter() {
    for v in VARIANTS {
        let c = Cluster::of(2);
        let me = c.address(0);
        within(v.executor(&c).filter_targets(move |a| *a == me).submit(Increment)).await.unwrap();
        assert_eq!(c.invocations(), 1);
    }
}

#[tokio::test]
async fn test_executor_runnable_collection_filter() {
    for v in VARIANTS {
        let c = Cluster::of(2);
        within(v.executor(&c).filter_targets_in(vec![c.address(1)]).submit(Increment)).await.unwrap();
        assert_eq!(c.invocations(), 1);
    }
}

#[tokio::test]
async fn test_executor_runnable_exception() {
    for v in VARIANTS {
        let c = Cluster::of(2);
        let e = within(v.executor(&c).submit(Throws)).await.unwrap_err();
        assert_eq!(e, test_exception(), "{v:?}");
    }
}

#[tokio::test]
async fn test_executor_runnable_exception_when_complete() {
    for v in VARIANTS {
        let c = Cluster::of(2);
        let submission = v.executor(&c).submit(Throws);
        let e = within(tokio::spawn(submission)).await.unwrap().unwrap_err();
        assert_eq!(e, test_exception(), "{v:?}");
    }
}

#[tokio::test]
async fn test_executor_runnable_3_nodes_exception() {
    for v in VARIANTS {
        let e = within(v.executor(&Cluster::of(3)).submit(Throws)).await.unwrap_err();
        assert_eq!(e, test_exception(), "{v:?}");
    }
}

#[tokio::test]
async fn test_executor_runnable_3_nodes_exception_exclude_local() {
    for v in VARIANTS {
        let c = Cluster::of(3);
        let me = c.address(0);
        let e = within(v.executor(&c).filter_targets(move |a| *a != me).submit(Throws)).await.unwrap_err();
        assert_eq!(e, test_exception(), "{v:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_executor_timeout_exception() {
    for v in VARIANTS {
        let c = Cluster::of(2);
        let executor = v.executor(&c).timeout(Duration::from_millis(1)).unwrap();
        let e = within(executor.submit(Blocks)).await.unwrap_err();
        assert_eq!(thrown(&e), TIMEOUT_EXCEPTION, "{v:?}");
        c.shared.open();
    }
}

#[tokio::test]
async fn test_executor_execute_runnable() {
    for v in VARIANTS {
        let c = Cluster::of(2);
        v.executor(&c).execute(Increment);
        eventually(|| c.invocations() == v.expected(&c)).await;
    }
}

#[tokio::test]
async fn test_executor_local_execute_runnable() {
    for v in VARIANTS {
        let c = Cluster::local();
        v.executor(&c).execute(Increment);
        eventually(|| c.invocations() == 1).await;
    }
}

/// Submits `function` and returns each answer or failure with the submission's own outcome.
async fn answers<F: Message + ManagerFunction + 'static>(
    executor: ClusterExecutor,
    function: F,
) -> (Vec<Result<CacheObject, Throwable>>, Result<(), Throwable>) {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let into = seen.clone();
    let outcome = within(executor.submit_consumer(function, move |_, answer| {
        into.lock().unwrap().push(answer);
        Ok(())
    }))
    .await;
    let seen = std::mem::take(&mut *seen.lock().unwrap());
    (seen, outcome)
}

async fn addresses_answer(c: &Cluster, v: Variant) {
    let (seen, outcome) = answers(v.executor(c), WhoAmI).await;
    outcome.unwrap();
    assert_eq!(seen.len(), v.expected(c), "{v:?}");
    let members: Vec<_> = c.network.addresses.iter().map(|a| Ok(CacheObject::string(&format!("{:?}", Some(a))))).collect();
    assert!(seen.iter().all(|a| members.contains(a)), "{seen:?}");
    if v == Variant::All {
        assert!(members.iter().all(|m| seen.contains(m)), "{seen:?}");
    }
}

#[tokio::test]
async fn test_executor_tri_consumer() {
    for v in VARIANTS {
        addresses_answer(&Cluster::of(2), v).await;
    }
}

#[tokio::test]
async fn test_executor_local_tri_consumer() {
    for v in VARIANTS {
        let c = Cluster::local();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let into = seen.clone();
        within(v.executor(&c).submit_consumer(WhoAmI, move |from, answer| {
            into.lock().unwrap().push((from.cloned(), answer?));
            Ok(())
        }))
        .await
        .unwrap();
        // a manager that is not clustered has no address
        assert_eq!(*seen.lock().unwrap(), [(None, CacheObject::string("None"))]);
    }
}

#[tokio::test]
async fn test_executor_3_node_tri_consumer() {
    for v in VARIANTS {
        addresses_answer(&Cluster::of(3), v).await;
    }
}

#[tokio::test]
async fn test_executor_tri_consumer_exception() {
    for v in VARIANTS {
        let c = Cluster::of(2);
        let (seen, outcome) = answers(v.executor(&c), ThrowsFunction).await;
        outcome.unwrap();
        assert_eq!(seen, vec![Err(test_exception()); v.expected(&c)], "{v:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_executor_tri_consumer_timeout_exception() {
    for v in VARIANTS {
        let c = Cluster::of(2);
        let me = c.address(0);
        let remote = {
            let me = me.clone();
            v.executor(&c).filter_targets(move |a| *a != me)
        };
        let local = v.executor(&c).filter_targets(move |a| *a == me);
        for executor in [remote, local] {
            let (seen, outcome) = answers(executor.timeout(Duration::from_millis(1)).unwrap(), BlocksFunction).await;
            assert_eq!(thrown(&outcome.unwrap_err()), TIMEOUT_EXCEPTION, "{v:?}");
            assert_eq!(seen, [], "a timeout is not the consumer's");
        }
        c.shared.open();
    }
}

fn consumer_failure() -> Throwable {
    Throwable::new(ExceptionKind::Generic("java.lang.NullPointerException".into()), None)
}

#[tokio::test]
async fn test_executor_tri_consumer_exception_from_consumer() {
    for v in VARIANTS {
        let c = Cluster::of(2);
        let e = within(v.executor(&c).submit_consumer(Nothing, |_, _| Err(consumer_failure()))).await.unwrap_err();
        assert_eq!(e, consumer_failure(), "{v:?}");
    }
}

#[tokio::test]
async fn test_executor_tri_consumer_exception_when_complete() {
    for v in VARIANTS {
        let c = Cluster::of(2);
        let me = c.address(0);
        let submission = v.executor(&c).filter_targets(move |a| *a == me).submit_consumer(Nothing, |_, _| Err(consumer_failure()));
        let e = within(tokio::spawn(submission)).await.unwrap().unwrap_err();
        assert_eq!(e, consumer_failure(), "{v:?}");
    }
}

/// `FailOverClusterExecutorTest`
#[tokio::test]
async fn test_simple_failover() {
    let c = Cluster::of(3);
    c.shared.failures_left.store(2, Ordering::SeqCst);
    within(c.executor(0).single_node_submission_with_fail_over(2).submit(FailsAFewTimes)).await.unwrap();
    assert_eq!(c.shared.failures_left.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_timeout_occurs_with_retry() {
    let c = Cluster::of(3);
    let executor = c.executor(0).timeout(Duration::from_millis(10)).unwrap().single_node_submission_with_fail_over(2);
    let e = within(executor.submit(Blocks)).await.unwrap_err();
    assert_eq!(thrown(&e), TIMEOUT_EXCEPTION);
    c.shared.open();
}

/// The sites, racks and machines of upstream's two policy tests: `topology[site][rack]` machines.
fn placed(topology: &[&[usize]]) -> Cluster {
    let mut places = Vec::new();
    for (site, racks) in topology.iter().enumerate() {
        for (rack, &machines) in racks.iter().enumerate() {
            places.extend((0..machines).map(|machine| (site, rack, machine)));
        }
    }
    let addresses = places
        .iter()
        .enumerate()
        .map(|(i, &(site, rack, machine))| {
            let mut a = JAddress::ExtendedUuid { most_sig_bits: 1, least_sig_bits: i as i64, flags: 0, entries: Vec::new() };
            a.put("site-id", site.to_string()).unwrap();
            a.put("rack-id", rack.to_string()).unwrap();
            a.put("machine-id", machine.to_string()).unwrap();
            Address::JGroups(a)
        })
        .collect();
    let c = Cluster::with_addresses(addresses);
    for (m, (site, rack, machine)) in c.network.managers.iter().zip(places) {
        m.register_component(Arc::new(Place(format!("{site}{rack}{machine}"))));
    }
    c
}

fn node_at(c: &Cluster, place: &str) -> usize {
    let at = |m: &Arc<CacheManager>| m.component::<Place>().is_some_and(|p| p.0 == place);
    c.network.managers.iter().position(at).expect("a node there")
}

/// `AllClusterExecutorExecutionPolicyTest.runTest`
#[tokio::test]
async fn test_all_execution_policy() {
    use ClusterExecutionPolicy::*;
    let c = placed(&[&[2, 7, 1], &[4], &[5, 2, 4]]);
    let params = [
        (All, "000", 25),
        (All, "211", 25),
        (DifferentMachine, "101", 24),
        (DifferentMachine, "014", 24),
        (SameMachine, "211", 1),
        (SameMachine, "001", 1),
        (DifferentRack, "223", 21),
        (DifferentRack, "101", 21),
        (DifferentRack, "014", 18),
        (SameRack, "211", 2),
        (SameRack, "101", 4),
        (SameRack, "020", 1),
        (DifferentSite, "204", 14),
        (DifferentSite, "103", 21),
        (DifferentSite, "016", 15),
        (SameSite, "202", 11),
        (SameSite, "100", 4),
        (SameSite, "014", 10),
    ];
    for (policy, place, expected) in params {
        c.shared.invocations.store(0, Ordering::SeqCst);
        let executor = c.executor(node_at(&c, place)).filter_targets_by_policy(policy).unwrap();
        within(executor.submit(Increment)).await.unwrap();
        assert_eq!(c.invocations(), expected, "{policy:?} from {place}");
    }
}

/// Whether a node at a place is one the policy may pick.
type Passes = fn(&str) -> bool;

/// `SingleClusterExecutorExecutionPolicyTest.runTest`
#[tokio::test]
async fn test_single_execution_policy() {
    use ClusterExecutionPolicy::*;
    let c = placed(&[&[2, 2, 2, 2], &[2, 2, 2, 2], &[2, 2, 2, 2]]);
    let all: Passes = |_| true;
    let params: [(ClusterExecutionPolicy, &str, Passes); 18] = [
        (All, "000", all),
        (All, "211", all),
        (DifferentMachine, "101", |v| v != "101"),
        (DifferentMachine, "010", |v| v != "010"),
        (SameMachine, "211", |v| v == "211"),
        (SameMachine, "001", |v| v == "001"),
        (DifferentRack, "220", |v| !v.starts_with("22")),
        (DifferentRack, "101", |v| !v.starts_with("10")),
        (DifferentRack, "010", |v| !v.starts_with("01")),
        (SameRack, "211", |v| v.starts_with("21")),
        (SameRack, "101", |v| v.starts_with("10")),
        (SameRack, "020", |v| v.starts_with("02")),
        (DifferentSite, "200", |v| !v.starts_with('2')),
        (DifferentSite, "101", |v| !v.starts_with('1')),
        (DifferentSite, "010", |v| !v.starts_with('0')),
        (SameSite, "201", |v| v.starts_with('2')),
        (SameSite, "100", |v| v.starts_with('1')),
        (SameSite, "010", |v| v.starts_with('0')),
    ];
    for (policy, place, passes) in params {
        let executor = c.executor(node_at(&c, place)).single_node_submission().filter_targets_by_policy(policy).unwrap();
        for _ in 0..5 {
            let (seen, outcome) = answers(executor.clone(), Where).await;
            outcome.unwrap();
            let [Ok(CacheObject::Primitive(PrimitiveValue::Str(at)))] = &seen[..] else { panic!("{seen:?}") };
            assert!(passes(at), "{policy:?} from {place} ran at {at}");
        }
    }
}

#[tokio::test]
async fn a_policy_needs_topology_information() {
    for c in [Cluster::of(2), Cluster::local()] {
        let e = c.executor(0).filter_targets_by_policy(ClusterExecutionPolicy::All).err().unwrap();
        assert_eq!(thrown(&e), "java.lang.IllegalStateException");
    }
}

#[tokio::test]
async fn a_panic_of_an_operation_fails_the_submission_not_the_node() {
    for v in VARIANTS {
        let c = Cluster::of(2);
        let e = within(v.executor(&c).submit(Panics)).await.unwrap_err();
        assert_eq!(e.kind, ExceptionKind::CacheException, "{v:?}");
        let (seen, outcome) = answers(v.executor(&c), PanicsFunction).await;
        outcome.unwrap();
        assert!(seen.iter().all(|a| matches!(a, Err(t) if t.kind == ExceptionKind::CacheException)), "{seen:?}");
        run_everywhere(&c, v).await;
    }
}

#[tokio::test]
async fn no_member_to_submit_to_is_a_suspect_exception() {
    for v in VARIANTS {
        let c = Cluster::of(2);
        let none = v.executor(&c).filter_targets(|_| false);
        let e = within(none.submit(Increment)).await.unwrap_err();
        assert_eq!((e.kind, e.message.as_deref()), (ExceptionKind::SuspectException, Some("No available nodes!")));
        let e = within(none.submit_consumer(Nothing, |_, _| Ok(()))).await.unwrap_err();
        assert_eq!(e.kind, ExceptionKind::SuspectException);
    }
}

// The blocking executor of the receiving member: `max-threads` commands run, `queue-length` wait, and the next is
// refused as a full pool refuses a thread that may not block.
#[tokio::test]
async fn a_command_past_the_blocking_pool_and_its_queue_is_refused() {
    let c = Cluster::of(2);
    c.network.managers[1].set_blocking_pool(NonZeroUsize::MIN, 1);
    let executor = Variant::SingleRemote.executor(&c);
    let mut submissions = tokio::task::JoinSet::new();
    for _ in 0..3 {
        submissions.spawn(executor.submit(Occupies));
    }
    let refused = within(submissions.join_next()).await.unwrap().unwrap().unwrap_err();
    assert_eq!(thrown(&refused), "org.infinispan.commons.util.concurrent.CacheBackpressureFullException");
    eventually(|| c.invocations() == 1).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(c.invocations(), 1, "the second waits for the only thread");

    c.shared.open();
    while let Some(outcome) = within(submissions.join_next()).await {
        outcome.unwrap().unwrap();
    }
    assert_eq!(c.invocations(), 2);
    // a finished command frees its place
    within(executor.submit(Occupies)).await.unwrap();
}

// `JGroupsTransport.generateAddress`: a node's address carries its transport's site, rack and machine.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_is_where_its_transport_configuration_says() {
    let stack = |hosts: &str| {
        format!(
            r#"<config><TCP bind_addr="127.0.0.1" bind_port="0" port_range="0"/><TCPPING initial_hosts="{hosts}" port_range="0"/></config>"#
        )
    };
    let schema = schema();
    let mut nodes = Vec::new();
    let mut hosts = String::new();
    for rack in ["r1", "r2"] {
        let topology = TransportTopology { site: Some("s".into()), rack: Some(rack.into()), machine: None };
        let node = within(ClusterNode::start_with_topology(&stack(&hosts), "Placed", Duration::from_secs(10), schema.clone(), &topology))
            .await
            .unwrap();
        node.manager().register_component(Arc::new(Place(rack.into())));
        if let JAddress::IpAddress { port, .. } = node.transport.transport().physical_address() {
            hosts = format!("127.0.0.1[{port}]");
        }
        nodes.push(node);
    }
    eventually(|| TopologyTransport::members(nodes[0].transport.as_ref()).len() == 2).await;

    for (policy, place) in [(ClusterExecutionPolicy::SameRack, "r1"), (ClusterExecutionPolicy::DifferentRack, "r2")] {
        let executor = nodes[0].executor().filter_targets_by_policy(policy).unwrap();
        let (seen, outcome) = answers(executor, Where).await;
        outcome.unwrap();
        assert_eq!(seen, [Ok(CacheObject::string(place))], "{policy:?}");
    }
    for node in &nodes {
        node.stop().await;
    }
}
