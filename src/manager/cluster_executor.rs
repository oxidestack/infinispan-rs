//! `ClusterExecutor` and its implementations, `AllClusterExecutor`, `SingleClusterExecutor`,
//! `FailOverClusterExecutor` and `LocalClusterExecutor` (`manager/impl/`, core 15.0.19.Final), as one value: where a
//! submission goes (every member or one), how often one that failed is sent again, and the filter and timeout.
//!
//! What Java completes exceptionally is a [`Throwable`] here: `org.infinispan.commons.TimeoutException`,
//! `SuspectException`, or what the operation itself failed with on the member that ran it.

use std::future::Future;
use std::hash::{BuildHasher, RandomState};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::task::{JoinError, JoinHandle};

use super::commands::{ExecutorCommand, exception, panicked};
use super::{CacheManager, ClusterExecutionPolicy, TopologyInfo};
use crate::ch::address::Address;
use crate::commands::object::{CacheObject, UserValue};
use crate::marshall::schema::{ManagerFunction, Runnable};
use crate::protostream::Message;
use crate::topology::messages::{ExceptionKind, Response, ResponseValue, TIMEOUT_EXCEPTION, Throwable};
use crate::topology::support::BoxFuture;
use crate::topology::transport::RemoteError;

/// `TransportConfiguration.DISTRIBUTED_SYNC_TIMEOUT`, how long a submission waits unless told otherwise.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(240);

/// What the executor needs of `Transport`.
pub trait CommandTransport: Send + Sync {
    /// The local node's address.
    fn address(&self) -> Address;
    /// The id of the installed view.
    fn view_id(&self) -> i32;
    /// The members of the installed view, coordinator first.
    fn members(&self) -> Vec<Address>;
    /// Completes once the installed view id is at least `view_id`.
    fn with_view(&self, view_id: i32) -> BoxFuture<'static, ()>;
    /// `invokeCommand`: sends `request` and waits `timeout` for the answer, `None` for a `null` one.
    fn invoke(&self, target: &Address, request: Vec<u8>, timeout: Duration) -> BoxFuture<'static, Result<Option<Response>, RemoteError>>;
    /// `sendTo`: sends `request` and waits for nothing.
    fn send(&self, target: &Address, request: Vec<u8>);
}

type Filter = Arc<dyn Fn(&Address) -> bool + Send + Sync>;
/// The `TriConsumer` of a submission: the member (`None` when the manager is not clustered) and its answer.
type Consumer = Arc<dyn Fn(Option<&Address>, Result<CacheObject, Throwable>) -> Result<(), Throwable> + Send + Sync>;

#[derive(Clone)]
enum Operation {
    Run(Arc<dyn Runnable>, ExecutorCommand),
    Consume(Arc<dyn ManagerFunction>, ExecutorCommand, Consumer),
}

/// The `CompletableFuture<Void>` of a submission. The submission runs whether or not it is awaited.
#[derive(Debug)]
pub struct Submission(JoinHandle<Result<(), Throwable>>);

impl Future for Submission {
    type Output = Result<(), Throwable>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(cx).map(joined)
    }
}

fn joined<T>(result: Result<Result<T, Throwable>, JoinError>) -> Result<T, Throwable> {
    result.unwrap_or_else(|_| Err(panicked()))
}

fn timeout_exception(message: Option<String>) -> Throwable {
    exception(TIMEOUT_EXCEPTION, message)
}

fn is_timeout(t: &Throwable) -> bool {
    matches!(&t.kind, ExceptionKind::Generic(class) if class == TIMEOUT_EXCEPTION)
}

fn suspected(target: &Address) -> Throwable {
    Throwable::new(ExceptionKind::SuspectException, Some(format!("ISPN000400: Node {target:?} was suspected")))
}

fn no_nodes() -> Throwable {
    Throwable::new(ExceptionKind::SuspectException, Some("No available nodes!".into()))
}

fn encode<M: Message>(message: &M) -> Result<CacheObject, Throwable> {
    UserValue::of(message).map(CacheObject::User).map_err(|e| Throwable::new(ExceptionKind::Marshalling, Some(e.to_string())))
}

/// `consumeResponse`.
fn consume(response: Option<Response>, target: &Address) -> Result<CacheObject, Throwable> {
    let odd = || exception("java.lang.IllegalStateException", Some("Response was neither successful or an exception!".into()));
    match response {
        None | Some(Response::Successful(None)) => Ok(CacheObject::Null),
        Some(Response::Successful(Some(value))) => match *value {
            ResponseValue::Object(object) => Ok(object),
            ResponseValue::Boolean(b) => Ok(CacheObject::Primitive(crate::marshall::primitives::PrimitiveValue::BooleanObj(b))),
            _ => Err(odd()),
        },
        Some(Response::Exception(t)) => Err(*t),
        Some(Response::CacheNotFound) => Err(suspected(target)),
        Some(Response::Unsuccessful(_) | Response::Unsure) => Err(odd()),
    }
}

/// `invokeCommand`, ended with a `SuspectException` when the target leaves the view, as `RequestRepository` ends the
/// requests of a member that left.
async fn request(
    transport: &dyn CommandTransport,
    target: &Address,
    bytes: Vec<u8>,
    timeout: Duration,
) -> Result<Option<Response>, RemoteError> {
    let left = async {
        loop {
            let view = transport.view_id();
            if !transport.members().contains(target) {
                return;
            }
            transport.with_view(view.saturating_add(1)).await;
        }
    };
    tokio::select! {
        biased;
        () = left => Err(RemoteError::Suspect(format!("{target:?} left the view"))),
        response = transport.invoke(target, bytes, timeout) => response,
    }
}

/// `ClusterExecutor`: runs registered operations on the members of the cluster. A clone is cheap, and every method
/// that changes what it does returns a new one.
#[derive(Clone)]
pub struct ClusterExecutor {
    manager: Arc<CacheManager>,
    /// `None` for a manager that is not clustered: `LocalClusterExecutor`.
    transport: Option<Arc<dyn CommandTransport>>,
    filter: Option<Filter>,
    timeout: Duration,
    single: bool,
    fail_over: u32,
}

impl ClusterExecutor {
    /// `cacheManager.executor()` of a clustered manager: every member, this one included.
    pub fn new(manager: Arc<CacheManager>, transport: Arc<dyn CommandTransport>) -> Self {
        Self { transport: Some(transport), ..Self::local(manager) }
    }

    /// `cacheManager.executor()` of a manager that is not clustered: this node, whatever the filter.
    pub fn local(manager: Arc<CacheManager>) -> Self {
        Self { manager, transport: None, filter: None, timeout: DEFAULT_TIMEOUT, single: false, fail_over: 0 }
    }

    /// `timeout(time, unit)`: how long each member has to answer.
    ///
    /// # Errors
    /// `IllegalArgumentException` for a zero timeout.
    pub fn timeout(&self, timeout: Duration) -> Result<Self, Throwable> {
        if timeout.is_zero() {
            return Err(exception("java.lang.IllegalArgumentException", Some("Time must be greater than 0!".into())));
        }
        Ok(Self { timeout, ..self.clone() })
    }

    /// `singleNodeSubmission()`: one member, picked at random among those the filter passes.
    pub fn single_node_submission(&self) -> Self {
        Self { single: true, fail_over: 0, ..self.clone() }
    }

    /// `singleNodeSubmission(failOverCount)`: one member, and on a failure other than a timeout another try, at
    /// most `fail_over` times.
    pub fn single_node_submission_with_fail_over(&self, fail_over: u32) -> Self {
        Self { single: true, fail_over, ..self.clone() }
    }

    /// `allNodeSubmission()`: every member the filter passes.
    pub fn all_node_submission(&self) -> Self {
        Self { single: false, fail_over: 0, ..self.clone() }
    }

    /// `filterTargets(predicate)`, in place of any filter set before.
    pub fn filter_targets(&self, predicate: impl Fn(&Address) -> bool + Send + Sync + 'static) -> Self {
        Self { filter: Some(Arc::new(predicate)), ..self.clone() }
    }

    /// `filterTargets(addresses)`.
    pub fn filter_targets_in(&self, addresses: Vec<Address>) -> Self {
        self.filter_targets(move |a| addresses.contains(a))
    }

    /// `filterTargets(policy)`.
    ///
    /// # Errors
    /// `IllegalStateException` when this node's address carries no topology information.
    pub fn filter_targets_by_policy(&self, policy: ClusterExecutionPolicy) -> Result<Self, Throwable> {
        self.filter_targets_by_policy_and(policy, |_| true)
    }

    /// `filterTargets(policy, predicate)`.
    ///
    /// # Errors
    /// As [`filter_targets_by_policy`](Self::filter_targets_by_policy).
    pub fn filter_targets_by_policy_and(
        &self,
        policy: ClusterExecutionPolicy,
        predicate: impl Fn(&Address) -> bool + Send + Sync + 'static,
    ) -> Result<Self, Throwable> {
        let me = self.transport.as_ref().map(|t| t.address()).filter(|a| TopologyInfo::of(a).is_present()).ok_or_else(|| {
            exception("java.lang.IllegalStateException", Some("Topology information is not available!".into()))
        })?;
        Ok(self.filter_targets(move |a| policy.include(TopologyInfo::of(&me), TopologyInfo::of(a)) && predicate(a)))
    }

    /// `noFilter()`.
    pub fn no_filter(&self) -> Self {
        Self { filter: None, ..self.clone() }
    }

    /// `submit(runnable)`.
    pub fn submit<R: Message + Runnable + 'static>(&self, runnable: R) -> Submission {
        let command = encode(&runnable).map(ExecutorCommand::Runnable);
        self.start(command.map(|c| Operation::Run(Arc::new(runnable), c)))
    }

    /// `execute(runnable)`: [`submit`](Self::submit) without the outcome. One member and no fail-over is told with a
    /// message it does not answer.
    pub fn execute<R: Message + Runnable + 'static>(&self, runnable: R) {
        if !self.single || self.fail_over > 0 {
            drop(self.submit(runnable));
            return;
        }
        let Ok(operation) = encode(&runnable) else { return };
        let target = self.random_target();
        match (&self.transport, target) {
            (Some(transport), Some(target)) if target != transport.address() => {
                transport.send(&target, ExecutorCommand::Runnable(operation).to_bytes());
            }
            (Some(_), None) => {}
            _ => {
                let manager = self.manager.clone();
                tokio::task::spawn_blocking(move || runnable.run(&manager));
            }
        }
    }

    /// `submitConsumer(function, triConsumer)`: `consumer` is given each member's answer or failure, but not a
    /// timeout, which fails the submission. What `consumer` fails with fails it too.
    pub fn submit_consumer<F, C>(&self, function: F, consumer: C) -> Submission
    where
        F: Message + ManagerFunction + 'static,
        C: Fn(Option<&Address>, Result<CacheObject, Throwable>) -> Result<(), Throwable> + Send + Sync + 'static,
    {
        let command = encode(&function).map(ExecutorCommand::ManagerFunction);
        self.start(command.map(|c| Operation::Consume(Arc::new(function), c, Arc::new(consumer))))
    }

    fn start(&self, operation: Result<Operation, Throwable>) -> Submission {
        let this = self.clone();
        Submission(tokio::spawn(async move {
            let operation = operation?;
            let mut retries = this.fail_over;
            loop {
                match this.once(&operation).await {
                    Err(e) if retries > 0 && !is_timeout(&e) => retries -= 1,
                    outcome => return outcome,
                }
            }
        }))
    }

    /// `getRealTargets`.
    fn targets(&self, include_me: bool) -> Vec<Address> {
        let Some(transport) = &self.transport else { return Vec::new() };
        let me = transport.address();
        let mut members = transport.members();
        members.retain(|a| (include_me || *a != me) && self.filter.as_ref().is_none_or(|f| f(a)));
        members
    }

    /// `findTarget`.
    fn random_target(&self) -> Option<Address> {
        let mut targets = self.targets(true);
        let len = targets.len() as u64;
        // a fresh `RandomState` is seeded randomly, which is all the randomness a pick needs
        (len > 0).then(|| targets.swap_remove((RandomState::new().hash_one(len) % len) as usize))
    }

    async fn once(&self, operation: &Operation) -> Result<(), Throwable> {
        let Some(transport) = &self.transport else { return self.local_invocation(operation.clone(), None).await };
        let me = transport.address();
        if self.single {
            let target = self.random_target().ok_or_else(no_nodes)?;
            return if target == me {
                self.local_invocation(operation.clone(), Some(me)).await
            } else {
                self.remote_invocation(operation.clone(), target).await
            };
        }
        let local = self.filter.as_ref().is_none_or(|f| f(&me));
        let targets = self.targets(false);
        if targets.is_empty() && !local {
            return Err(no_nodes());
        }
        let mut invocations = Vec::with_capacity(targets.len() + 1);
        for target in targets {
            let (this, operation) = (self.clone(), operation.clone());
            invocations.push(tokio::spawn(async move { this.remote_invocation(operation, target).await }));
        }
        if local {
            let (this, operation) = (self.clone(), operation.clone());
            invocations.push(tokio::spawn(async move { this.local_invocation(operation, Some(me)).await }));
        }
        // `allOf`: every member is waited for, then the first failure is the submission's
        let mut outcome = Ok(());
        for invocation in invocations {
            let result = joined(invocation.await);
            outcome = outcome.and(result);
        }
        outcome
    }

    /// `LocalClusterExecutor.submit` and `submitConsumer`. The operation, and its consumer, run to their end even
    /// when the timeout ends the wait for them.
    async fn local_invocation(&self, operation: Operation, me: Option<Address>) -> Result<(), Throwable> {
        let manager = self.manager.clone();
        let task = tokio::task::spawn_blocking(move || match operation {
            Operation::Run(runnable, _) => runnable.run(&manager),
            Operation::Consume(function, _, consumer) => {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| function.apply(&manager)));
                consumer(me.as_ref(), result.unwrap_or_else(|_| Err(panicked())))
            }
        });
        match tokio::time::timeout(self.timeout, task).await {
            Ok(result) => joined(result),
            Err(_) => Err(timeout_exception(None)),
        }
    }

    async fn remote_invocation(&self, operation: Operation, target: Address) -> Result<(), Throwable> {
        let Some(transport) = &self.transport else { return Err(no_nodes()) };
        let (command, consumer) = match operation {
            Operation::Run(_, command) => (command, None),
            Operation::Consume(_, command, consumer) => (command, Some(consumer)),
        };
        let result = match request(transport.as_ref(), &target, command.to_bytes(), self.timeout).await {
            Err(RemoteError::Timeout) => {
                let millis = self.timeout.as_millis();
                return Err(timeout_exception(Some(format!("ISPN000401: Node {target:?} timed out, time : {millis} MILLISECONDS"))));
            }
            Err(RemoteError::Suspect(_)) => Err(suspected(&target)),
            Err(RemoteError::Other(m)) => Err(Throwable::new(ExceptionKind::CacheException, Some(m))),
            Ok(response) => consume(response, &target),
        };
        let Some(consumer) = consumer else { return result.map(drop) };
        // the application's code: off the runtime's threads, as in Java
        joined(tokio::task::spawn_blocking(move || consumer(Some(&target), result)).await)
    }
}
