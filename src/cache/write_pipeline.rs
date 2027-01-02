//! The REPL_SYNC non-transactional write path, folded from `InterceptorChainFactory`'s chain
//! (`factories/InterceptorChainFactory.java:122-282`) into one explicit pipeline that keeps the same
//! observable steps:
//!
//! 1. `VersionInterceptor` stamps a `NumericVersion` on a `ReplaceCommand` without one;
//! 2. the originator computes the key's segment (`HashFunctionPartitioner`) and, when it is not the
//!    segment's primary owner, forwards the *same command* to the primary and waits for the answer
//!    (`BaseDistributionInterceptor.invokeRemotely`, `:686-715`);
//! 3. the primary locks the key (`NonTransactionalLockingInterceptor`), applies the command
//!    (`CallInterceptor`, `:167-376`), and when it succeeded broadcasts it to every member with
//!    `IGNORE_RETURN_VALUES | BACKUP_WRITE` and `MATCH_ALWAYS` (`primaryReturnHandler`, `:228-280`);
//!    every other member, the originator included, applies it without locking;
//! 4. a failed conditional write answers `UnsuccessfulResponse` carrying the return value
//!    (`DefaultResponseGenerator.getResponse`, `remoting/responses/DefaultResponseGenerator.java:17-29`);
//! 5. `ClearCommand` is broadcast by its originator, which then clears locally, with no primary and no
//!    lock (`BaseDistributionInterceptor.visitClearCommand`, `:109-122`).
//!
//! Failure handling kept from `StateTransferInterceptor`: an answer of `OutdatedTopologyException`,
//! `CacheNotFoundResponse` or a suspected target makes the originator wait for a newer topology and
//! retry with the matcher `matcherForRetry()` (`:735-745`).

use std::sync::Arc;
use std::time::Duration;

use super::container::{DataContainer, StoredEntry, key_bytes};
use super::triangle::{AckCollector, OutdatedTopology, TriangleOrderManager};
use crate::ch::key_partitioner::Grouper;
use super::data_container::{DataContainerFactory, MemoryConfig};
use super::equality::java_equals;
use super::locking::{DEFAULT_LOCK_ACQUISITION_TIMEOUT, KeyLockGuard, KeyLocks};
use crate::ch::address::Address;
use crate::ch::hash_function_partitioner::HashFunctionPartitioner;
use crate::ch::java_util::{boolean_hash_code, long_hash_code};
use crate::ch::murmur_hash3::HashKey;
use crate::commands::metadata::{Metadata, NumericVersionGenerator};
use crate::commands::object::{CacheObject, InternalCacheValue};
use crate::commands::rpc::{CacheRpcCommand, CacheRpcPayload, ClusteredGet};
use crate::commands::triangle::{Ack, AckResult, BackupOperation, BackupWrite};
use crate::commands::write::*;
use crate::marshall::primitives::PrimitiveValue;
use crate::marshall::schema::Schema;
use crate::notify::cache_notifier::{CacheMode, CacheNotifier, ClusteringDependentLogic, CommandInfo, InvocationContext, ListenerFilters, NotifierConfig};
use crate::notify::event::{Event, EventKind};
use crate::notify::listener_registration::{ListenerAttrs, ListenerDefinition, ListenerMethod, NotifierError};
use crate::topology::cache_topology::CacheTopology;
use crate::topology::messages::{CacheJoinInfo, CacheMode as ClusterMode, ConsistentHashFactoryKind, ExceptionKind, Response, ResponseValue, TIMEOUT_EXCEPTION, Throwable};
use crate::topology::support::BoxFuture;
use crate::topology::transport::RemoteError;
use crate::statetransfer::chunk::InternalCacheEntry;
use crate::statetransfer::commit_manager::{CommitFlag, CommitManager};
use crate::statetransfer::manager::StateTransferManager;
use crate::topology::wire::{ObjectInput, ObjectOutput};

/// `CallInterceptor.CLOCK_BUFFER` (`:132`): how much earlier than its own clock a primary accepts a peer's expiration.
const CLOCK_BUFFER: i64 = 100;

/// `ExpiryHelper.isExpiredMortal`: `lifespan > -1 && created > -1 && lifespan + created <= now`.
fn is_expired_mortal(lifespan: i64, created: i64, now: i64) -> bool {
    lifespan > -1 && created > -1 && lifespan + created <= now
}

/// `ClusteringConfiguration.remoteTimeout` default (`ClusteringConfiguration.java:21-22`).
pub const DEFAULT_REMOTE_TIMEOUT: Duration = Duration::from_secs(15);

/// Why a cache operation failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CacheError {
    /// `org.infinispan.commons.TimeoutException`.
    Timeout(String),
    /// `SuspectException`.
    Suspect(String),
    /// Any other failure of a remote node or of the transport.
    Remote(String),
    /// The cache has no topology yet (not started).
    NotRunning,
    /// A value or key this port cannot hash or marshal.
    Unsupported(String),
    /// The compute function failed (`UserRaisedFunctionalException`).
    Function(String),
}

impl std::fmt::Display for CacheError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CacheError::Timeout(m) | CacheError::Remote(m) | CacheError::Unsupported(m) | CacheError::Function(m) => f.write_str(m),
            CacheError::Suspect(m) => write!(f, "SuspectException: {m}"),
            CacheError::NotRunning => f.write_str("the cache is not running"),
        }
    }
}

impl std::error::Error for CacheError {}

/// The slice of `Transport`/`RpcManager` the data path uses. Requests and answers are marshalled
/// bytes: `None` is the `null` answer a command without an expected return value produces
/// (`JGroupsTransport.processResponse` turns it into `SUCCESSFUL_EMPTY_RESPONSE`, `:1563-1565`).
pub type RpcResult = Result<Option<Response>, RemoteError>;

/// The slice of `Transport`/`RpcManager` a cache uses: its view and request-response calls.
pub trait CacheTransport: Send + Sync {
    /// The local node's address.
    fn address(&self) -> Address;
    /// The id of the installed view.
    fn view_id(&self) -> i32;
    /// The members of the installed view.
    fn members(&self) -> Vec<Address>;
    /// Sends `request` to `target` and waits up to `timeout` for its answer.
    fn invoke(&self, target: &Address, request: Vec<u8>, timeout: Duration) -> BoxFuture<'static, RpcResult>;
    /// To every member but the local node, collecting every answer.
    fn invoke_on_all(&self, request: Vec<u8>, timeout: Duration) -> BoxFuture<'static, Vec<(Address, RpcResult)>>;
    /// Sends `request` to `target` without waiting for it: no answer comes back (`rpcManager.sendTo`, which the
    /// backup writes and acks of a `DIST_SYNC` cache use).
    fn send(&self, target: &Address, request: Vec<u8>);
}

/// Where a cache reads its current topology.
pub type TopologySource = Arc<dyn Fn() -> Option<CacheTopology> + Send + Sync>;

/// A cache's configuration: the parts of `Configuration` this port reads.
#[derive(Clone)]
pub struct CacheConfig {
    /// The cache's name.
    pub name: String,
    /// `ClusteringConfiguration.hash().numSegments` (default 256).
    pub num_segments: i32,
    /// `LockingConfiguration.lockAcquisitionTimeout` (default 10 s).
    pub lock_acquisition_timeout: Duration,
    /// `ClusteringConfiguration.remoteTimeout` (default 15 s).
    pub remote_timeout: Duration,
    /// `StateTransferConfiguration.timeout`
    pub state_transfer_timeout: Duration,
    /// `StateTransferConfiguration.chunkSize`
    pub state_chunk_size: usize,
    /// `StateTransferConfiguration.awaitInitialTransfer`: whether joining waits for the initial transfer.
    pub await_initial_transfer: bool,
    /// `memory()`: unbounded by default; `maxCount` + REMOVE gives a `BoundedSegmentedDataContainer`.
    pub memory: MemoryConfig,
    /// The application's types and shipped functions (`serialization().contextInitializers`, which Java holds for
    /// the whole cache manager: share one between a node's caches). Empty by default.
    pub schema: Arc<Schema>,
    /// `clustering().cacheMode()`: `ReplSync` (the default) or `DistSync`.
    pub mode: ClusterMode,
    /// `clustering().hash().numOwners()`: the owners of each segment of a `DistSync` cache (default 2).
    pub num_owners: i32,
    /// `clustering().hash().capacityFactor()`: this node's share of the segments of a `DistSync` cache; `0` owns
    /// nothing (default 1).
    pub capacity_factor: f32,
    /// `clustering().hash().groups()`: `None` (the default) is groups disabled. Each grouper gets the group the
    /// earlier ones computed; a key with a group is in the group's segment.
    pub groups: Option<Vec<Arc<dyn Grouper<CacheObject>>>>,
}

impl CacheConfig {
    /// The default configuration of the cache `name`.
    pub fn new(name: &str) -> Self {
        Self { name: name.into(), num_segments: 256, lock_acquisition_timeout: DEFAULT_LOCK_ACQUISITION_TIMEOUT, remote_timeout: DEFAULT_REMOTE_TIMEOUT, state_transfer_timeout: crate::statetransfer::manager::DEFAULT_STATE_TRANSFER_TIMEOUT, state_chunk_size: crate::statetransfer::provider::DEFAULT_CHUNK_SIZE, await_initial_transfer: true, memory: MemoryConfig::UNBOUNDED, schema: Arc::default(), mode: ClusterMode::ReplSync, num_owners: 2, capacity_factor: 1.0, groups: None }
    }

    /// A `DIST_SYNC` cache with `num_owners` owners of each segment.
    pub fn distributed(mut self, num_owners: i32) -> Self {
        self.mode = ClusterMode::DistSync;
        self.num_owners = num_owners;
        self
    }

    /// Key groups, computed by `groupers` in order.
    pub fn with_groups(mut self, groupers: Vec<Arc<dyn Grouper<CacheObject>>>) -> Self {
        self.groups = Some(groupers);
        self
    }

    /// Refuses what this port cannot run: another mode, or a hash no coordinator could build.
    pub(crate) fn check(&self) -> Result<(), String> {
        if !matches!(self.mode, ClusterMode::ReplSync | ClusterMode::DistSync) {
            return Err(format!("cache mode {:?} is not ported", self.mode));
        }
        if self.num_owners < 1 {
            return Err("numOwners must be greater than 0".into());
        }
        if !(self.capacity_factor >= 0.0 && self.capacity_factor.is_finite()) {
            return Err("capacityFactor must be positive".into());
        }
        Ok(())
    }

    /// The `CacheJoinInfo` the member at `address` joins with (`StateTransferManagerImpl.start`), `persistent_uuid`
    /// being the node's. The consistent hash factory is
    /// `StateTransferManagerImpl.pickConsistentHashFactory`'s: the first member's counts for the whole cluster.
    pub(crate) fn join_info(&self, address: &Address, persistent_uuid: Address) -> CacheJoinInfo {
        let distributed = self.mode == ClusterMode::DistSync;
        let consistent_hash_factory = match (distributed, address.topology_ids()) {
            (true, Some(_)) => ConsistentHashFactoryKind::TopologyAwareSync,
            (true, None) => ConsistentHashFactoryKind::Sync,
            (false, _) => ConsistentHashFactoryKind::SyncReplicated,
        };
        CacheJoinInfo {
            consistent_hash_factory,
            num_segments: self.num_segments,
            num_owners: self.num_owners,
            timeout: self.state_transfer_timeout.as_millis() as i64,
            cache_mode: self.mode,
            capacity_factor: if distributed { self.capacity_factor } else { 1.0 },
            persistent_uuid: Some(persistent_uuid),
            persistent_state_checksum: None,
        }
    }

    /// `memory().maxCount(n)` (strategy REMOVE): at most `n` entries, chosen for eviction by W-TinyLFU.
    pub fn with_max_count(mut self, n: i64) -> Self {
        self.memory = MemoryConfig::max_count(n);
        self
    }

    /// The application's schema.
    pub fn with_schema(mut self, schema: Arc<Schema>) -> Self {
        self.schema = schema;
        self
    }
}

/// What a command returned and whether it took effect (`command.isSuccessful()`).
#[derive(Debug, Clone, PartialEq)]
pub struct Outcome {
    /// The value the command returns.
    pub value: CacheObject,
    /// Whether the command took effect.
    pub successful: bool,
}

/// Post-notification of an applied change (the local-listener semantics build on this).
#[derive(Debug, Clone, PartialEq)]
pub struct EntryEvent {
    /// What happened to the entry.
    pub kind: EntryEventKind,
    /// The entry's key.
    pub key: CacheObject,
    /// the new value (created/modified) or the removed value
    pub value: CacheObject,
    /// The value before the change.
    pub old_value: CacheObject,
    /// `ctx.isOriginLocal()`
    pub origin_local: bool,
}

/// What an [`EntryEvent`] reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryEventKind {
    /// The entry was created.
    Created,
    /// The entry's value changed.
    Modified,
    /// The entry was removed.
    Removed,
}

/// A listener of the changes applied on a node.
pub trait EntryListener: Send + Sync {
    /// Called after each change.
    fn on_event(&self, event: &EntryEvent);
}

/// A point a test can hold a command at: after the command was applied on this node (and, on the
/// primary, replicated), before `EntryWrappingInterceptor` decides whether the topology change in
/// between forces a retry. This is where upstream's `DelayInterceptor`s block
/// (`ReplCommandRetryTest`, `.after(EntryWrappingInterceptor.class)` + `invokeNextThenAccept`).
pub trait AfterApplyHook: Send + Sync {
    /// Awaited after `command` was applied on `local`; the command continues once it resolves.
    fn after_apply(self: Arc<Self>, local: &Address, command: &WriteCommand, origin_local: bool) -> BoxFuture<'static, ()>;
}

/// Points on the originator at which a test can hold a command (upstream's `BaseAsyncInterceptor`s placed
/// after `EntryWrappingInterceptor` / before `CallInterceptor`).
pub trait ExecuteHook: Send + Sync {
    /// A write issued on this node, before it is dispatched under the topology read for it.
    fn before_write(self: Arc<Self>, _local: &Address, _command: &WriteCommand) -> BoxFuture<'static, ()> {
        Box::pin(async {})
    }
    /// A `get` issued on this node, after its value was looked up and before it is returned.
    fn after_get_lookup(self: Arc<Self>, _local: &Address, _key: &CacheObject) -> BoxFuture<'static, ()> {
        Box::pin(async {})
    }
    /// A chunk of state about to be applied on this node (`StateTransferLatchInterceptor`).
    fn before_state_apply(self: Arc<Self>, _local: &Address, _segment: i32) -> BoxFuture<'static, ()> {
        Box::pin(async {})
    }
}

mod put_map;

pub(super) struct Distribution {
    pub(super) topology_id: i32,
    pub(super) primary: Address,
    pub(super) write_owners: Vec<Address>,
    pub(super) read_owners: Vec<Address>,
}

struct Perform {
    value: CacheObject,
    successful: bool,
    non_existent: bool,
    mutation: Option<Mutation>,
}

/// An entry's value and metadata, as a read found them.
type Found = (CacheObject, Option<Metadata>);

/// A change staged by [`CacheEngine::perform`], applied by [`CacheEngine::commit`].
enum Mutation {
    Put { key: CacheObject, value: CacheObject, metadata: Option<Metadata>, segment: i32, existed: bool, old: CacheObject, old_metadata: Option<Metadata>, flags: i64 },
    Remove { key: CacheObject, removed: CacheObject, removed_metadata: Option<Metadata>, expired: bool, flags: i64 },
    /// The removal of a key this node does not hold. It is committed like any other change, so state read
    /// before the removal cannot bring the entry back (`CallInterceptor.visitRemoveCommand` marks such an entry
    /// changed and removed).
    Absent { key: CacheObject, flags: i64 },
    Clear { flags: i64 },
    /// A received state transfer entry (`PutKeyValueCommand` with `STATE_TRANSFER_FLAGS`): keeps the
    /// timestamps it was sent with.
    StatePut { entry: InternalCacheEntry, segment: i32 },
}

/// A cache's data path on one node: the container, the locks and the write, read and replication logic.
pub struct CacheEngine {
    /// The configuration.
    pub cfg: CacheConfig,
    transport: Arc<dyn CacheTransport>,
    topology: TopologySource,
    /// The node's entries.
    pub container: DataContainer,
    locks: KeyLocks,
    order: TriangleOrderManager,
    acks: AckCollector<Attempt>,
    partitioner: HashFunctionPartitioner,
    versions: NumericVersionGenerator,
    notifier: Arc<CacheNotifier>,
    hook: std::sync::Mutex<Option<Arc<dyn AfterApplyHook>>>,
    /// Orders the state transfer's writes against the cache's own.
    pub commit_manager: Arc<CommitManager>,
    execute_hook: std::sync::Mutex<Option<Arc<dyn ExecuteHook>>>,
    state_transfer: std::sync::OnceLock<Arc<StateTransferManager>>,
    /// The iterations of streams open on this node.
    pub(crate) publishers: super::stream::Publishers,
    /// `ExpirationManagerImpl.expiring`: keys with a `RemoveExpiredCommand` in flight
    expiring: std::sync::Mutex<std::collections::HashSet<Vec<u8>>>,
}

/// `MurmurHash3.hash(Object)` input for a key. Only keys whose `hashCode()` is determined by the value
/// itself are supported (`String`, `byte[]`, `Integer`, `Long`, `Boolean`, ...).
pub fn hash_key(key: &CacheObject) -> Result<HashKey, CacheError> {
    match key {
        CacheObject::Primitive(PrimitiveValue::Str(s)) => Ok(HashKey::string(s)),
        CacheObject::Primitive(PrimitiveValue::ByteArray(b)) => Ok(HashKey::Bytes(b.clone())),
        CacheObject::Primitive(PrimitiveValue::LongArray(l)) => Ok(HashKey::Longs(l.clone())),
        CacheObject::Primitive(PrimitiveValue::IntObj(i)) => Ok(HashKey::JavaHashCode(*i)),
        CacheObject::Primitive(PrimitiveValue::ShortObj(i)) => Ok(HashKey::JavaHashCode(*i as i32)),
        CacheObject::Primitive(PrimitiveValue::ByteObj(i)) => Ok(HashKey::JavaHashCode(*i as i32)),
        CacheObject::Primitive(PrimitiveValue::CharObj(i)) => Ok(HashKey::JavaHashCode(*i as i32)),
        CacheObject::Primitive(PrimitiveValue::LongObj(l)) => Ok(HashKey::JavaHashCode(long_hash_code(*l))),
        CacheObject::Primitive(PrimitiveValue::BooleanObj(b)) => Ok(HashKey::JavaHashCode(boolean_hash_code(*b))),
        other => Err(CacheError::Unsupported(format!("cannot compute a segment for key {other:?}"))),
    }
}

fn display_key(key: &CacheObject) -> String {
    key.as_str().map(String::from).unwrap_or_else(|| format!("{key:?}"))
}

impl CacheEngine {
    /// The engine of the cache `cfg` describes, sending over `transport` in the topology `topology` returns.
    pub fn new(cfg: CacheConfig, transport: Arc<dyn CacheTransport>, topology: TopologySource) -> Arc<Self> {
        let partitioner = HashFunctionPartitioner::new(cfg.num_segments).expect("positive segment count");
        let mode = if cfg.mode == ClusterMode::DistSync { CacheMode::DistSync } else { CacheMode::ReplSync };
        let container = DataContainerFactory::construct(mode, &cfg.memory).expect("a container this port can build");
        Arc::new_cyclic(|me| {
            let notifier = Arc::new(CacheNotifier::new(NotifierConfig::new(&cfg.name, mode), Arc::new(EngineLogic(me.clone()))));
            let (current, segments) = (topology.clone(), cfg.num_segments as usize);
            Self {
                order: TriangleOrderManager::new(segments, move || current().map_or(-1, |t| t.topology_id)),
                acks: AckCollector::default(),
                cfg,
                transport,
                topology,
                container,
                locks: KeyLocks::default(),
                partitioner,
                versions: NumericVersionGenerator::default(),
                notifier,
                hook: std::sync::Mutex::new(None),
                commit_manager: Arc::new(CommitManager::new()),
                execute_hook: std::sync::Mutex::new(None),
                state_transfer: std::sync::OnceLock::new(),
                publishers: Default::default(),
                expiring: std::sync::Mutex::new(std::collections::HashSet::new()),
            }
        })
    }

    pub(super) fn transport(&self) -> &Arc<dyn CacheTransport> {
        &self.transport
    }

    pub(super) fn members(&self) -> Vec<Address> {
        self.transport.members()
    }

    /// The local node's address.
    pub fn address(&self) -> Address {
        self.transport.address()
    }

    /// This cache's `CacheNotifier` (`cache.getAdvancedCache().getComponentRegistry().getComponent(CacheNotifier.class)`).
    pub fn notifier(&self) -> &Arc<CacheNotifier> {
        &self.notifier
    }

    /// Register a post-notification observer of created/modified/removed entries: a plain listener
    /// (not clustered) with those three methods, delivered through the [`CacheNotifier`] like any other.
    pub fn add_listener(&self, l: Arc<dyn EntryListener>) {
        let handler = move |e: &Event| {
            let kind = match e.kind {
                EventKind::CacheEntryCreated => EntryEventKind::Created,
                EventKind::CacheEntryModified => EntryEventKind::Modified,
                EventKind::CacheEntryRemoved => EntryEventKind::Removed,
                _ => return,
            };
            // the removed value is the event's old value once the entry is gone
            let value = if kind == EntryEventKind::Removed { e.old_value.clone() } else { e.value.clone() };
            l.on_event(&EntryEvent { kind, key: e.key.clone(), value, old_value: e.old_value.clone(), origin_local: e.origin_local });
        };
        let def = ListenerDefinition::new(
            "EntryListenerAdapter",
            ListenerAttrs { observation: crate::notify::listener_registration::Observation::Post, ..ListenerAttrs::default() },
            vec![ListenerMethod::new("on_event", &[EventKind::CacheEntryCreated, EventKind::CacheEntryModified, EventKind::CacheEntryRemoved], handler)],
        );
        self.notifier.add_listener(&def).expect("the adapter is a valid listener");
    }

    /// `AdvancedCache.addListener(listener, filter, converter)`.
    pub fn add_cache_listener(&self, listener: &Arc<ListenerDefinition>, filters: ListenerFilters) -> Result<(), NotifierError> {
        self.notifier.add_listener_filtered(listener, filters)
    }

    /// Replace this node's clock for this cache (`TestingUtil.replaceComponent(manager, TimeService.class, ts, true)`).
    pub fn set_time_service(&self, ts: Arc<dyn super::time_service::TimeService>) {
        self.container.set_time_service(ts);
    }

    /// `LockManager.isLocked(key)` on this node.
    pub fn is_locked(&self, key: &CacheObject) -> bool {
        self.locks.is_locked(&key_bytes(key))
    }

    /// `AdvancedCache.lock(key)` for a non-transactional caller: take this node's lock on the key and
    /// hold it until the guard is dropped (only the primary's lock is ever contended).
    pub async fn lock_key(&self, key: &CacheObject, timeout: Duration) -> Result<super::locking::KeyLockGuard, CacheError> {
        self.locks.lock(&key_bytes(key), &display_key(key), "test", timeout).await.map_err(|e| CacheError::Timeout(e.message))
    }

    /// Sets the hook commands pass on the originator, or removes it with `None`.
    pub fn set_execute_hook(&self, hook: Option<Arc<dyn ExecuteHook>>) {
        *self.execute_hook.lock().unwrap() = hook;
    }

    fn execute_hook(&self) -> Option<Arc<dyn ExecuteHook>> {
        self.execute_hook.lock().unwrap().clone()
    }

    /// Sets the hook commands pass after being applied, or removes it with `None`.
    pub fn set_after_apply_hook(&self, hook: Option<Arc<dyn AfterApplyHook>>) {
        *self.hook.lock().unwrap() = hook;
    }

    /// The id of the topology this engine currently runs commands under.
    pub fn topology_id(&self) -> Option<i32> {
        (self.topology)().map(|t| t.topology_id)
    }

    /// The segment `key` maps to.
    pub fn segment_of(&self, key: &CacheObject) -> Result<i32, CacheError> {
        if let Some(groupers) = &self.cfg.groups {
            let group = groupers.iter().fold(None, |group, g| g.compute_group(key, group));
            if let Some(group) = group {
                return Ok(self.partitioner.get_segment(&HashKey::string(&group)));
            }
        }
        let hash = match key {
            // a message's hash code is its class's, which the schema knows
            CacheObject::User(u) => {
                HashKey::JavaHashCode(self.cfg.schema.java_hash_code(u).map_err(|e| CacheError::Unsupported(e.to_string()))?)
            }
            other => hash_key(other)?,
        };
        Ok(self.partitioner.get_segment(&hash))
    }

    pub(super) fn current_topology(&self) -> Result<CacheTopology, CacheError> {
        (self.topology)().ok_or(CacheError::NotRunning)
    }

    pub(super) fn distribution(&self, topology: &CacheTopology, segment: i32) -> Result<Distribution, CacheError> {
        let write = topology.write_consistent_hash().ok_or(CacheError::NotRunning)?;
        let read = topology.read_consistent_hash().ok_or(CacheError::NotRunning)?;
        let seg = segment as usize;
        // the segment of a remote command comes off the wire
        if seg >= write.num_segments() || seg >= read.num_segments() {
            return Err(CacheError::Remote(format!("segment {segment} of {}", write.num_segments())));
        }
        Ok(Distribution {
            topology_id: topology.topology_id,
            primary: write.locate_primary_owner_for_segment(seg).clone(),
            write_owners: write.locate_owners_for_segment(seg),
            read_owners: read.locate_owners_for_segment(seg),
        })
    }

    /// `(primary owner, write owners)` of the key's segment in the current topology.
    pub fn owners_of(&self, key: &CacheObject) -> Result<(Address, Vec<Address>), CacheError> {
        let topology = self.current_topology()?;
        let dist = self.distribution(&topology, self.segment_of(key)?)?;
        Ok((dist.primary, dist.write_owners))
    }

    // ------------------------------------------------------------------ originator

    /// Run a write command issued on this node and return its outcome. With `FAIL_SILENTLY` a write that
    /// fails returns nothing instead of the error (`InvocationContextInterceptor.rethrowException`). A cache that is
    /// not running refuses the write aloud all the same, as `visitCommand` does before it looks at the flags.
    pub async fn execute(self: &Arc<Self>, mut cmd: WriteCommand) -> Result<Outcome, CacheError> {
        if let WriteCommand::PutMap(map) = cmd {
            self.execute_put_map(map).await?;
            return Ok(Outcome { value: CacheObject::Null, successful: true });
        }
        self.stamp_version(&mut cmd);
        let deadline = tokio::time::Instant::now() + self.cfg.remote_timeout;
        let mut topology = self.current_topology()?;
        loop {
            cmd.set_topology_id(topology.topology_id);
            if let Some(h) = self.execute_hook() {
                h.before_write(&self.address(), &cmd).await;
            }
            let attempt = if cmd.has_any_flag(flags::CACHE_MODE_LOCAL) {
                // handleNonTxWriteCommand: a local-mode command is applied here and goes nowhere
                self.perform(&cmd, true).map_err(Attempt::Fail).map(|p| {
                    self.commit(p.mutation, true);
                    Outcome { value: p.value, successful: p.successful }
                })
            } else if matches!(cmd, WriteCommand::Clear(_)) {
                self.clear_on_originator(&cmd).await
            } else {
                let segment = cmd.segment().expect("data write has a segment");
                let dist = match self.distribution(&topology, segment) {
                    Ok(dist) => dist,
                    Err(e) => return Self::failed(&cmd, e),
                };
                if dist.primary == self.address() {
                    self.apply_on_primary(cmd.clone(), true, &dist).await
                } else if self.is_distributed() {
                    self.forward_and_await_backups(&cmd, &dist).await
                } else {
                    self.forward_to_primary(&cmd, &dist.primary).await
                }
            };
            match attempt {
                Err(Attempt::Retry) => {
                    // StateTransferInterceptor.handleExceptionOnNonTxWriteReturn: retry with the
                    // next topology, the COMMAND_RETRY flag and the retry matcher (`:323-336`)
                    cmd.set_value_matcher(cmd.value_matcher().for_retry());
                    cmd.set_flags(cmd.flags() | flags::COMMAND_RETRY);
                    topology = match self.await_retry_topology(topology.topology_id, deadline).await.and_then(|()| self.current_topology()) {
                        Ok(t) => t,
                        Err(e) => return Self::failed(&cmd, e),
                    };
                }
                Err(Attempt::Fail(e)) => return Self::failed(&cmd, e),
                Ok(o) => return Ok(o),
            }
        }
    }

    /// What the originator makes of a write that failed.
    fn failed(cmd: &WriteCommand, error: CacheError) -> Result<Outcome, CacheError> {
        if !cmd.has_any_flag(flags::FAIL_SILENTLY) {
            return Err(error);
        }
        log::trace!("Write failed, failing silently: {error}");
        Ok(Outcome { value: CacheObject::Null, successful: false })
    }

    /// Before a retry: the topology after `id`, or the timeout.
    pub(super) async fn await_retry_topology(&self, id: i32, deadline: tokio::time::Instant) -> Result<(), CacheError> {
        tokio::time::sleep(Duration::from_millis(1)).await;
        if self.wait_for_topology_after(id, deadline).await {
            Ok(())
        } else {
            Err(CacheError::Timeout(format!("ISPN000476: Timed out waiting for topology {}", id + 1)))
        }
    }

    async fn wait_for_topology_after(&self, id: i32, deadline: tokio::time::Instant) -> bool {
        loop {
            if (self.topology)().is_some_and(|t| t.topology_id > id) {
                return true;
            }
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// `VersionInterceptor.visitReplaceCommand` (`interceptors/impl/VersionInterceptor.java:25-37`).
    fn stamp_version(&self, cmd: &mut WriteCommand) {
        if let WriteCommand::Replace(r) = cmd {
            let m = r.metadata.get_or_insert(Metadata::DEFAULT);
            if m.version.is_none() {
                let members = self.transport.members();
                let rank = members.iter().position(|a| *a == self.address()).map(|i| i as i32 + 1).unwrap_or(0);
                m.version = Some(self.versions.generate_new(self.transport.view_id(), rank));
            }
        }
    }

    async fn forward_to_primary(&self, cmd: &WriteCommand, primary: &Address) -> Result<Outcome, Attempt> {
        let request = CacheRpcCommand::single(&self.cfg.name, cmd.clone()).to_bytes();
        let answer = self.transport.invoke(primary, request, self.cfg.remote_timeout).await;
        match answer {
            Err(RemoteError::Suspect(_)) => Err(Attempt::Retry),
            Err(RemoteError::Timeout) => Err(Attempt::Fail(CacheError::Timeout(format!(
                "ISPN000476: Timed out waiting for responses for request from {}",
                self.address_string()
            )))),
            Err(RemoteError::Other(m)) => Err(Attempt::Fail(CacheError::Remote(m))),
            Ok(None) => Ok(Outcome { value: CacheObject::Null, successful: true }),
            Ok(Some(r)) => response_to_outcome(r),
        }
    }

    fn is_distributed(&self) -> bool {
        self.cfg.mode == ClusterMode::DistSync
    }

    /// `TriangleDistributionInterceptor.localWriteInvocation`: the originator is not the primary owner. It waits
    /// for the primary's answer and then, if the write took effect, for an ack of every backup owner (itself
    /// included, when it is one: it applies the write when the primary sends it).
    async fn forward_and_await_backups(&self, cmd: &WriteCommand, dist: &Distribution) -> Result<Outcome, Attempt> {
        let backups = dist.write_owners.iter().filter(|o| **o != dist.primary).map(|o| (o.clone(), None)).collect();
        let id = cmd.invocation_id().expect("data write has an invocation id").id;
        let wait = self.acks.register(id, dist.topology_id, backups);
        // registered first, then the topology checked: a wait registered under a replaced topology would only time out
        if self.topology_id() != Some(dist.topology_id) {
            return Err(Attempt::Retry);
        }
        let outcome = self.forward_to_primary(cmd, &dist.primary).await?;
        if outcome.successful {
            self.await_acks(wait).await?;
        }
        Ok(outcome)
    }

    async fn await_acks(&self, mut wait: super::triangle::AckWait<Attempt>) -> Result<(), Attempt> {
        match tokio::time::timeout(self.cfg.remote_timeout, &mut wait.done).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(Attempt::Fail(CacheError::NotRunning)),
            Err(_) => Err(Attempt::Fail(CacheError::Timeout(format!("ISPN000427: Timeout after {:?} waiting for acks", self.cfg.remote_timeout)))),
        }
    }

    /// `sendToBackups`: the backup form of `cmd`, numbered in its segment's order, to every backup owner.
    fn send_to_backups(&self, cmd: &WriteCommand, segment: i32, backups: &[Address]) -> Result<(), Attempt> {
        let sequence = self.order.next(segment as usize, cmd.topology_id()).map_err(|OutdatedTopology| Attempt::Retry)?;
        let backup = BackupWrite::from_command(cmd, sequence).expect("a data write has a backup form");
        let request = CacheRpcCommand { cache_name: self.cfg.name.clone(), payload: CacheRpcPayload::BackupWrite(backup) }.to_bytes();
        for target in backups {
            self.transport.send(target, request.clone());
        }
        Ok(())
    }

    fn address_string(&self) -> String {
        format!("{:?}", self.address())
    }

    /// `visitClearCommand` on the originator: remote first, then locally.
    async fn clear_on_originator(&self, cmd: &WriteCommand) -> Result<Outcome, Attempt> {
        let request = CacheRpcCommand::single(&self.cfg.name, cmd.clone()).to_bytes();
        for (_, r) in self.transport.invoke_on_all(request, self.cfg.remote_timeout).await {
            match r {
                Ok(Some(Response::Exception(t))) => return Err(Attempt::Fail(exception_error(*t))),
                Ok(_) | Err(RemoteError::Suspect(_)) => {}
                Err(RemoteError::Timeout) => return Err(Attempt::Fail(CacheError::Timeout("ISPN000476: Timed out waiting for responses".into()))),
                Err(RemoteError::Other(m)) => return Err(Attempt::Fail(CacheError::Remote(m))),
            }
        }
        self.clear_local(true, cmd.flags());
        Ok(Outcome { value: CacheObject::Null, successful: true })
    }

    /// `CallInterceptor.visitClearCommand` and `commitClearCommand`: a pre-notification for every live entry
    /// before the clear (`CallInterceptor.java:481-491`), then the entries are removed one by one, expired
    /// ones included, each followed by a post `CacheEntryRemoved` (`ClusteringDependentLogic.java:244-259`).
    /// There is no "cleared" event: a listener sees N per-key removals on every node.
    fn clear_local(&self, origin_local: bool, flags: i64) {
        let ctx = Self::ctx(origin_local);
        let info = CommandInfo { flags, segment: None };
        if self.notifier.has_listener(EventKind::CacheEntryRemoved) {
            for e in self.container.entries() {
                Self::report(self.notifier.notify_cache_entry_removed(&e.key, &e.value, e.metadata, true, &ctx, Some(&info)));
            }
        }
        // EntryWrappingInterceptor commits the ClearCacheEntry: the container is emptied entry by entry
        for e in self.container.clear() {
            Self::report(self.notifier.notify_cache_entry_removed(&e.key, &e.value, e.metadata, false, &ctx, Some(&info)));
        }
    }

    fn ctx(origin_local: bool) -> InvocationContext {
        InvocationContext { origin_local, in_tx_scope: false }
    }

    /// A synchronous listener that threw: upstream propagates the `CacheListenerException` to the writer;
    /// here the write has already been applied and replicated, so it is logged.
    fn report(r: Result<(), NotifierError>) {
        if let Err(e) = r {
            log::warn!("{e}");
        }
    }

    // ------------------------------------------------------------------ primary

    /// `CacheTopologyUtil.checkTopology` (`util/CacheTopologyUtil.java:27-39`): a command stamped with
    /// another topology id than this node's current one is refused with `OutdatedTopologyException`.
    fn check_topology_at_start(&self, f: i64, topology_id: i32, current_id: i32) -> Result<(), Attempt> {
        if f & (flags::SKIP_OWNERSHIP_CHECK | flags::CACHE_MODE_LOCAL) != 0 {
            return Ok(());
        }
        if topology_id >= 0 && topology_id != current_id { Err(Attempt::Retry) } else { Ok(()) }
    }

    /// `EntryWrappingInterceptor.checkTopology` (`:624-669`), run once the command was applied: when the
    /// topology moved on during the execution and the key gained an owner since this node started
    /// executing it, the command must be retried so the new owner sees it.
    fn check_topology_after_apply(&self, cmd: &WriteCommand, start_owners: &[Address]) -> Result<(), Attempt> {
        if cmd.has_any_flag(flags::CACHE_MODE_LOCAL) {
            return Ok(());
        }
        let Some(segment) = cmd.segment() else { return Ok(()) };
        if self.gained_owner(cmd.topology_id(), segment, start_owners) { Err(Attempt::Retry) } else { Ok(()) }
    }

    /// Whether `segment` has an owner that `start_owners`, of the topology `topology_id`, does not.
    fn gained_owner(&self, topology_id: i32, segment: i32, start_owners: &[Address]) -> bool {
        let Ok(now) = self.current_topology() else { return false };
        if topology_id == -1 || now.topology_id == topology_id {
            return false;
        }
        self.distribution(&now, segment).is_ok_and(|d| !d.write_owners.iter().all(|o| start_owners.contains(o)))
    }

    async fn run_hook(&self, cmd: &WriteCommand, origin_local: bool) {
        let hook = self.hook.lock().unwrap().clone();
        if let Some(h) = hook {
            h.after_apply(&self.address(), cmd, origin_local).await;
        }
    }

    async fn apply_on_primary(self: &Arc<Self>, mut cmd: WriteCommand, origin_local: bool, dist: &Distribution) -> Result<Outcome, Attempt> {
        self.check_topology_at_start(cmd.flags(), cmd.topology_id(), dist.topology_id)?;
        // `TriangleDistributionInterceptor.localPrimaryOwnerWrite` / `remotePrimaryOwnerWrite`: a Java originator
        // retries with the flag alone and leaves the matcher to the primary owner. Without it a retried conditional
        // remove that finds nothing would fail here and never reach a backup that missed the first attempt's removal.
        if self.is_distributed() && cmd.has_any_flag(flags::COMMAND_RETRY) {
            cmd.set_value_matcher(cmd.value_matcher().for_retry());
        }
        let key = cmd.key().expect("data write has a key").clone();
        let _guard = if cmd.has_any_flag(flags::SKIP_LOCKING) {
            None
        } else {
            let timeout = if cmd.has_any_flag(flags::ZERO_LOCK_ACQUISITION_TIMEOUT) { Duration::ZERO } else { self.cfg.lock_acquisition_timeout };
            let requestor = cmd.invocation_id().map(requestor).unwrap_or_default();
            Some(
                self.locks
                    .lock(&key_bytes(&key), &display_key(&key), &requestor, timeout)
                    .await
                    .map_err(|e| Attempt::Fail(CacheError::Timeout(e.message)))?,
            )
        };
        let result = self.perform(&cmd, origin_local).map_err(Attempt::Fail)?;
        // RemoveCommand.shouldReplicate: a remove of a missing key is not replicated. A retried one is (as is a
        // computeIfPresent), which Java does not do: this node may have applied the first attempt as a backup,
        // while another owner did not.
        let replicate = if result.non_existent {
            cmd.has_any_flag(flags::COMMAND_RETRY) && (result.successful || matches!(cmd, WriteCommand::Compute(_)))
        } else {
            result.successful
        };
        let removes_nothing = result.non_existent && matches!(cmd, WriteCommand::Remove(_));
        if !self.is_distributed() {
            if replicate && dist.write_owners.len() > 1 {
                self.broadcast_backup(&mut cmd).await?;
            }
        } else if (result.non_existent && replicate) || (result.successful && !(origin_local && removes_nothing)) {
            // remotePrimaryOwnerWrite replicates a remove of nothing too: the originator, which may be a backup,
            // waits for the acks of every successful write
            let backups: Vec<Address> = dist.write_owners.iter().filter(|o| **o != dist.primary).cloned().collect();
            if !backups.is_empty() {
                let segment = cmd.segment().expect("data write has a segment");
                let wait = origin_local.then(|| {
                    let acks = backups.iter().map(|b| (b.clone(), None)).collect();
                    self.acks.register(cmd.invocation_id().expect("data write has an invocation id").id, dist.topology_id, acks)
                });
                match self.compute_result(&cmd, &result, dist) {
                    Some(written) => self.send_to_backups(&written, segment, &backups)?,
                    None => self.send_to_backups(&cmd, segment, &backups)?,
                }
                if let Some(wait) = wait {
                    self.await_acks(wait).await?;
                }
            }
        }
        self.run_hook(&cmd, origin_local).await;
        self.check_topology_after_apply(&cmd, &dist.write_owners)?;
        self.commit(result.mutation, origin_local);
        Ok(Outcome { value: result.value, successful: result.successful })
    }

    /// What a compute wrote here, as the plain write its backups get in its place when the function could give them
    /// another value. `None` when they can run the function themselves.
    ///
    /// Infinispan 15.0.19 always sends the function. A backup that does not read the segment yet then asks an owner
    /// for the value to run it on, and this node, which does not wait for the backups of a remote originator, may
    /// already answer with the new one. A retry meets backups that did and did not apply the first attempt. Either way
    /// an owner would apply the function twice and keep a value no other owner has.
    fn compute_result(&self, cmd: &WriteCommand, result: &Perform, dist: &Distribution) -> Option<WriteCommand> {
        let WriteCommand::Compute(c) = cmd else { return None };
        if !cmd.has_any_flag(flags::COMMAND_RETRY) && dist.write_owners.iter().all(|o| dist.read_owners.contains(o)) {
            return None;
        }
        let (key, invocation_id) = (c.key.clone(), c.invocation_id.clone());
        Some(match &result.mutation {
            Some(Mutation::Put { value, .. }) => WriteCommand::Put(PutKeyValue {
                key,
                value: value.clone(),
                segment: c.segment,
                metadata: c.metadata,
                value_matcher: ValueMatcher::MatchAlways,
                invocation_id,
                flags: c.flags,
                put_if_absent: false,
                return_entry: false,
                topology_id: c.topology_id,
                internal_metadata: c.internal_metadata,
            }),
            _ => WriteCommand::Remove(Remove {
                key,
                value: CacheObject::Null,
                return_entry: false,
                segment: c.segment,
                metadata: None,
                flags: c.flags,
                value_matcher: ValueMatcher::MatchAlways,
                invocation_id,
                topology_id: c.topology_id,
                internal_metadata: c.internal_metadata,
            }),
        })
    }

    /// `primaryReturnHandler`'s synchronous branch: `invokeCommandOnAll` with the matcher reset to
    /// `MATCH_ALWAYS` and `IGNORE_RETURN_VALUES | BACKUP_WRITE`.
    async fn broadcast_backup(&self, cmd: &mut WriteCommand) -> Result<(), Attempt> {
        let mut backup = cmd.clone();
        backup.set_value_matcher(ValueMatcher::MatchAlways);
        backup.set_flags(backup.flags() | flags::IGNORE_RETURN_VALUES | flags::BACKUP_WRITE);
        if let Ok(t) = self.current_topology() {
            backup.set_topology_id(t.topology_id);
        }
        self.invoke_backups(backup).await
    }

    /// A primary owner's copy of `backup` to every member, waited for.
    async fn invoke_backups(&self, backup: WriteCommand) -> Result<(), Attempt> {
        let request = CacheRpcCommand::single(&self.cfg.name, backup).to_bytes();
        for (_, r) in self.transport.invoke_on_all(request, self.cfg.remote_timeout).await {
            match r {
                // ignoreLeavers: a member that left or does not run the cache is not an error
                Ok(Some(Response::CacheNotFound)) | Err(RemoteError::Suspect(_)) => {}
                Ok(Some(Response::Exception(t))) if matches!(t.kind, ExceptionKind::OutdatedTopology { .. }) => return Err(Attempt::Retry),
                Ok(Some(Response::Exception(t))) => return Err(Attempt::Fail(exception_error(*t))),
                Ok(_) => {}
                Err(RemoteError::Timeout) => {
                    return Err(Attempt::Fail(CacheError::Timeout(format!(
                        "ISPN000476: Timed out waiting for responses for request from {}",
                        self.address_string()
                    ))));
                }
                Err(RemoteError::Other(m)) => return Err(Attempt::Fail(CacheError::Remote(m))),
            }
        }
        Ok(())
    }

    // ------------------------------------------------------------------ CallInterceptor

    fn eq(&self, a: &CacheObject, b: &CacheObject) -> bool {
        if let (CacheObject::User(x), CacheObject::User(y)) = (a, b)
            && !x.same_instance(y)
            && let Some(equal) = self.cfg.schema.equals(x, y)
        {
            return equal;
        }
        java_equals(a, b)
    }

    /// Run `cmd` against the entries of this node: `CallInterceptor.visit*Command`. Nothing is written
    /// to the container yet: like upstream's invocation context, the change is staged in the returned
    /// [`Perform`] and only [`CacheEngine::commit`] makes it visible, after the primary replicated it and
    /// `EntryWrappingInterceptor.checkTopology` accepted the topology (so a retried command starts from
    /// the unchanged container).
    fn perform(&self, cmd: &WriteCommand, origin_local: bool) -> Result<Perform, CacheError> {
        self.perform_loaded(cmd, origin_local, None)
    }

    /// [`CacheEngine::perform`] with the previous value of a compute taken from `loaded` instead of this node's
    /// container.
    fn perform_loaded(&self, cmd: &WriteCommand, origin_local: bool, loaded: Option<Option<Found>>) -> Result<Perform, CacheError> {
        let p = self.perform_command(cmd, loaded)?;
        if let Some(m) = &p.mutation {
            self.notify_pre(m, cmd, origin_local);
        }
        Ok(p)
    }

    /// The pre-notifications `CallInterceptor` raises while it applies a command to the context entry
    /// (`performPut` `:211-213`, `performRemove` `:296`, compute `:411-424`, clear `:481-491`).
    fn notify_pre(&self, m: &Mutation, cmd: &WriteCommand, origin_local: bool) {
        let ctx = Self::ctx(origin_local);
        let info = CommandInfo { flags: cmd.flags(), segment: cmd.segment() };
        match m {
            Mutation::Put { key, value, metadata, existed, old, old_metadata, flags: f, .. } => {
                if f & flags::PUT_FOR_STATE_TRANSFER != 0 {
                    return;
                }
                let r = if *existed {
                    self.notifier.notify_cache_entry_modified(key, value, *metadata, old, *old_metadata, true, &ctx, Some(&info))
                } else {
                    self.notifier.notify_cache_entry_created(key, value, *metadata, true, &ctx, Some(&info))
                };
                Self::report(r);
            }
            // performRemove(.., notifyRemove = false) for an expiration: no pre event
            Mutation::Remove { expired: true, .. } => {}
            Mutation::Remove { key, removed, removed_metadata, .. } => {
                Self::report(self.notifier.notify_cache_entry_removed(key, removed, *removed_metadata, true, &ctx, Some(&info)));
            }
            Mutation::Clear { .. } => {
                if self.notifier.has_listener(EventKind::CacheEntryRemoved) {
                    for e in self.container.entries() {
                        Self::report(self.notifier.notify_cache_entry_removed(&e.key, &e.value, e.metadata, true, &ctx, Some(&info)));
                    }
                }
            }
            Mutation::Absent { .. } | Mutation::StatePut { .. } => {}
        }
    }

    fn perform_command(&self, cmd: &WriteCommand, loaded: Option<Option<Found>>) -> Result<Perform, CacheError> {
        // a putAll is applied entry by entry (`put_map`), never here
        let ok = |value: CacheObject, mutation: Option<Mutation>| Perform { value, successful: true, non_existent: false, mutation };
        let fail = |value: CacheObject| Perform { value, successful: false, non_existent: false, mutation: None };
        let opt = |o: &Option<CacheObject>| o.clone().unwrap_or(CacheObject::Null);
        match cmd {
            WriteCommand::Put(c) => {
                if c.value_matcher == ValueMatcher::MatchNever {
                    return Ok(fail(CacheObject::Null));
                }
                let prev_entry = self.container.peek(&c.key);
                let prev_meta = prev_entry.as_ref().and_then(|e| e.metadata);
                let prev = prev_entry.map(|e| e.value);
                if !c.value_matcher.matches(prev.as_ref(), &CacheObject::Null, &c.value, &|a, b| self.eq(a, b)) {
                    return Ok(fail(opt(&prev)));
                }
                // performPut: the previous value, except when retrying a putIfAbsent (expected: null)
                let response = if c.value_matcher != ValueMatcher::MatchExpectedOrNew { opt(&prev) } else { CacheObject::Null };
                let mutation = Mutation::Put {
                    key: c.key.clone(),
                    value: c.value.clone(),
                    metadata: c.metadata,
                    segment: c.segment,
                    existed: prev.is_some(),
                    old: opt(&prev),
                    old_metadata: prev_meta,
                    flags: c.flags,
                };
                Ok(ok(response, Some(mutation)))
            }
            WriteCommand::Replace(c) => {
                if c.value_matcher == ValueMatcher::MatchNever {
                    return Ok(fail(CacheObject::Null));
                }
                let prev_entry = self.container.peek(&c.key);
                let prev_meta = prev_entry.as_ref().and_then(|e| e.metadata);
                let prev = prev_entry.map(|e| e.value);
                if c.value_matcher.matches(prev.as_ref(), &c.old_value, &c.new_value, &|a, b| self.eq(a, b)) {
                    // notifyCacheEntryModified(..., expectedValue == null ? prevValue : expectedValue, ...)
                    let old = if c.old_value.is_null() { opt(&prev) } else { c.old_value.clone() };
                    let mutation = Mutation::Put {
                        key: c.key.clone(),
                        value: c.new_value.clone(),
                        metadata: c.metadata,
                        segment: c.segment,
                        existed: true,
                        old,
                        old_metadata: prev_meta,
                        flags: c.flags,
                    };
                    let response = if c.old_value.is_null() { opt(&prev) } else { CacheObject::Primitive(PrimitiveValue::BooleanObj(true)) };
                    return Ok(ok(response, Some(mutation)));
                }
                Ok(fail(if c.old_value.is_null() { opt(&prev) } else { CacheObject::Primitive(PrimitiveValue::BooleanObj(false)) }))
            }
            WriteCommand::Remove(c) => {
                if c.value_matcher == ValueMatcher::MatchNever {
                    return Ok(fail(CacheObject::Null));
                }
                let conditional = !c.value.is_null();
                let boolean = |b: bool| CacheObject::Primitive(PrimitiveValue::BooleanObj(b));
                let prev_entry = self.container.peek(&c.key);
                let prev_meta = prev_entry.as_ref().and_then(|e| e.metadata);
                let prev = prev_entry.map(|e| e.value);
                let Some(prev) = prev else {
                    // nothing to remove
                    return Ok(if c.value_matcher.matches(None, &c.value, &CacheObject::Null, &|a, b| self.eq(a, b)) {
                        let absent = Mutation::Absent { key: c.key.clone(), flags: c.flags };
                        Perform { value: if conditional { boolean(true) } else { CacheObject::Null }, successful: true, non_existent: true, mutation: Some(absent) }
                    } else {
                        Perform { value: boolean(false), successful: false, non_existent: true, mutation: None }
                    });
                };
                if !c.value_matcher.matches(Some(&prev), &c.value, &CacheObject::Null, &|a, b| self.eq(a, b)) {
                    return Ok(fail(boolean(false)));
                }
                let response = if conditional {
                    boolean(true)
                } else if c.value_matcher != ValueMatcher::MatchExpectedOrNew {
                    prev.clone()
                } else {
                    c.value.clone()
                };
                Ok(ok(response, Some(Mutation::Remove { key: c.key.clone(), removed: prev, removed_metadata: prev_meta, expired: false, flags: c.flags })))
            }
            WriteCommand::Compute(c) => {
                let loaded = loaded.unwrap_or_else(|| self.container.peek(&c.key).map(|e| (e.value, e.metadata)));
                let prev_meta = loaded.as_ref().and_then(|(_, m)| *m);
                let prev = loaded.map(|(v, _)| v);
                // A backup gets a compute only when the primary's took effect, so finding nothing here means the
                // entry is gone: Java's function returns nothing for the value it loaded, and this records that.
                let absent = || (c.flags & flags::BACKUP_WRITE != 0).then(|| Mutation::Absent { key: c.key.clone(), flags: c.flags });
                if c.compute_if_present && prev.is_none() {
                    return Ok(Perform { value: CacheObject::Null, successful: false, non_existent: true, mutation: absent() });
                }
                let new = self.cfg.schema.read_bi_function(&c.function.function).and_then(|f| f.apply(&c.key, prev.as_ref())).map_err(|e| CacheError::Function(e.to_string()))?;
                match (prev, new) {
                    (None, None) => Ok(ok(CacheObject::Null, absent())),
                    (Some(old), Some(new)) => Ok(ok(
                        new.clone(),
                        Some(Mutation::Put { key: c.key.clone(), value: new, metadata: c.metadata, segment: c.segment, existed: true, old, old_metadata: prev_meta, flags: c.flags }),
                    )),
                    (Some(old), None) => Ok(ok(CacheObject::Null, Some(Mutation::Remove { key: c.key.clone(), removed: old, removed_metadata: prev_meta, expired: false, flags: c.flags }))),
                    (None, Some(new)) => Ok(ok(
                        new.clone(),
                        Some(Mutation::Put { key: c.key.clone(), value: new, metadata: c.metadata, segment: c.segment, existed: false, old: CacheObject::Null, old_metadata: None, flags: c.flags }),
                    )),
                }
            }
            WriteCommand::RemoveExpired(c) => {
                let boolean = |b: bool| CacheObject::Primitive(PrimitiveValue::BooleanObj(b));
                // the raw entry: the write path sees an expired entry too
                let raw = self.container.peek_including_expired(&c.key);
                let removal = |e: &StoredEntry| Mutation::Remove { key: c.key.clone(), removed: e.value.clone(), removed_metadata: e.metadata, expired: true, flags: c.flags };
                // When it isn't the primary owner, just accept the removal as is, trusting the primary did the appropriate checks
                if c.flags & flags::BACKUP_WRITE != 0 {
                    let mutation = raw.as_ref().map(removal).unwrap_or_else(|| Mutation::Absent { key: c.key.clone(), flags: c.flags });
                    return Ok(ok(boolean(true), Some(mutation)));
                }
                let Some(e) = raw else {
                    // Nothing to remove since the entry doesn't exist - assume command was successful
                    return Ok(ok(boolean(true), None));
                };
                let matcher = cmd.value_matcher();
                let value_matches = matcher.matches(Some(&e.value), &c.value, &CacheObject::Null, &|a, b| self.eq(a, b));
                let lifespan = e.metadata.map(|m| m.lifespan_ms()).unwrap_or(-1);
                let remove = match c.lifespan {
                    // a max idle expiration (lifespan null) skips the lifespan checks
                    None => value_matches,
                    // the entry must have a positive lifespan, the one the expiring node saw, the value must still be
                    // the same, and it must still be expired within CLOCK_BUFFER of this node's clock
                    Some(l) => lifespan > 0 && lifespan == l && value_matches && is_expired_mortal(l, e.created, self.container.now() + CLOCK_BUFFER),
                };
                if remove { Ok(ok(boolean(true), Some(removal(&e)))) } else { Ok(fail(boolean(false))) }
            }
            WriteCommand::Clear(_) => Ok(ok(CacheObject::Null, Some(Mutation::Clear { flags: cmd.flags() }))),
            WriteCommand::PutMap(_) => Err(CacheError::Unsupported("a putAll has no single key".into())),
        }
    }

    /// `EntryWrappingInterceptor`'s commit of the context entries (`ClusteringDependentLogic.commitEntry`),
    /// followed by the post notifications (`NotifyHelper.entryCommitted`: none for state transfer).
    fn commit(&self, mutation: Option<Mutation>, origin_local: bool) {
        let Some(m) = mutation else { return };
        let fire = |f: i64| f & (flags::SKIP_LISTENER_NOTIFICATION | flags::PUT_FOR_STATE_TRANSFER) == 0;
        let op = |f: i64| if f & flags::PUT_FOR_STATE_TRANSFER != 0 { CommitFlag::PutForStateTransfer } else { CommitFlag::Normal };
        let ctx = Self::ctx(origin_local);
        match m {
            Mutation::Put { key, value, metadata, segment, existed, old, old_metadata, flags } => {
                // CommitManager.commit: a normal commit during state transfer is remembered so a later
                // state transfer entry for the key is dropped
                let applied = self.commit_if_owner(&key, op(flags), segment, flags, || self.container.put(key.clone(), value.clone(), metadata, segment));
                if applied && fire(flags) {
                    let info = CommandInfo { flags, segment: Some(segment) };
                    let r = if existed {
                        self.notifier.notify_cache_entry_modified(&key, &value, metadata, &old, old_metadata, false, &ctx, Some(&info))
                    } else {
                        self.notifier.notify_cache_entry_created(&key, &value, metadata, false, &ctx, Some(&info))
                    };
                    Self::report(r);
                }
            }
            Mutation::Remove { key, removed, removed_metadata, expired, flags } => {
                let segment = self.segment_of(&key).unwrap_or(-1);
                let applied = self.commit_if_owner(&key, op(flags), segment, flags, || {
                    self.container.remove(&key);
                });
                if applied && fire(flags) {
                    if expired {
                        // NotifyHelper.entryCommitted: a RemoveExpiredCommand raises `expired`, not `removed`
                        Self::report(self.notifier.notify_cache_entry_expired(&key, &removed, removed_metadata, Some(&ctx)));
                    } else {
                        let info = CommandInfo { flags, segment: Some(segment) };
                        Self::report(self.notifier.notify_cache_entry_removed(&key, &removed, removed_metadata, false, &ctx, Some(&info)));
                    }
                }
            }
            Mutation::Absent { key, flags } => {
                let segment = self.segment_of(&key).unwrap_or(-1);
                // nothing to notify, but the state may have put the entry since the command looked it up
                self.commit_if_owner(&key, op(flags), segment, flags, || {
                    self.container.remove(&key);
                });
            }
            Mutation::Clear { flags } => {
                // EntryWrappingInterceptor.visitClearCommand: no key may be written by state transfer from now on
                // until the current rebalance ends
                self.commit_manager.stop_track(CommitFlag::PutForStateTransfer);
                self.clear_local(origin_local, flags);
            }
            Mutation::StatePut { entry, segment } => {
                let metadata = crate::cache::container::metadata_of(&entry);
                self.commit_manager.commit(&key_bytes(&entry.key), CommitFlag::PutForStateTransfer, segment, || {
                    self.container.put_with_times(entry.key.clone(), entry.value.clone(), Some(metadata), segment, entry.created, entry.last_used)
                });
                // NotifyHelper.java:27-29, CacheNotifierImpl.java:417-418: PUT_FOR_STATE_TRANSFER fires no notification
            }
        }
        self.flush_evictions();
    }

    /// `DistributionLogic.commitSingleEntry`: runs `apply` if this node is a write owner of `segment` at that moment, and
    /// tells whether it did. A write that outlived its node's ownership is dropped: the segment's entries may be
    /// removed already, and nothing would remove this one.
    fn commit_if_owner(&self, key: &CacheObject, op: CommitFlag, segment: i32, f: i64, apply: impl FnOnce()) -> bool {
        let state_transfer = self.state_transfer.get();
        let _shared = state_transfer.map(|m| m.lock.shared_topology_lock());
        if f & flags::SKIP_OWNERSHIP_CHECK == 0
            && let Ok(topology) = self.current_topology()
            && self.distribution(&topology, segment).is_ok_and(|d| !d.write_owners.contains(&self.address()))
        {
            return false;
        }
        self.commit_manager.commit(&key_bytes(key), op, segment, apply)
    }

    /// `EvictionManagerImpl.onEntryEviction` (`eviction/impl/EvictionManagerImpl.java:40`): the entries the
    /// bounded container evicted are announced on this node's notifier, as one `@CacheEntriesEvicted` event.
    /// A cluster listener never registered an evicted handler, so only plain listeners see it.
    fn flush_evictions(&self) {
        let evicted = self.container.drain_evicted();
        if evicted.is_empty() {
            return;
        }
        let entries: Vec<(CacheObject, CacheObject)> = evicted.into_iter().map(|e| (e.key, e.value)).collect();
        Self::report(self.notifier.notify_cache_entries_evicted(&entries, None));
    }

    /// `StateConsumerImpl.doApplyState` for one entry: a put with `STATE_TRANSFER_FLAGS`, which skips locking,
    /// ownership checks and replication and goes straight to the commit.
    pub(crate) fn apply_state_entry(&self, entry: InternalCacheEntry, segment: i32) {
        self.commit(Some(Mutation::StatePut { entry, segment }), false);
    }

    /// Attach the state transfer manager (before the cache joins).
    pub fn set_state_transfer(&self, m: Arc<StateTransferManager>) {
        let _ = self.state_transfer.set(m);
    }

    /// The cache's state transfer, once started.
    pub fn state_transfer(&self) -> Option<Arc<StateTransferManager>> {
        self.state_transfer.get().cloned()
    }

    // ------------------------------------------------------------------ remote side

    /// The answer a node sends for a cache RPC (`PerCacheInboundInvocationHandler` +
    /// `DefaultResponseGenerator`). `None` is the `null` answer.
    pub async fn handle_rpc(self: &Arc<Self>, request: &[u8]) -> Result<Option<Vec<u8>>, CacheError> {
        self.handle_rpc_from(None, request).await
    }

    /// As [`CacheEngine::handle_rpc`], knowing the node the request came from (state transfer needs it).
    pub async fn handle_rpc_from(self: &Arc<Self>, origin: Option<&Address>, request: &[u8]) -> Result<Option<Vec<u8>>, CacheError> {
        let command = CacheRpcCommand::from_bytes(request).map_err(|e| CacheError::Remote(e.to_string()))?;
        // Java reads the user objects as it unmarshals the request, and `JGroupsTransport.processRequest` answers
        // with the exception that raises
        let mut refusal = command.user_values().into_iter().find_map(|v| self.cfg.schema.check(v).err()).map(|e| {
            log::error!("ISPN000474: Error processing request from {origin:?}: {e}");
            Response::exception(ExceptionKind::Generic("java.lang.IllegalArgumentException".into()), Some(e.to_string()))
        });
        // a backup write is one-way and holds a number in its segment's order, so it is refused below, in its turn
        if !matches!(command.payload, CacheRpcPayload::BackupWrite(_))
            && let Some(refusal) = &refusal
        {
            return Ok(Some(Self::response_bytes(refusal)));
        }
        // PerCacheInboundInvocationHandler / DefaultTopologyRunnable.beforeInvoke: a command sent under a topology this
        // node has not installed yet waits for it, and one sent before this node was a member is ignored
        let topology_id = match &command.payload {
            CacheRpcPayload::Single(c) => Some(c.topology_id()),
            CacheRpcPayload::ClusteredGet(g) => Some(g.topology_id),
            CacheRpcPayload::BackupWrite(b) => Some(b.topology_id),
            CacheRpcPayload::Stream(c) => c.topology_id(),
            _ => None,
        };
        if let (Some(id), Some(m)) = (topology_id, self.state_transfer()) {
            if m.lock.topology_future(id.max(0), self.cfg.remote_timeout).await.is_err() {
                return Err(CacheError::Timeout(format!("ISPN000: Timed out waiting for topology {id}")));
            }
            if m.is_command_sent_before_first_topology(id) {
                return Ok(Some(Self::response_bytes(&Response::CacheNotFound)));
            }
        }
        let response = match command.payload {
            CacheRpcPayload::Stream(c) => {
                let origin = origin.cloned().ok_or_else(|| CacheError::Remote("a stream's command of no node".into()))?;
                return Ok(self.handle_stream(&origin, c).await?.map(|r| Self::response_bytes(&r)));
            }
            CacheRpcPayload::Single(cmd) => self.handle_remote_write(cmd).await,
            CacheRpcPayload::ClusteredGet(g) => self.handle_clustered_get(g),
            CacheRpcPayload::BackupWrite(b) => {
                self.handle_backup(b, refusal.take()).await;
                None
            }
            CacheRpcPayload::Ack(a) => {
                if let Some(origin) = origin {
                    self.handle_ack(origin, a);
                }
                None
            }
            payload @ (CacheRpcPayload::StateStart(_) | CacheRpcPayload::StateCancel(_) | CacheRpcPayload::StateResponse(_)) => {
                match (self.state_transfer(), origin) {
                    (Some(m), Some(origin)) => m.handle(origin, payload).await,
                    // the cache is not (yet) running: PerCacheInboundInvocationHandler answers CacheNotFoundResponse
                    _ => Some(Response::CacheNotFound),
                }
            }
        };
        Ok(response.map(|r| Self::response_bytes(&r)))
    }

    fn response_bytes(r: &Response) -> Vec<u8> {
        let mut o = ObjectOutput::new();
        o.write_response(r);
        o.into_bytes()
    }

    async fn handle_remote_write(self: &Arc<Self>, cmd: WriteCommand) -> Option<Response> {
        let Ok(topology) = self.current_topology() else { return Some(Response::CacheNotFound) };
        if matches!(cmd, WriteCommand::Clear(_)) {
            self.clear_local(false, cmd.flags());
            return None;
        }
        if let WriteCommand::PutMap(map) = &cmd {
            return self.handle_remote_put_map(map, &topology).await;
        }
        let dist = match self.distribution(&topology, cmd.segment().expect("segment")) {
            Ok(d) => d,
            Err(e) => return Some(exception_response(&e)),
        };
        let me = self.address();
        if self.is_distributed() {
            // a write reaches a DIST_SYNC cache's SingleRpcCommand on its primary owner only
            let outcome = if dist.primary == me { self.apply_on_primary(cmd.clone(), false, &dist).await } else { Err(Attempt::Retry) };
            return Self::write_response(&cmd, outcome);
        }
        let backup = cmd.has_any_flag(flags::BACKUP_WRITE);
        if backup && !dist.write_owners.contains(&me) {
            // BaseDistributionInterceptor.handleNonTxWriteCommand: not an owner (zero capacity node)
            return None;
        }
        let outcome = if dist.primary == me && !backup {
            self.apply_on_primary(cmd.clone(), false, &dist).await
        } else if let Err(e) = self.check_topology_at_start(cmd.flags(), cmd.topology_id(), dist.topology_id) {
            Err(e)
        } else {
            // a backup applying the primary's command (or a node that was sent one it does not own)
            match self.load_for_compute(&cmd, &dist).await.and_then(|loaded| self.perform_loaded(&cmd, false, loaded)) {
                Err(e) => Err(Attempt::Fail(e)),
                Ok(p) => {
                    self.run_hook(&cmd, false).await;
                    self.check_topology_after_apply(&cmd, &dist.write_owners).map(|_| {
                        self.commit(p.mutation, false);
                        Outcome { value: p.value, successful: p.successful }
                    })
                }
            }
        };
        Self::write_response(&cmd, outcome)
    }

    /// `DefaultResponseGenerator.getResponse` for a write.
    fn write_response(cmd: &WriteCommand, outcome: Result<Outcome, Attempt>) -> Option<Response> {
        match outcome {
            Err(Attempt::Retry) => Some(Response::exception(ExceptionKind::OutdatedTopology { retry_same_topology: false }, None)),
            Err(Attempt::Fail(e)) => Some(exception_response(&e)),
            Ok(o) => {
                if !cmd.is_return_value_expected() {
                    return None;
                }
                let value = match o.value {
                    CacheObject::Null => None,
                    CacheObject::Primitive(PrimitiveValue::BooleanObj(b)) => Some(Box::new(ResponseValue::Boolean(b))),
                    other => Some(Box::new(ResponseValue::Object(other))),
                };
                Some(if o.successful { Response::Successful(value) } else { Response::Unsuccessful(value) })
            }
        }
    }

    /// `BaseDistributionInterceptor.handleNonTxWriteCommand`: a node that does not read the segment yet (it is
    /// still receiving its state) computes from the value the read owners hold, not from its own container
    /// (`ComputeCommand.loadType` is `OWNER`). `None` when this node's container is the one to use.
    async fn load_for_compute(self: &Arc<Self>, cmd: &WriteCommand, dist: &Distribution) -> Result<Option<Option<Found>>, CacheError> {
        let WriteCommand::Compute(c) = cmd else { return Ok(None) };
        if cmd.has_any_flag(flags::CACHE_MODE_LOCAL | flags::SKIP_REMOTE_LOOKUP) || dist.read_owners.contains(&self.address()) {
            return Ok(None);
        }
        self.get_lookup(&c.key, 0).await.map(Some)
    }

    /// `TrianglePerCacheInboundInvocationHandler.handleBackupWriteCommand`: a backup owner applies the primary's
    /// writes of a segment in the order the primary numbered them, and acks each to its originator.
    ///
    /// A write this node cannot read (`refusal`) still takes its turn and is acked as failed. Infinispan 15.0.19 drops
    /// it, and the segment's later writes wait for it until the topology changes
    /// (`TriangleExceptionDuringMarshallingTest#testExceptionDuringUnmarshalling`, disabled for ISPN-12770).
    async fn handle_backup(self: &Arc<Self>, backup: BackupWrite, refusal: Option<Response>) {
        let Some(segment) = usize::try_from(backup.segment).ok().filter(|s| *s < self.cfg.num_segments as usize) else {
            log::warn!("Ignoring a backup write of segment {} of cache {}", backup.segment, self.cfg.name);
            return;
        };
        self.await_turn(segment, &backup).await;
        let failure = match refusal {
            Some(refusal) => Some(refusal),
            None => self.apply_backup(&backup).await.err().map(|e| match e {
                Attempt::Retry => Response::exception(ExceptionKind::OutdatedTopology { retry_same_topology: false }, None),
                Attempt::Fail(e) => exception_response(&e),
            }),
        };
        // the next write of the segment may run before the originator hears of this one
        self.order.mark_delivered(segment, backup.sequence, backup.topology_id);
        let result = match failure {
            None => AckResult::Applied { segment: backup.segment },
            Some(Response::Exception(t)) => AckResult::Failed(t),
            Some(_) => unreachable!("an exception response"),
        };
        let Some(originator) = backup.invocation_id.address.clone() else { return };
        let ack = Ack { id: backup.invocation_id.id, topology_id: backup.topology_id, result };
        let me = self.address();
        if originator == me {
            self.handle_ack(&me, ack);
        } else {
            let command = CacheRpcCommand { cache_name: self.cfg.name.clone(), payload: CacheRpcPayload::Ack(ack) };
            self.transport.send(&originator, command.to_bytes());
        }
    }

    /// `TriangleOrderAction`: waits until the write is the next of its segment. A topology newer than the write's
    /// releases it.
    async fn await_turn(&self, segment: usize, backup: &BackupWrite) {
        loop {
            let delivered = self.order.delivered(segment);
            if self.order.is_next(segment, backup.sequence, backup.topology_id) {
                return;
            }
            let newer = async {
                match self.state_transfer() {
                    Some(m) => {
                        let _ = m.lock.topology_future(backup.topology_id.saturating_add(1), self.cfg.remote_timeout).await;
                    }
                    None => tokio::time::sleep(Duration::from_millis(5)).await,
                }
            };
            tokio::select! {
                _ = delivered => {}
                _ = newer => {}
            }
        }
    }

    async fn apply_backup(self: &Arc<Self>, backup: &BackupWrite) -> Result<(), Attempt> {
        // `CacheTopologyUtil.checkTopology`: also a no-op backup of an old topology fails its originator's attempt
        let topology = self.current_topology().map_err(Attempt::Fail)?;
        let Some(cmd) = backup.to_command() else { return Ok(()) };
        self.check_topology_at_start(cmd.flags(), cmd.topology_id(), topology.topology_id)?;
        if let WriteCommand::PutMap(map) = &cmd {
            let me = self.address();
            let mut entries = Vec::with_capacity(map.entries.len());
            for (key, value) in &map.entries {
                let segment = self.segment_of(key).map_err(Attempt::Fail)?;
                if self.distribution(&topology, segment).map_err(Attempt::Fail)?.write_owners.contains(&me) {
                    entries.push((segment, key.clone(), value.clone()));
                }
            }
            return self.apply_backup_entries(map, entries, &topology).await;
        }
        let segment = cmd.segment().expect("data write has a segment");
        let dist = self.distribution(&topology, segment).map_err(Attempt::Fail)?;
        let me = self.address();
        if !dist.write_owners.contains(&me) {
            return Ok(());
        }
        let key = cmd.key().expect("data write has a key").clone();
        // ComputeCommand.loadType() is OWNER: a backup that does not hold the entry yet (it is gaining the segment)
        // asks an owner for it before it runs the function. Only a Java primary owner sends it one. Java's backup asks
        // even when an earlier write gave it the entry, and may be told what the function made of it; its own copy has
        // every write numbered before this one, and only those.
        let loaded = if matches!(backup.operation, BackupOperation::Compute { .. }) && !dist.read_owners.contains(&me) && self.container.peek(&key).is_none() {
            Some(self.remote_get(&key, segment, true).await.map_err(Attempt::Fail)?.map(|v| (v.value, v.metadata)))
        } else {
            None
        };
        let p = self.perform_loaded(&cmd, false, loaded).map_err(Attempt::Fail)?;
        self.run_hook(&cmd, false).await;
        self.check_topology_after_apply(&cmd, &dist.write_owners)?;
        self.commit(p.mutation, false);
        Ok(())
    }

    /// `BackupAckCommand.ack` / `ExceptionAckCommand.ack`.
    fn handle_ack(&self, from: &Address, ack: Ack) {
        match ack.result {
            AckResult::Applied { segment } => self.acks.ack(ack.id, from, ack.topology_id, segment),
            AckResult::Failed(t) => {
                let failure = match t.kind {
                    ExceptionKind::OutdatedTopology { .. } | ExceptionKind::SuspectException => Attempt::Retry,
                    _ => Attempt::Fail(remote_read_error(from, *t)),
                };
                self.acks.fail(ack.id, ack.topology_id, failure);
            }
        }
    }

    /// The members of a new topology's write hash: backups that left are no longer waited for
    /// (`StateConsumerImpl`: `commandAckCollector.onMembersChange`), and the iterations of originators that left are
    /// dropped (`PublisherHandler`'s view listener).
    pub(crate) fn members_changed(&self, members: &[Address]) {
        self.acks.members_changed(members);
        self.drop_departed_publishers();
    }

    /// `ClusteredGetCommand.invokeAsync`: a local read of the entry. A node that does not read the key's segment
    /// answers `UnsureResponse` (`BaseDistributionInterceptor.visitGetCommand`).
    fn handle_clustered_get(&self, g: ClusteredGet) -> Option<Response> {
        let Ok(topology) = self.current_topology() else { return Some(Response::CacheNotFound) };
        let segment = g.segment.map_or_else(|| self.segment_of(&g.key), Ok);
        match segment.and_then(|s| self.distribution(&topology, s)) {
            Ok(d) if d.read_owners.contains(&self.address()) => {}
            Ok(_) => return Some(Response::Unsure),
            Err(e) => return Some(exception_response(&e)),
        }
        // read through the interceptor chain: `EntryFactoryImpl.getFromContainer` peeks (no eviction access)
        let value = self.container.peek(&g.key).map(|e| Box::new(ResponseValue::InternalCacheValue(internal_value(e.to_internal()))));
        Some(Response::Successful(value))
    }

    // ------------------------------------------------------------------ reads

    /// `get`: a local read on a read owner, otherwise a `ClusteredGetCommand` to the owners.
    pub async fn get(self: &Arc<Self>, key: &CacheObject) -> Result<Option<CacheObject>, CacheError> {
        self.get_with_flags(key, 0).await
    }

    /// `get` with flags: `CACHE_MODE_LOCAL`/`SKIP_REMOTE_LOOKUP` never leave the node.
    pub async fn get_with_flags(self: &Arc<Self>, key: &CacheObject, f: i64) -> Result<Option<CacheObject>, CacheError> {
        let value = self.get_lookup(key, f).await?.map(|(value, _)| value);
        if let Some(h) = self.execute_hook() {
            h.after_get_lookup(&self.address(), key).await;
        }
        Ok(value)
    }

    async fn get_lookup(self: &Arc<Self>, key: &CacheObject, f: i64) -> Result<Option<Found>, CacheError> {
        if f & (flags::CACHE_MODE_LOCAL | flags::SKIP_REMOTE_LOOKUP) != 0 {
            return Ok(self.read_local(key));
        }
        let segment = self.segment_of(key)?;
        let topology = self.current_topology()?;
        if self.distribution(&topology, segment)?.read_owners.contains(&self.address()) {
            return Ok(self.read_local(key));
        }
        Ok(self.remote_get(key, segment, false).await?.map(|v| (v.value, v.metadata)))
    }

    /// `remoteGetSingleKey`: the entry as a read owner of `segment` holds it, or the local one once this node has
    /// become a read owner.
    async fn remote_get(self: &Arc<Self>, key: &CacheObject, segment: i32, is_write: bool) -> Result<Option<InternalCacheValue>, CacheError> {
        let me = self.address();
        let deadline = tokio::time::Instant::now() + self.cfg.remote_timeout;
        loop {
            let topology = self.current_topology()?;
            let dist = self.distribution(&topology, segment)?;
            if dist.read_owners.contains(&me) {
                return Ok(self.read_local(key).and_then(|_| self.container.peek(key)).map(|e| internal_value(e.to_internal())));
            }
            if let Some(answer) = self.ask_owners(key, segment, is_write, topology.topology_id, &dist.read_owners).await? {
                return Ok(answer);
            }
            // `remoteGetSingleKey`: no owner could tell, so the read runs again, in a newer topology if one came
            if tokio::time::Instant::now() >= deadline {
                return Err(CacheError::Timeout(format!("ISPN000476: Timed out waiting for an owner of segment {segment}")));
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// `invokeCommandStaggered` with a `RemoteGetSingleKeyCollector`: asks the first read owner, and the next one when
    /// that one cannot tell or takes more than its share of a tenth of the timeout (`StaggeredRequest`). The first
    /// successful answer wins; an exception fails the read at once. `None` when no owner could tell.
    async fn ask_owners(&self, key: &CacheObject, segment: i32, is_write: bool, topology_id: i32, owners: &[Address]) -> Result<Option<Option<InternalCacheValue>>, CacheError> {
        let request = CacheRpcCommand {
            cache_name: self.cfg.name.clone(),
            payload: CacheRpcPayload::ClusteredGet(ClusteredGet { key: key.clone(), segment: Some(segment), flags: 0, is_write, topology_id }),
        }
        .to_bytes();
        let deadline = tokio::time::Instant::now() + self.cfg.remote_timeout;
        let mut targets = owners.iter();
        let mut asked: Vec<(&Address, BoxFuture<'static, RpcResult>)> = Vec::with_capacity(owners.len());
        loop {
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            if let Some(owner) = targets.next() {
                asked.push((owner, self.transport.invoke(owner, request.clone(), left)));
            }
            if asked.is_empty() {
                return Ok(None);
            }
            let last = targets.len() == 0;
            let patience = if last { left } else { left / 10 / owners.len() as u32 };
            let (owner, answer) = match tokio::time::timeout(patience, first_answer(&mut asked)).await {
                Ok(answered) => answered,
                Err(_) if !last => continue,
                Err(_) => (asked[0].0, Err(RemoteError::Timeout)),
            };
            match answer {
                Ok(Some(Response::Successful(Some(v)))) => {
                    return match *v {
                        ResponseValue::InternalCacheValue(icv) => Ok(Some(Some(icv))),
                        other => Err(CacheError::Remote(format!("Unexpected response from {owner:?}: {other:?}"))),
                    };
                }
                Ok(Some(Response::Successful(None))) | Ok(None) => return Ok(Some(None)),
                Ok(Some(Response::Unsure | Response::CacheNotFound)) | Err(RemoteError::Suspect(_)) => {}
                Ok(Some(Response::Exception(t))) => match t.kind {
                    ExceptionKind::OutdatedTopology { .. } => {}
                    _ => return Err(remote_read_error(owner, *t)),
                },
                Ok(Some(other @ Response::Unsuccessful(_))) => {
                    return Err(CacheError::Remote(format!("Unexpected response from {owner:?}: {other:?}")));
                }
                Err(RemoteError::Timeout) => {
                    return Err(CacheError::Timeout(format!("ISPN000476: Timed out waiting for responses for request from {owner:?}")));
                }
                Err(RemoteError::Other(m)) => return Err(CacheError::Remote(m)),
            }
        }
    }

    /// A read of this node's data container. An entry that is expired by this node's clock reads as absent and
    /// starts a `RemoveExpiredCommand` without making the reader wait: `handlePossibleExpiration` ->
    /// `ClusterExpirationManager.entryExpiredInMemory`, where `waitOnLifespanExpiration(isWrite = false)` is false
    /// (`expiration/impl/ClusterExpirationManager.java:355-380`, `ExpirationManagerImpl.java:240-260`).
    fn read_local(self: &Arc<Self>, key: &CacheObject) -> Option<Found> {
        if let Some(e) = self.container.peek_including_expired(key).filter(|e| e.expired(self.container.now())) {
            self.expire_in_memory(e);
            return None;
        }
        // `EntryFactoryImpl.getFromContainer` reads with `container.peek` (`container/impl/EntryFactoryImpl.java:285-286`):
        // a read through the cache API is not an access for the Caffeine eviction policy
        self.container.peek(key).map(|e| (e.value, e.metadata))
    }

    /// `ClusterExpirationManager.handleLifespanExpireEntry`: one expiration per key at a time, issued with
    /// `ZERO_LOCK_ACQUISITION_TIMEOUT` (`cacheToUse(false)`) and, as `CacheImpl.removeLifespanExpired` adds,
    /// `SKIP_CACHE_LOAD | SKIP_XSITE_BACKUP`. Max idle expiration is not modelled.
    fn expire_in_memory(self: &Arc<Self>, e: StoredEntry) {
        let Some(lifespan) = e.metadata.map(|m| m.lifespan_ms()).filter(|l| *l >= 0) else { return };
        let kb = key_bytes(&e.key);
        if !self.expiring.lock().unwrap().insert(kb.clone()) {
            return; // There is a pending expiration removal for this key
        }
        let Ok(rt) = tokio::runtime::Handle::try_current() else {
            self.expiring.lock().unwrap().remove(&kb);
            return;
        };
        let cmd = WriteCommand::RemoveExpired(RemoveExpired { internal_metadata: None,
            key: e.key.clone(),
            value: e.value.clone(),
            lifespan: Some(lifespan),
            max_idle: false,
            segment: e.segment,
            flags: flags::ZERO_LOCK_ACQUISITION_TIMEOUT | flags::SKIP_CACHE_LOAD | flags::SKIP_XSITE_BACKUP,
            invocation_id: CommandInvocationId::generate(self.address()),
            topology_id: -1,
        });
        let me = self.clone();
        rt.spawn(async move {
            // a timeout is taken as a concurrent write; the entry is tried again on the next read
            let _ = me.execute(cmd).await;
            me.expiring.lock().unwrap().remove(&kb);
        });
    }

    /// `Cache.evict(key)` (`EvictCommand`): drop the entry from this node's data container only. It is not
    /// replicated (a peer keeps its copy) and, unlike a write, raises no listener event here. Returns whether
    /// the key was held.
    pub fn evict(&self, key: &CacheObject) -> bool {
        self.container.remove(key).is_some()
    }

    /// `size()` of this node's entries: the cache's size for a REPL cache (`CallInterceptor.java:625-644`), this node's
    /// share for a `DIST_SYNC` one (the cluster-wide count is not ported).
    pub fn size(&self) -> usize {
        self.container.len()
    }

    /// The keys on this node.
    pub fn keys(&self) -> Vec<CacheObject> {
        self.container.entries().into_iter().map(|e| e.key).collect()
    }

    /// The entries on this node.
    pub fn entries(&self) -> Vec<(CacheObject, CacheObject)> {
        self.container.entries().into_iter().map(|e| (e.key, e.value)).collect()
    }

    /// The value of `key` on this node, without remote reads or listeners.
    pub fn local_get(&self, key: &CacheObject) -> Option<CacheObject> {
        self.container.peek(key).map(|e| e.value)
    }

    /// Decode a request only to see what it is (tests, interceptors).
    pub fn decode(request: &[u8]) -> Option<CacheRpcCommand> {
        let _ = ObjectInput::new(request);
        CacheRpcCommand::from_bytes(request).ok()
    }
}

/// The first of `asked` to answer, which is taken out.
async fn first_answer<'a>(asked: &mut Vec<(&'a Address, BoxFuture<'static, RpcResult>)>) -> (&'a Address, RpcResult) {
    std::future::poll_fn(|cx| {
        for i in 0..asked.len() {
            if let std::task::Poll::Ready(answer) = asked[i].1.as_mut().poll(cx) {
                return std::task::Poll::Ready((asked.swap_remove(i).0, answer));
            }
        }
        std::task::Poll::Pending
    })
    .await
}

/// The lock owner a command's invocation id names.
fn requestor(id: &CommandInvocationId) -> String {
    format!("CommandInvocation:{}:{}", id.address.as_ref().map(|a| format!("{a:?}")).unwrap_or_else(|| "local".into()), id.id)
}

/// An entry as a `ClusteredGetCommand` answers with it.
fn internal_value(e: InternalCacheEntry) -> InternalCacheValue {
    InternalCacheValue {
        internal_metadata: None,
        mortal: (e.lifespan >= 0).then_some((e.created, e.lifespan)),
        transient: (e.max_idle >= 0).then_some((e.last_used, e.max_idle)),
        metadata: e.metadata,
        value: e.value,
    }
}

enum Attempt {
    /// Wait for a newer topology and run the command again.
    Retry,
    Fail(CacheError),
}

fn response_to_outcome(r: Response) -> Result<Outcome, Attempt> {
    let value = |v: Option<Box<ResponseValue>>| match v.map(|b| *b) {
        None => Ok(CacheObject::Null),
        Some(ResponseValue::Boolean(b)) => Ok(CacheObject::Primitive(PrimitiveValue::BooleanObj(b))),
        Some(ResponseValue::Object(o)) => Ok(o),
        Some(other) => Err(Attempt::Fail(CacheError::Remote(format!("unexpected response value {other:?}")))),
    };
    match r {
        Response::Successful(v) => Ok(Outcome { value: value(v)?, successful: true }),
        Response::Unsuccessful(v) => Ok(Outcome { value: value(v)?, successful: false }),
        Response::CacheNotFound | Response::Unsure => Err(Attempt::Retry),
        Response::Exception(t) if matches!(t.kind, ExceptionKind::OutdatedTopology { .. }) => Err(Attempt::Retry),
        Response::Exception(t) => Err(Attempt::Fail(exception_error(*t))),
    }
}

fn exception_error(t: Throwable) -> CacheError {
    let m = t.message.unwrap_or_default();
    match t.kind {
        ExceptionKind::Generic(c) if c == TIMEOUT_EXCEPTION => CacheError::Timeout(m),
        ExceptionKind::Timeout => CacheError::Timeout(m),
        ExceptionKind::SuspectException => CacheError::Suspect(m),
        _ => CacheError::Remote(m),
    }
}

/// `ResponseCollectors.wrapRemoteException`, for the answer of a remote read.
fn remote_read_error(sender: &Address, t: Throwable) -> CacheError {
    let cause = t.message.clone().unwrap_or_default();
    match exception_error(t) {
        CacheError::Suspect(_) => CacheError::Suspect(format!("ISPN000281: {sender:?} reported that a third node was suspected, see cause for info on the node that was suspected: {cause}")),
        _ => CacheError::Remote(format!("ISPN000217: Received exception from {sender:?}, see cause for remote stack trace: {cause}")),
    }
}

fn exception_response(e: &CacheError) -> Response {
    match e {
        CacheError::Timeout(m) => Response::exception(ExceptionKind::Generic(TIMEOUT_EXCEPTION.into()), Some(m.clone())),
        CacheError::Suspect(m) => Response::exception(ExceptionKind::SuspectException, Some(m.clone())),
        other => Response::exception(ExceptionKind::CacheException, Some(other.to_string())),
    }
}

/// The node as the state consumer and provider see it.
pub struct EngineEnv(pub std::sync::Weak<CacheEngine>);

impl EngineEnv {
    fn engine(&self) -> Option<Arc<CacheEngine>> {
        self.0.upgrade()
    }
}

impl crate::statetransfer::env::StateTransferEnv for EngineEnv {
    fn address(&self) -> Address {
        self.engine().expect("engine alive").address()
    }

    fn invoke(&self, target: &Address, command: CacheRpcCommand, timeout: Duration) -> BoxFuture<'static, RpcResult> {
        match self.engine() {
            Some(e) => e.transport.invoke(target, command.to_bytes(), timeout),
            None => Box::pin(async { Err(RemoteError::Other("cache stopped".into())) }),
        }
    }

    fn send(&self, target: &Address, command: CacheRpcCommand) {
        if let Some(e) = self.engine() {
            let fut = e.transport.invoke(target, command.to_bytes(), e.cfg.remote_timeout);
            tokio::spawn(async move {
                let _ = fut.await;
            });
        }
    }

    fn apply_entries(&self, segment: i32, entries: Vec<InternalCacheEntry>) -> BoxFuture<'static, ()> {
        let engine = self.engine();
        Box::pin(async move {
            let Some(e) = engine else { return };
            if let Some(h) = e.execute_hook() {
                h.before_state_apply(&e.address(), segment).await;
            }
            for entry in entries {
                e.apply_state_entry(entry, segment);
            }
        })
    }

    fn segment_entries(&self, segment: i32) -> Vec<InternalCacheEntry> {
        self.engine().map(|e| e.container.segment_entries(segment).iter().map(|s| s.to_internal()).collect()).unwrap_or_default()
    }

    fn members_changed(&self, members: &[Address]) {
        if let Some(e) = self.engine() {
            e.members_changed(members);
        }
    }

    fn remove_segments_not(&self, keep: &dyn Fn(i32) -> bool) {
        if let Some(e) = self.engine() {
            e.container.remove_segments(&|s| !keep(s));
        }
    }

    fn is_running(&self) -> bool {
        self.engine().is_some()
    }
}

/// `ClusteringDependentLogic.ReplicationLogic` as the notifier sees it.
struct EngineLogic(std::sync::Weak<CacheEngine>);

impl ClusteringDependentLogic for EngineLogic {
    /// `clusterCommitType` (`ClusteringDependentLogic.java:294-309`): the entry is committed here when
    /// the command skips the ownership check or this node is a write owner of the segment.
    fn commit_is_local(&self, key: &CacheObject, command: Option<&CommandInfo>, _removed: bool) -> bool {
        let Some(e) = self.0.upgrade() else { return true };
        if command.is_some_and(|c| c.has_any_flag(flags::SKIP_OWNERSHIP_CHECK)) {
            return true;
        }
        let Ok(topology) = e.current_topology() else { return true };
        let Some(segment) = command.and_then(|c| c.segment).or_else(|| e.segment_of(key).ok()) else { return true };
        match e.distribution(&topology, segment) {
            Ok(d) => d.write_owners.contains(&e.address()),
            Err(_) => true,
        }
    }

    fn is_local_primary_owner(&self, key: &CacheObject) -> bool {
        let Some(e) = self.0.upgrade() else { return true };
        e.owners_of(key).map(|(primary, _)| primary == e.address()).unwrap_or(true)
    }
}
