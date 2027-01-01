//! Streams over a cache's entries, `cache.entrySet().stream()` of 15.0.19.Final: `filter` and `map` with the
//! application's functions, `count()`, a grouping and counting `collect`, an iterator and `forEach` with the cache, every
//! entry once while members join and leave. A `flatMap` after a `map` is counted and collected, not iterated.
//!
//! The node that starts a stream asks, for every segment, an owner that reads it: itself, or the primary
//! (`ClusterPublisherManagerImpl.determineOwnerToReadFrom`). A node that does not read a segment it is asked for, or
//! gives it up before sending it, reports it lost (`LocalPublisherManagerImpl`), and the originator asks again in a
//! later topology, naming the keys of that segment it already has (`SubscriberHandler.sendInitialCommand`).
//!
//! The functions travel as ProtoStream messages and are registered in [`Schema`] with
//! [`Schema::entry_predicate`] and [`Schema::entry_function`] for those over entries, and
//! [`Schema::predicate`] and [`Schema::function`] for those after a `map`.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use super::container::{StoredEntry, key_bytes};
use super::write_pipeline::{CacheEngine, CacheError};
use crate::commands::object::{CacheObject, UserValue};
use crate::commands::rpc::{CacheRpcCommand, CacheRpcPayload};
use crate::commands::stream::{EXACTLY_ONCE, InitialPublisher, PublisherResponse, Reduced, Reducer, Reduction, SegmentResult, StreamCommand, StreamItem, StreamOp};
use crate::commands::write::flags;
use crate::marshall::primitives::PrimitiveValue;
use crate::marshall::schema::{CacheConsumer, EntryFunction, EntryPredicate, FlatMapper, Function, Predicate, Schema};
use super::encoder_cache::Cache;
use crate::statetransfer::int_set::{IntSet, IntSetClass};
use crate::ch::address::Address;
use crate::topology::messages::{Response, ResponseValue};
use crate::topology::transport::RemoteError;

/// `stateTransfer().chunkSize()`, what a stream's `distributedBatchSize` is unless set.
const DEFAULT_BATCH: u32 = 512;

/// The most a batch is given room for before its entries are seen: the size asked for comes off the wire.
const MAX_BATCH: u32 = 1 << 16;

fn unsupported(e: impl std::fmt::Display) -> CacheError {
    CacheError::Unsupported(e.to_string())
}

enum Stage {
    EntryFilter(Box<dyn EntryPredicate>),
    EntryMap(Box<dyn EntryFunction>),
    Filter(Box<dyn Predicate>),
    Map(Box<dyn Function>),
    FlatMap(Box<dyn FlatMapper>),
}

/// The operations of a stream, their functions read once.
struct Pipeline {
    stages: Vec<Stage>,
    /// what `forEach` runs on the results, its last operation
    consumer: Option<Arc<dyn CacheConsumer>>,
}

impl Pipeline {
    fn new(schema: &Schema, ops: &[StreamOp]) -> Result<Self, CacheError> {
        let mut mapped = false;
        let mut pipeline = Pipeline { stages: Vec::with_capacity(ops.len()), consumer: None };
        for op in ops {
            if pipeline.consumer.is_some() {
                return Err(CacheError::Unsupported("a stream's operation after its forEach".into()));
            }
            let stage = match (op, mapped) {
                (StreamOp::ForEach(f), _) => {
                    pipeline.consumer = Some(schema.read_cache_consumer(f).map_err(unsupported)?.into());
                    continue;
                }
                (StreamOp::Filter(f), false) => schema.read_entry_predicate(f).map(Stage::EntryFilter),
                (StreamOp::Filter(f), true) => schema.read_predicate(f).map(Stage::Filter),
                (StreamOp::Map(f), false) => schema.read_entry_function(f).map(Stage::EntryMap),
                (StreamOp::Map(f), true) => schema.read_function(f).map(Stage::Map),
                (StreamOp::FlatMap(f), true) => schema.read_flat_mapper(f).map(Stage::FlatMap),
                (StreamOp::FlatMap(_), false) => return Err(CacheError::Unsupported("a flatMap of a stream's entries before a map".into())),
            };
            mapped |= matches!(op, StreamOp::Map(_));
            pipeline.stages.push(stage.map_err(unsupported)?);
        }
        Ok(pipeline)
    }

    /// What the stream makes of `entry`, for a stream with no `flatMap`: `None` when a filter drops it.
    fn apply(&self, entry: &StoredEntry) -> Result<Option<StreamItem>, CacheError> {
        let mut result = None;
        self.run(0, entry, None, &mut |item| result = Some(item))?;
        Ok(result)
    }

    fn flattens(&self) -> bool {
        self.stages.iter().any(|s| matches!(s, Stage::FlatMap(_)))
    }

    /// Hands `out` every result the stages from `from` make of `entry`, or of what they were mapped to so far.
    fn run(&self, from: usize, entry: &StoredEntry, mut mapped: Option<CacheObject>, out: &mut dyn FnMut(StreamItem)) -> Result<(), CacheError> {
        for (at, stage) in self.stages.iter().enumerate().skip(from) {
            // `new` put the entry stages before the first map and the others after it
            match (stage, &mapped) {
                (Stage::EntryFilter(p), None) => {
                    if !p.test_entry(&entry.key, &entry.value).map_err(unsupported)? {
                        return Ok(());
                    }
                }
                (Stage::EntryMap(f), None) => mapped = Some(f.apply_entry(&entry.key, &entry.value).map_err(unsupported)?),
                (Stage::Filter(p), Some(v)) => {
                    if !p.test(v).map_err(unsupported)? {
                        return Ok(());
                    }
                }
                (Stage::Map(f), Some(v)) => mapped = Some(f.apply(v).map_err(unsupported)?),
                (Stage::FlatMap(f), Some(v)) => {
                    for value in f.apply(v).map_err(unsupported)? {
                        self.run(at + 1, entry, Some(value), out)?;
                    }
                    return Ok(());
                }
                _ => return Err(CacheError::Unsupported("a stream's operations out of order".into())),
            }
        }
        out(match mapped {
            Some(v) => StreamItem::Object(v),
            None => StreamItem::Entry(entry.to_internal()),
        });
        Ok(())
    }
}

/// The results of a reduction as they come in.
enum Fold {
    Count(i64),
    /// each result by its bytes, with how often it occurs
    Groups(HashMap<Vec<u8>, (CacheObject, i64)>),
}

impl Fold {
    fn new(reducer: &Reducer) -> Self {
        match reducer {
            Reducer::Count => Fold::Count(0),
            Reducer::GroupAndCount(_) => Fold::Groups(HashMap::new()),
        }
    }

    fn add(&mut self, value: CacheObject, times: i64) {
        match self {
            Fold::Count(count) => *count += times,
            Fold::Groups(groups) => groups.entry(key_bytes(&value)).or_insert((value, 0)).1 += times,
        }
    }

    /// Takes in what another node made of its segments.
    fn merge(&mut self, reduced: Reduced) -> Result<(), CacheError> {
        match (self, reduced) {
            (Fold::Count(count), Reduced::Count(more)) => *count += more,
            (fold @ Fold::Groups(_), Reduced::Groups(groups)) => {
                for (value, times) in groups {
                    let CacheObject::Primitive(PrimitiveValue::LongArray(times)) = times else {
                        return Err(unexpected(&times));
                    };
                    fold.add(value, times.first().copied().unwrap_or(0));
                }
            }
            (_, other) => return Err(unexpected(&other)),
        }
        Ok(())
    }

    fn reduced(self) -> Reduced {
        match self {
            Fold::Count(count) => Reduced::Count(count),
            Fold::Groups(groups) => {
                Reduced::Groups(groups.into_values().map(|(value, times)| (value, CacheObject::Primitive(PrimitiveValue::LongArray(vec![times])))).collect())
            }
        }
    }
}

/// The segments an answering node still has to send, with their keys as it listed them.
struct Source {
    pending: VecDeque<i32>,
    keys: HashMap<i32, Vec<Vec<u8>>>,
    removals: u64,
    /// `CACHE_MODE_LOCAL`: what this node holds, whether or not it owns it
    local: bool,
    excluded: HashSet<Vec<u8>>,
    lost: IntSet,
}

impl Source {
    fn new(engine: &CacheEngine, segments: &IntSet, excluded: &[CacheObject], command_flags: i64) -> Result<Self, CacheError> {
        let local = command_flags & flags::CACHE_MODE_LOCAL != 0;
        let mut source = Source {
            pending: segments.iter().collect(),
            keys: HashMap::new(),
            removals: 0,
            local,
            excluded: excluded.iter().map(key_bytes).collect(),
            lost: IntSet::new().with_class(IntSetClass::Small),
        };
        source.list(engine)?;
        Ok(source)
    }

    /// Lists the keys of the pending segments and drops, as lost, those this node does not read.
    fn list(&mut self, engine: &CacheEngine) -> Result<(), CacheError> {
        let wanted = IntSet::of(self.pending.iter().copied());
        (self.removals, self.keys) = engine.container.keys_by_segment(&wanted);
        if self.local {
            return Ok(());
        }
        // asked after the keys: a removal follows the topology that takes a segment away
        let read = engine.segments_read_here()?;
        let lost = &mut self.lost;
        self.pending.retain(|&s| {
            let mine = read.contains(s);
            if !mine {
                lost.insert(s);
            }
            mine
        });
        Ok(())
    }

    /// The next segment this node can send, with its entries.
    fn next(&mut self, engine: &CacheEngine) -> Result<Option<(i32, Vec<StoredEntry>)>, CacheError> {
        while let Some(&segment) = self.pending.front() {
            let keys = self.keys.get(&segment).map_or(&[][..], Vec::as_slice);
            let Some(mut entries) = engine.container.entries_of(keys, self.removals) else {
                self.list(engine)?;
                continue;
            };
            self.pending.pop_front();
            if !self.excluded.is_empty() {
                entries.retain(|e| !self.excluded.contains(&key_bytes(&e.key)));
            }
            return Ok(Some((segment, entries)));
        }
        Ok(None)
    }
}

/// A batch, and the consumer its results have yet to go through.
type Batch = (PublisherResponse, Option<Arc<dyn CacheConsumer>>);

/// An iteration an originator holds open on this node (`PublisherHandler.PublisherState`).
struct Iteration {
    pipeline: Pipeline,
    batch: usize,
    track_keys: bool,
    source: Source,
    current: Option<(i32, std::vec::IntoIter<StoredEntry>)>,
}

impl Iteration {
    fn batch(&mut self, engine: &CacheEngine) -> Result<PublisherResponse, CacheError> {
        let mut out = PublisherResponse { results: Vec::with_capacity(self.batch), keys: self.track_keys.then(Vec::new), ..PublisherResponse::default() };
        let mut completed = IntSet::new().with_class(IntSetClass::Small);
        // results of the open segment in this batch
        let mut count = 0;
        while out.results.len() < self.batch {
            let Some((segment, entries)) = &mut self.current else {
                match self.source.next(engine)? {
                    Some((segment, entries)) => self.current = Some((segment, entries.into_iter())),
                    None => {
                        out.complete = true;
                        break;
                    }
                }
                continue;
            };
            let segment = *segment;
            match entries.next() {
                Some(entry) => {
                    if let Some(item) = self.pipeline.apply(&entry)? {
                        out.results.push(item);
                        if let Some(keys) = &mut out.keys {
                            keys.push(entry.key);
                        }
                        count += 1;
                    }
                }
                None => {
                    completed.insert(segment);
                    if count > 0 {
                        out.segment_results.push((segment, count));
                        count = 0;
                    }
                    if let Some(keys) = &mut out.keys {
                        keys.clear();
                    }
                    self.current = None;
                }
            }
        }
        if let Some((segment, _)) = &self.current
            && count > 0
        {
            out.segment_results.push((*segment, count));
        }
        out.completed = (!completed.is_empty()).then_some(completed);
        out.lost = (!self.source.lost.is_empty()).then(|| std::mem::replace(&mut self.source.lost, IntSet::new().with_class(IntSetClass::Small)));
        Ok(out)
    }
}

/// An iteration, locked while a batch is built.
type Shared = Arc<Mutex<Iteration>>;

/// The iterations open on this node, by originator and request id.
#[derive(Default)]
pub(crate) struct Publishers {
    open: Mutex<HashMap<(Address, String), Shared>>,
    next_id: AtomicU64,
}

impl Publishers {
    /// How many iterations are open (`PublisherHandler.openPublishers`).
    pub(crate) fn len(&self) -> usize {
        self.open.lock().unwrap().len()
    }
}

impl CacheEngine {
    /// The segments this node reads in its current topology.
    fn segments_read_here(&self) -> Result<IntSet, CacheError> {
        let topology = self.current_topology()?;
        let read = topology.read_consistent_hash().ok_or(CacheError::NotRunning)?;
        let me = self.address();
        Ok(IntSet::of((0..read.num_segments()).filter(|&s| read.locate_owners_for_segment(s).contains(&me)).map(|s| s as i32)))
    }

    /// `segments` that are ones of this cache, which a set off the wire need not be.
    fn own_segments(&self, segments: &IntSet) -> IntSet {
        IntSet::of(segments.iter().filter(|&s| s >= 0 && s < self.cfg.num_segments))
    }

    /// `PublisherHandler.register`: opens the iteration and answers its first batch.
    fn open_iteration(&self, origin: &Address, c: InitialPublisher) -> Result<Batch, CacheError> {
        let members = self.members();
        let pipeline = Pipeline::new(&self.cfg.schema, &c.ops)?;
        if pipeline.flattens() {
            return Err(CacheError::Unsupported("the iteration of a stream with a flatMap".into()));
        }
        let mut iteration = Iteration {
            pipeline,
            batch: c.batch_size.clamp(1, MAX_BATCH) as usize,
            track_keys: c.track_keys,
            source: Source::new(self, &self.own_segments(&c.segments), &c.excluded_keys, c.flags)?,
            current: None,
        };
        let answer = iteration.batch(self)?;
        let consumer = iteration.pipeline.consumer.clone();
        let mut open = self.publishers.open.lock().unwrap();
        // `drop_departed_publishers` may have run before this one was here
        open.retain(|(from, _), _| members.contains(from));
        let id = (origin.clone(), c.request_id);
        if answer.complete {
            open.remove(&id);
        } else {
            open.insert(id, Arc::new(Mutex::new(iteration)));
        }
        Ok((answer, consumer))
    }

    /// `PublisherHandler.getNext`.
    fn next_batch(&self, origin: &Address, request_id: &str) -> Result<Batch, CacheError> {
        let id = (origin.clone(), request_id.to_string());
        let iteration = self.publishers.open.lock().unwrap().get(&id).cloned();
        let iteration = iteration.ok_or_else(|| CacheError::Remote(format!("Publisher for requestId {request_id} doesn't exist!")))?;
        let (answer, consumer) = {
            let mut iteration = iteration.lock().unwrap();
            (iteration.batch(self), iteration.pipeline.consumer.clone())
        };
        if !matches!(&answer, Ok(a) if !a.complete) {
            self.publishers.open.lock().unwrap().remove(&id);
        }
        Ok((answer?, consumer))
    }

    fn close_iteration(&self, origin: &Address, request_id: &str) {
        self.publishers.open.lock().unwrap().remove(&(origin.clone(), request_id.to_string()));
    }

    /// A batch after `forEach`'s consumer ran on each of its results, one after the other (`PeekOperation.mapFlowable`),
    /// before the originator learns of them.
    async fn consumed(self: &Arc<Self>, (answer, consumer): Batch) -> Result<PublisherResponse, CacheError> {
        if let Some(consumer) = consumer {
            let cache = Cache::new(self.clone());
            for item in &answer.results {
                consumer.accept(&cache, item).await.map_err(unsupported)?;
            }
        }
        Ok(answer)
    }

    /// `LocalPublisherManager.entryReduction`.
    fn reduce_here(&self, c: &Reduction) -> Result<SegmentResult, CacheError> {
        let pipeline = Pipeline::new(&self.cfg.schema, &c.ops)?;
        if let Reducer::GroupAndCount(supplier) = &c.reducer {
            self.cfg.schema.check_group_and_count(supplier).map_err(unsupported)?;
        }
        let mut source = Source::new(self, &self.own_segments(&c.segments), &c.excluded_keys, c.flags)?;
        let mut fold = Fold::new(&c.reducer);
        // a count that no operation changes needs no look at the entries
        let every_entry = pipeline.stages.is_empty() && matches!(c.reducer, Reducer::Count);
        while let Some((_, entries)) = source.next(self)? {
            if every_entry {
                fold.add(CacheObject::Null, entries.len() as i64);
                continue;
            }
            for entry in &entries {
                pipeline.run(0, entry, None, &mut |item| {
                    fold.add(
                        match item {
                            StreamItem::Object(value) => value,
                            // only a count sees entries: `group_and_count` takes what they were mapped to
                            StreamItem::Entry(_) => CacheObject::Null,
                        },
                        1,
                    );
                })?;
            }
        }
        Ok(SegmentResult { suspected: Some(source.lost), value: fold.reduced() })
    }

    /// The answer to a stream's command from `origin`.
    pub(crate) async fn handle_stream(self: &Arc<Self>, origin: &Address, command: StreamCommand) -> Result<Option<Response>, CacheError> {
        let value = match command {
            StreamCommand::Initial(c) => {
                let batch = self.open_iteration(origin, c)?;
                ResponseValue::Publisher(self.consumed(batch).await?)
            }
            StreamCommand::Next { request_id, .. } => {
                let batch = self.next_batch(origin, &request_id)?;
                ResponseValue::Publisher(self.consumed(batch).await?)
            }
            StreamCommand::Reduction(c) => ResponseValue::Reduced(self.reduce_here(&c)?),
            StreamCommand::Cancel { request_id } => {
                self.close_iteration(origin, &request_id);
                return Ok(Some(Response::Successful(None)));
            }
        };
        Ok(Some(Response::Successful(Some(Box::new(value)))))
    }

    /// `PublisherHandler`'s view listener: drops the iterations of originators that left.
    pub(crate) fn drop_departed_publishers(&self) {
        let members = self.members();
        self.publishers.open.lock().unwrap().retain(|(from, _), _| members.contains(from));
    }

    /// How many iterations other nodes, and this one, hold open here.
    pub fn open_publishers(&self) -> usize {
        self.publishers.len()
    }

    /// For each of `remaining`, the node a stream reads it from.
    fn targets(&self, remaining: &IntSet) -> Result<(i32, Vec<(Address, IntSet)>), CacheError> {
        let topology = self.current_topology()?;
        let me = self.address();
        let mut targets: Vec<(Address, IntSet)> = Vec::new();
        for segment in remaining.iter() {
            let dist = self.distribution(&topology, segment)?;
            let target = if dist.read_owners.contains(&me) { &me } else { &dist.primary };
            match targets.iter_mut().find(|(a, _)| a == target) {
                Some((_, set)) => {
                    set.insert(segment);
                }
                None => targets.push((target.clone(), IntSet::of([segment]).with_class(IntSetClass::Small))),
            }
        }
        // the remote ones first: they answer while this node reads its own
        targets.sort_by_key(|(a, _)| *a == me);
        Ok((topology.topology_id, targets))
    }

    /// The answer of `target` to `command`; `None` when it cannot answer, and the segments must be asked for again
    /// in a later topology.
    async fn ask(&self, target: &Address, command: StreamCommand) -> Result<Option<ResponseValue>, CacheError> {
        // `JGroupsTransport` answers for a member outside the view with `CacheNotFoundResponse`
        if !self.members().contains(target) {
            return Ok(None);
        }
        let request = CacheRpcCommand { cache_name: self.cfg.name.clone(), payload: CacheRpcPayload::Stream(command) }.to_bytes();
        // ClusterPublisherManagerImpl.start: three times the remote timeout
        match self.transport().invoke(target, request, self.cfg.remote_timeout * 3).await {
            Ok(Some(Response::Successful(Some(value)))) => Ok(Some(*value)),
            Ok(Some(Response::CacheNotFound | Response::Unsure)) | Err(RemoteError::Suspect(_)) => Ok(None),
            Ok(Some(Response::Exception(t))) => Err(CacheError::Remote(format!("{:?}: {}", t.kind, t.message.unwrap_or_default()))),
            Ok(other) => Err(unexpected(&other)),
            Err(RemoteError::Timeout) => Err(CacheError::Timeout(format!("ISPN000476: Timed out waiting for a stream from {target:?}"))),
            Err(RemoteError::Other(m)) => Err(CacheError::Remote(m)),
        }
    }
}

fn unexpected(answer: &dyn std::fmt::Debug) -> CacheError {
    CacheError::Remote(format!("unexpected answer to a stream: {answer:?}"))
}

fn all_segments(engine: &CacheEngine) -> IntSet {
    IntSet::range(engine.cfg.num_segments).with_class(IntSetClass::Small)
}

/// `CacheStream` over a cache's entries. Build it with [`Cache::entry_stream`](super::encoder_cache::Cache::entry_stream);
/// every entry the cache holds from the start of the terminal operation to its end is seen exactly once, also while
/// members join and leave.
#[derive(Clone)]
pub struct CacheStream {
    engine: Arc<CacheEngine>,
    flags: i64,
    ops: Vec<StreamOp>,
    batch: u32,
}

impl CacheStream {
    pub(crate) fn new(engine: Arc<CacheEngine>, flags: i64) -> Self {
        Self { engine, flags, ops: Vec::new(), batch: DEFAULT_BATCH }
    }

    /// `filter(predicate)`: an entry predicate before the first `map`, a predicate of its results after.
    pub fn filter(mut self, predicate: UserValue) -> Self {
        self.ops.push(StreamOp::Filter(predicate));
        self
    }

    /// `flatMap(function)`, after a `map`: for `count` and `group_and_count`.
    pub fn flat_map(mut self, function: UserValue) -> Self {
        self.ops.push(StreamOp::FlatMap(function));
        self
    }

    /// `map(function)`.
    pub fn map(mut self, function: UserValue) -> Self {
        self.ops.push(StreamOp::Map(function));
        self
    }

    /// `distributedBatchSize(size)`: how many results an answer of another node holds at most.
    pub fn distributed_batch_size(mut self, size: u32) -> Self {
        self.batch = size.max(1);
        self
    }

    fn local(&self) -> bool {
        self.flags & flags::CACHE_MODE_LOCAL != 0
    }

    fn reduction(&self, reducer: &Reducer, segments: IntSet, topology_id: i32) -> Reduction {
        let (ops, reducer) = (self.ops.clone(), reducer.clone());
        Reduction { segments, excluded_keys: Vec::new(), flags: self.flags, guarantee: EXACTLY_ONCE, ops, reducer, topology_id }
    }

    /// `forEach(BiConsumer<Cache, R>)`: runs `action`, a registered [`CacheConsumer`], on every result, each on the
    /// member that holds it. A result whose segment moved before it was reported back is consumed again.
    pub async fn for_each(&self, action: UserValue) -> Result<(), CacheError> {
        let mut stream = self.clone();
        stream.ops.push(StreamOp::ForEach(action));
        let mut results = stream.iterator();
        while results.next().await?.is_some() {}
        Ok(())
    }

    /// `count()`.
    pub async fn count(&self) -> Result<u64, CacheError> {
        match self.reduce(Reducer::Count).await? {
            Fold::Count(count) => Ok(count as u64),
            Fold::Groups(_) => Err(CacheError::Remote("a count answered with groups".into())),
        }
    }

    /// `collect(CacheCollectors.collector(supplier))` with a registered supplier of
    /// `groupingBy(identity(), counting())`: how often each result of the mapped stream occurs. Results are the same
    /// when their bytes are.
    pub async fn group_and_count(&self, supplier: UserValue) -> Result<Vec<(CacheObject, u64)>, CacheError> {
        if !self.ops.iter().any(|op| matches!(op, StreamOp::Map(_))) {
            return Err(CacheError::Unsupported("a collect of a stream's entries before a map".into()));
        }
        match self.reduce(Reducer::GroupAndCount(supplier)).await? {
            Fold::Groups(groups) => Ok(groups.into_values().map(|(value, times)| (value, times as u64)).collect()),
            Fold::Count(_) => Err(CacheError::Remote("a collect answered with a count".into())),
        }
    }

    async fn reduce(&self, reducer: Reducer) -> Result<Fold, CacheError> {
        let engine = &self.engine;
        let mut remaining = all_segments(engine);
        let mut fold = Fold::new(&reducer);
        if self.local() {
            fold.merge(engine.reduce_here(&self.reduction(&reducer, remaining, -1))?.value)?;
            return Ok(fold);
        }
        let me = engine.address();
        let mut deadline = tokio::time::Instant::now() + engine.cfg.remote_timeout;
        loop {
            let (topology_id, targets) = engine.targets(&remaining)?;
            let mut asked = tokio::task::JoinSet::new();
            let mut here = None;
            for (target, segments) in targets {
                if target == me {
                    here = Some(segments);
                    continue;
                }
                let (engine, command) = (engine.clone(), self.reduction(&reducer, segments.clone(), topology_id));
                asked.spawn(async move { (segments, engine.ask(&target, StreamCommand::Reduction(command)).await) });
            }
            let mut answers = Vec::new();
            if let Some(segments) = here {
                let result = engine.reduce_here(&self.reduction(&reducer, segments.clone(), topology_id))?;
                answers.push((segments, Some(result)));
            }
            while let Some(joined) = asked.join_next().await {
                let (segments, answer) = joined.map_err(|e| CacheError::Remote(e.to_string()))?;
                let result = match answer? {
                    Some(ResponseValue::Reduced(result)) => Some(result),
                    Some(other) => return Err(unexpected(&other)),
                    None => None,
                };
                answers.push((segments, result));
            }
            let before = remaining.len();
            for (mut segments, result) in answers {
                let Some(result) = result else { continue };
                if let Some(suspected) = &result.suspected {
                    segments.remove_all(suspected);
                }
                fold.merge(result.value)?;
                remaining.remove_all(&segments);
            }
            if remaining.is_empty() {
                return Ok(fold);
            }
            if remaining.len() < before {
                deadline = tokio::time::Instant::now() + engine.cfg.remote_timeout;
            }
            engine.await_retry_topology(topology_id, deadline).await?;
        }
    }

    /// `iterator()`.
    pub fn iterator(&self) -> StreamIterator {
        StreamIterator {
            stream: self.clone(),
            remaining: all_segments(&self.engine),
            received: HashMap::new(),
            ready: VecDeque::new(),
            pass: VecDeque::new(),
            topology_id: None,
            open: None,
            progressed: false,
            deadline: tokio::time::Instant::now() + self.engine.cfg.remote_timeout,
        }
    }
}

/// An iteration under way on one node. Dropped before its last batch, it is closed there: by an iterator dropped
/// early, and by a `next` dropped while it waits.
struct Open {
    engine: Arc<CacheEngine>,
    target: Address,
    request_id: String,
    /// whether the first batch has arrived, so that the next one is asked for
    started: bool,
    /// the node may still hold it
    held: bool,
    segments: IntSet,
}

impl Drop for Open {
    fn drop(&mut self) {
        if !self.held {
            return;
        }
        let engine = &self.engine;
        let request_id = std::mem::take(&mut self.request_id);
        if self.target == engine.address() {
            engine.close_iteration(&self.target, &request_id);
        } else {
            let payload = CacheRpcPayload::Stream(StreamCommand::Cancel { request_id });
            let request = CacheRpcCommand { cache_name: engine.cfg.name.clone(), payload }.to_bytes();
            engine.transport().send(&self.target, request);
        }
    }
}

/// The iterator of a [`CacheStream`]. Dropping it before the end closes what it holds open on other members.
pub struct StreamIterator {
    stream: CacheStream,
    /// segments not yet received to their end
    remaining: IntSet,
    /// the keys received of each of those
    received: HashMap<i32, Vec<CacheObject>>,
    ready: VecDeque<StreamItem>,
    /// the nodes still to ask in this pass
    pass: VecDeque<(Address, IntSet)>,
    /// the topology of this pass
    topology_id: Option<i32>,
    open: Option<Open>,
    progressed: bool,
    deadline: tokio::time::Instant,
}

impl StreamIterator {
    /// The next result, `None` after the last.
    pub async fn next(&mut self) -> Result<Option<StreamItem>, CacheError> {
        loop {
            if let Some(item) = self.ready.pop_front() {
                return Ok(Some(item));
            }
            if self.remaining.is_empty() {
                return Ok(None);
            }
            if self.stream.local() {
                self.read_local().await?;
                continue;
            }
            if self.open.is_some() {
                self.fetch().await?;
                continue;
            }
            if let Some((target, segments)) = self.pass.pop_front() {
                let id = self.stream.engine.publishers.next_id.fetch_add(1, Ordering::Relaxed);
                let request_id = format!("{:?}#{id}", self.stream.engine.address());
                self.open = Some(Open { engine: self.stream.engine.clone(), target, request_id, started: false, held: false, segments });
                continue;
            }
            // a pass is over with segments left: they moved, ask again in a later topology
            if let Some(id) = self.topology_id {
                if self.progressed {
                    self.deadline = tokio::time::Instant::now() + self.stream.engine.cfg.remote_timeout;
                }
                self.stream.engine.await_retry_topology(id, self.deadline).await?;
            }
            let (topology_id, targets) = self.stream.engine.targets(&self.remaining)?;
            self.topology_id = Some(topology_id);
            self.progressed = false;
            self.pass = targets.into();
        }
    }

    /// Everything this node holds, for a `CACHE_MODE_LOCAL` stream.
    async fn read_local(&mut self) -> Result<(), CacheError> {
        let engine = &self.stream.engine;
        let pipeline = Pipeline::new(&engine.cfg.schema, &self.stream.ops)?;
        let mut results = Vec::new();
        for entry in engine.container.entries() {
            if let Some(item) = pipeline.apply(&entry)? {
                results.push(item);
            }
        }
        let batch = (PublisherResponse { results, ..PublisherResponse::default() }, pipeline.consumer);
        self.ready.extend(engine.consumed(batch).await?.results);
        self.remaining.clear();
        Ok(())
    }

    /// One batch of the open iteration.
    async fn fetch(&mut self) -> Result<(), CacheError> {
        let engine = self.stream.engine.clone();
        let me = engine.address();
        // a `next` dropped while waiting leaves nothing open here, and its segments are asked for again
        let Some(mut open) = self.open.take() else { return Ok(()) };
        let topology_id = self.topology_id.unwrap_or(0);
        let command = if open.started {
            StreamCommand::Next { request_id: open.request_id.clone(), topology_id }
        } else {
            let excluded_keys = open.segments.iter().filter_map(|s| self.received.get(&s)).flatten().cloned().collect();
            let ops = self.stream.ops.clone();
            StreamCommand::Initial(InitialPublisher {
                request_id: open.request_id.clone(),
                guarantee: EXACTLY_ONCE,
                batch_size: self.stream.batch,
                segments: open.segments.clone(),
                excluded_keys,
                flags: self.stream.flags,
                // a map hides the keys
                track_keys: ops.iter().any(|op| matches!(op, StreamOp::Map(_))),
                ops,
                topology_id,
            })
        };
        open.held = true;
        let response = if open.target == me {
            match command {
                StreamCommand::Initial(c) => Some(engine.consumed(engine.open_iteration(&me, c)?).await?),
                _ => Some(engine.consumed(engine.next_batch(&me, &open.request_id)?).await?),
            }
        } else {
            match engine.ask(&open.target, command).await? {
                Some(ResponseValue::Publisher(response)) => Some(response),
                Some(other) => return Err(unexpected(&other)),
                None => None,
            }
        };
        // the node no longer runs the cache
        let Some(response) = response else {
            open.held = false;
            return Ok(());
        };
        open.started = true;
        open.held = !response.complete;
        self.take(response)?;
        if open.held {
            self.open = Some(open);
        }
        Ok(())
    }

    fn take(&mut self, response: PublisherResponse) -> Result<(), CacheError> {
        let mut at = 0;
        for (i, &(segment, count)) in response.segment_results.iter().enumerate() {
            let end = at + count as usize;
            let results = response.results.get(at..end).ok_or_else(|| CacheError::Remote("a stream's batch counts more results than it has".into()))?;
            let received = self.received.entry(segment).or_default();
            received.extend(results.iter().filter_map(|r| match r {
                StreamItem::Entry(e) => Some(e.key.clone()),
                StreamItem::Object(_) => None,
            }));
            // with tracked keys they are sent for the segment still open, the last one
            if i + 1 == response.segment_results.len()
                && let Some(keys) = &response.keys
            {
                received.extend(keys.iter().cloned());
            }
            at = end;
        }
        for segment in response.completed.iter().flat_map(IntSet::iter) {
            self.received.remove(&segment);
            self.progressed |= self.remaining.remove(segment);
        }
        self.progressed |= !response.results.is_empty();
        self.ready.extend(response.results);
        Ok(())
    }
}
