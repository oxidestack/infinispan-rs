//! The commands and answers of a stream over a cache's entries, as 15.0.19.Final writes them
//! (`reactive/publisher/impl/commands/`): `InitialPublisherCommand`, `NextPublisherCommand` and
//! `CancelPublisherCommand` for an iterator, `ReductionPublisherRequestCommand` for a `count` or a `collect`, with
//! `PublisherResponse`, `KeyPublisherResponse` and `SegmentPublisherResult`. Every layout is checked against
//! `tests/vectors/stream.hex`, taken off the wire of two Java nodes.
//!
//! The intermediate operations ported are `filter`, `map`, `flatMap` and the `peek` that `forEach` with a cache is.

use crate::commands::object::{CacheObject, UserValue};
use crate::marshall::error::{Error, Result};
use crate::marshall::marshall_util::{marshall_size, unmarshall_size};
use crate::marshall::primitives::PrimitiveValue;
use crate::statetransfer::chunk::InternalCacheEntry;
use crate::statetransfer::int_set::IntSet;
use crate::topology::wire::{ID_INTERNAL, ID_MAPS, ID_NULL, ObjectInput, ObjectOutput};

/// `InitialPublisherCommand.COMMAND_ID`.
pub const INITIAL_PUBLISHER_COMMAND_ID: u8 = 18;
/// `NextPublisherCommand.COMMAND_ID`.
pub const NEXT_PUBLISHER_COMMAND_ID: u8 = 25;
/// `ReductionPublisherRequestCommand.COMMAND_ID`.
pub const REDUCTION_PUBLISHER_COMMAND_ID: u8 = 31;
/// `CancelPublisherCommand.COMMAND_ID`.
pub const CANCEL_PUBLISHER_COMMAND_ID: u8 = 49;

// `Ids.java`: the externalizers a stream's objects are written with
const ID_COLLECTIONS: u8 = 2;
const ID_INTERMEDIATE_OPERATIONS: u8 = 0x54;
const ID_INT_SET: u8 = 0x84;
pub(crate) const ID_SEGMENT_PUBLISHER_RESULT: u8 = 0x8c;
const ID_PUBLISHER_REDUCERS: u8 = 0x8d;
const ID_CACHE_INTERMEDIATE_PUBLISHER: u8 = 0x8e;
const ID_CACHE_STREAM_INTERMEDIATE_REDUCER: u8 = 0x8f;
pub(crate) const ID_PUBLISHER_RESPONSE: u8 = 0x95;

// `MapExternalizer`'s `HashMap`
const HASH_MAP: u8 = 0;
// `CollectionExternalizer`'s `ArrayDeque`
const ARRAY_DEQUE: u8 = 8;
// `IntermediateOperationExternalizer`
const FILTER: u8 = 1;
const MAP: u8 = 7;
const FLAT_MAP: u8 = 2;
const PEEK: u8 = 11;
// `CacheBiConsumers.Externalizer`, and its `ExternalizerId` of a consumer of objects
const ID_CACHE_BI_CONSUMERS: u8 = 0x96;
const OBJECT_CONSUMER: u8 = 0;
// `PublisherReducersExternalizer.ExternalizerId`
const SUM_REDUCER: u8 = 15;
const SUM_FINALIZER: u8 = 16;
const COLLECTOR_FINALIZER: u8 = 4;
const COLLECTOR_REDUCER: u8 = 5;

/// What `CacheCollectors.collector(supplier)` is written as, before the supplier: an object of a foreign externalizer,
/// named by its class.
const CACHE_COLLECTOR: &[u8] = b"\x04\x02\x90\x00\x00\x00Uorg.infinispan.stream.CacheCollectors$CollectorSupplier$CollectorSupplierExternalizer";

/// `DeliveryGuarantee.EXACTLY_ONCE`, what a rehash-aware stream asks for.
pub const EXACTLY_ONCE: u8 = 2;

/// The `map(EncoderEntryMapper)` every stream of a cache's `entrySet()` begins with, as a cache with no `encoding`
/// configured writes it. Between the cache's storage and its request form it changes nothing, so a node that stores
/// what it is sent skips it; a Java node needs it in what it receives.
const ENCODER_MAP: &[u8] = b"\x02T\x07\x02|\x02\x00\x01\x00\x04\x02\x90\x00\x00\x00Eorg.infinispan.commons.dataconversion.MediaType$MediaTypeExternalizer\x01\x00\x01\x02\x01\x07\x00\x00\x01\x00\x04\x02\x90\x00\x00\x00Eorg.infinispan.commons.dataconversion.MediaType$MediaTypeExternalizer\x01\x00\x01\x02\x01\x07";

fn write_encoder_map(o: &mut ObjectOutput) {
    o.w.write_raw(ENCODER_MAP);
}

fn skip_encoder_map(i: &mut ObjectInput) -> bool {
    let mut peek = i.r;
    let found = peek.read_raw(ENCODER_MAP.len()).is_ok_and(|b| b == ENCODER_MAP);
    if found {
        i.r = peek;
    }
    found
}

/// One `filter` or `map` of a stream, carrying the application's function.
#[derive(Debug, Clone, PartialEq)]
pub enum StreamOp {
    /// `filter(predicate)`.
    Filter(UserValue),
    /// `map(function)`.
    Map(UserValue),
    /// `flatMap(function)`.
    FlatMap(UserValue),
    /// `peek(CacheBiConsumers.objectConsumer(action))`, which is how `forEach(BiConsumer<Cache, R>)` runs `action`.
    ForEach(UserValue),
}

impl StreamOp {
    /// The function the operation carries.
    pub fn function(&self) -> &UserValue {
        match self {
            StreamOp::Filter(f) | StreamOp::Map(f) | StreamOp::FlatMap(f) | StreamOp::ForEach(f) => f,
        }
    }
}

/// `InitialPublisherCommand`: starts an iteration over some segments and asks for its first batch.
#[derive(Debug, Clone, PartialEq)]
pub struct InitialPublisher {
    /// Names the iteration, unique for the node that starts it.
    pub request_id: String,
    /// The `DeliveryGuarantee`'s ordinal.
    pub guarantee: u8,
    /// How many results an answer holds at most.
    pub batch_size: u32,
    /// The segments to iterate.
    pub segments: IntSet,
    /// Keys not to send: the ones already received of a segment asked for again.
    pub excluded_keys: Vec<CacheObject>,
    /// `Flag` bits.
    pub flags: i64,
    /// Whether the answers name the keys of the results, which a `map` hides.
    pub track_keys: bool,
    /// The intermediate operations.
    pub ops: Vec<StreamOp>,
    /// The topology the command was sent in.
    pub topology_id: i32,
}

/// How a reduction folds the results of a stream.
#[derive(Debug, Clone, PartialEq)]
pub enum Reducer {
    /// `count()`: how many there are.
    Count,
    /// `collect(CacheCollectors.collector(supplier))`, with the supplier of `groupingBy(identity(), counting())`: how
    /// often each one occurs.
    GroupAndCount(UserValue),
}

/// `ReductionPublisherRequestCommand`.
#[derive(Debug, Clone, PartialEq)]
pub struct Reduction {
    /// The segments to reduce.
    pub segments: IntSet,
    /// Keys to leave out.
    pub excluded_keys: Vec<CacheObject>,
    /// `Flag` bits.
    pub flags: i64,
    /// The `DeliveryGuarantee`'s ordinal.
    pub guarantee: u8,
    /// The intermediate operations.
    pub ops: Vec<StreamOp>,
    /// What is done with the results.
    pub reducer: Reducer,
    /// The topology the command was sent in.
    pub topology_id: i32,
}

/// A stream's command.
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::large_enum_variant)] // short-lived value, never stored in bulk
pub enum StreamCommand {
    /// The first batch of an iteration.
    Initial(InitialPublisher),
    /// `NextPublisherCommand`: the next batch.
    Next {
        /// The iteration.
        request_id: String,
        /// The topology the command was sent in.
        topology_id: i32,
    },
    /// `CancelPublisherCommand`: the iteration is closed early.
    Cancel {
        /// The iteration.
        request_id: String,
    },
    /// A reduction.
    Reduction(Reduction),
}

impl StreamCommand {
    /// The command's id on the wire.
    pub fn command_id(&self) -> u8 {
        match self {
            StreamCommand::Initial(_) => INITIAL_PUBLISHER_COMMAND_ID,
            StreamCommand::Next { .. } => NEXT_PUBLISHER_COMMAND_ID,
            StreamCommand::Cancel { .. } => CANCEL_PUBLISHER_COMMAND_ID,
            StreamCommand::Reduction(_) => REDUCTION_PUBLISHER_COMMAND_ID,
        }
    }

    /// The topology the command waits for, `None` for a cancel.
    pub fn topology_id(&self) -> Option<i32> {
        match self {
            StreamCommand::Initial(c) => Some(c.topology_id),
            StreamCommand::Next { topology_id, .. } => Some(*topology_id),
            StreamCommand::Cancel { .. } => None,
            StreamCommand::Reduction(c) => Some(c.topology_id),
        }
    }

    /// The user objects the command carries: its functions and excluded keys.
    pub fn user_values(&self) -> Vec<&UserValue> {
        let (ops, keys): (&[StreamOp], &[CacheObject]) = match self {
            StreamCommand::Initial(c) => (&c.ops, &c.excluded_keys),
            StreamCommand::Reduction(c) => (&c.ops, &c.excluded_keys),
            StreamCommand::Next { .. } | StreamCommand::Cancel { .. } => (&[], &[]),
        };
        let keys = keys.iter().filter_map(|k| match k {
            CacheObject::User(u) => Some(u),
            _ => None,
        });
        let supplier = match self {
            StreamCommand::Reduction(Reduction { reducer: Reducer::GroupAndCount(s), .. }) => Some(s),
            _ => None,
        };
        ops.iter().map(StreamOp::function).chain(keys).chain(supplier).collect()
    }

    /// `writeTo`, then the topology id of a `TopologyAffectedCommand`.
    pub(crate) fn write(&self, o: &mut ObjectOutput) {
        match self {
            StreamCommand::Initial(c) => {
                o.w.write_utf(&c.request_id);
                o.w.write_unsigned_byte(c.guarantee);
                o.write_unsigned_int(c.batch_size);
                write_segments(o, &c.segments);
                write_keys(o, None);
                write_keys(o, Some(&c.excluded_keys));
                o.w.write_long(c.flags);
                o.w.write_boolean(true); // an entry stream
                o.w.write_boolean(c.track_keys);
                // CacheIntermediatePublisher
                o.write_internal_header(ID_CACHE_INTERMEDIATE_PUBLISHER);
                write_ops(o, &c.ops);
                o.w.write_int(c.topology_id);
            }
            StreamCommand::Next { request_id, topology_id } => {
                o.w.write_utf(request_id);
                o.w.write_int(*topology_id);
            }
            StreamCommand::Cancel { request_id } => o.w.write_utf(request_id),
            StreamCommand::Reduction(c) => {
                o.write_null(); // the origin, which the receiver sets
                o.w.write_boolean(false); // sequential
                o.w.write_unsigned_byte(c.guarantee);
                write_segments(o, &c.segments);
                write_keys(o, None);
                write_keys(o, Some(&c.excluded_keys));
                o.w.write_long(c.flags);
                o.w.write_boolean(true); // an entry stream
                o.w.write_boolean(false); // the transformer and the finalizer differ
                o.write_internal_header(ID_CACHE_STREAM_INTERMEDIATE_REDUCER);
                write_ops(o, &c.ops);
                match &c.reducer {
                    Reducer::Count => {
                        write_reducer(o, SUM_REDUCER);
                        write_reducer(o, SUM_FINALIZER);
                    }
                    Reducer::GroupAndCount(supplier) => {
                        write_collector(o, COLLECTOR_REDUCER, supplier);
                        write_collector(o, COLLECTOR_FINALIZER, supplier);
                    }
                }
                o.w.write_int(c.topology_id);
            }
        }
    }

    /// Reads the command `id` names.
    pub(crate) fn read(i: &mut ObjectInput, id: u8) -> Result<Self> {
        Ok(match id {
            INITIAL_PUBLISHER_COMMAND_ID => {
                let request_id = i.r.read_utf()?;
                let guarantee = i.r.read_unsigned_byte()?;
                let batch_size = i.read_unsigned_int()?;
                let segments = read_segments(i)?;
                no_key_filter(i)?;
                let excluded_keys = read_keys(i)?.unwrap_or_default();
                let flags = i.r.read_long()?;
                entry_stream(i)?;
                let track_keys = i.r.read_boolean()?;
                i.expect_internal(ID_CACHE_INTERMEDIATE_PUBLISHER, "a stream's publisher: only filter and map are supported")?;
                let ops = read_ops(i)?;
                let topology_id = i.r.read_int()?;
                StreamCommand::Initial(InitialPublisher { request_id, guarantee, batch_size, segments, excluded_keys, flags, track_keys, ops, topology_id })
            }
            NEXT_PUBLISHER_COMMAND_ID => StreamCommand::Next { request_id: i.r.read_utf()?, topology_id: i.r.read_int()? },
            CANCEL_PUBLISHER_COMMAND_ID => StreamCommand::Cancel { request_id: i.r.read_utf()? },
            REDUCTION_PUBLISHER_COMMAND_ID => {
                let _origin = i.read_cache_object()?;
                let _parallel = i.r.read_boolean()?;
                let guarantee = i.r.read_unsigned_byte()?;
                let segments = read_segments(i)?;
                no_key_filter(i)?;
                let excluded_keys = read_keys(i)?.unwrap_or_default();
                let flags = i.r.read_long()?;
                entry_stream(i)?;
                if i.r.read_boolean()? {
                    return Err(Error::Malformed("unsupported stream reduction".into()));
                }
                let ops = if next_is(i, ID_CACHE_STREAM_INTERMEDIATE_REDUCER) {
                    i.expect_internal(ID_CACHE_STREAM_INTERMEDIATE_REDUCER, "a stream's reducer")?;
                    read_ops(i)?
                } else {
                    Vec::new()
                };
                let reducer = match read_reducer(i)? {
                    SUM_REDUCER => Reducer::Count,
                    COLLECTOR_REDUCER => Reducer::GroupAndCount(read_collector(i)?),
                    other => return Err(Error::UnknownTag { what: "unsupported stream reducer", value: other as i64 }),
                };
                match (read_reducer(i)?, &reducer) {
                    (SUM_FINALIZER, Reducer::Count) => {}
                    (COLLECTOR_FINALIZER, Reducer::GroupAndCount(_)) => _ = read_collector(i)?,
                    (other, _) => return Err(Error::UnknownTag { what: "unsupported stream finalizer", value: other as i64 }),
                }
                let topology_id = i.r.read_int()?;
                StreamCommand::Reduction(Reduction { segments, excluded_keys, flags, guarantee, ops, reducer, topology_id })
            }
            other => return Err(Error::UnknownTag { what: "stream command id", value: other as i64 }),
        })
    }
}

fn next_is(i: &ObjectInput, externalizer: u8) -> bool {
    let mut peek = i.r;
    peek.read_unsigned_byte().is_ok_and(|t| t == ID_INTERNAL) && peek.read_unsigned_byte().is_ok_and(|t| t == externalizer)
}

fn entry_stream(i: &mut ObjectInput) -> Result<()> {
    if i.r.read_boolean()? { Ok(()) } else { Err(Error::Malformed("unsupported stream: only one of entries".into())) }
}

fn write_segments(o: &mut ObjectOutput, s: &IntSet) {
    o.write_internal_header(ID_INT_SET);
    o.write_int_set(s);
}

fn read_segments(i: &mut ObjectInput) -> Result<IntSet> {
    i.expect_internal(ID_INT_SET, "a segment set")?;
    i.read_int_set()
}

/// `MarshallUtil.marshallCollection`: `None` is the `null` collection, which an empty `excludedKeys` also is.
fn write_keys(o: &mut ObjectOutput, keys: Option<&[CacheObject]>) {
    match keys {
        Some(keys) if !keys.is_empty() => {
            marshall_size(&mut o.w, keys.len() as i32);
            for k in keys {
                o.write_cache_object(k);
            }
        }
        _ => marshall_size(&mut o.w, -1),
    }
}

fn read_keys(i: &mut ObjectInput) -> Result<Option<Vec<CacheObject>>> {
    let n = unmarshall_size(&mut i.r)?;
    if n < 0 {
        return Ok(None);
    }
    // every key takes a byte at least, so a count beyond the frame allocates nothing
    let mut keys = Vec::with_capacity((n as usize).min(i.r.remaining()));
    for _ in 0..n {
        keys.push(i.read_cache_object()?);
    }
    Ok(Some(keys))
}

fn no_key_filter(i: &mut ObjectInput) -> Result<()> {
    match read_keys(i)? {
        None => Ok(()),
        Some(_) => Err(Error::Malformed("unsupported stream: filterKeys".into())),
    }
}

/// The operations' `ArrayDeque`: the encoder's `map`, then `ops`.
fn write_ops(o: &mut ObjectOutput, ops: &[StreamOp]) {
    o.write_internal_header(ID_COLLECTIONS);
    o.w.write_unsigned_byte(ARRAY_DEQUE);
    marshall_size(&mut o.w, ops.len() as i32 + 1);
    write_encoder_map(o);
    for op in ops {
        o.write_internal_header(ID_INTERMEDIATE_OPERATIONS);
        o.w.write_unsigned_byte(match op {
            StreamOp::Filter(_) => FILTER,
            StreamOp::Map(_) => MAP,
            StreamOp::FlatMap(_) => FLAT_MAP,
            StreamOp::ForEach(_) => PEEK,
        });
        if matches!(op, StreamOp::ForEach(_)) {
            o.write_internal_header(ID_CACHE_BI_CONSUMERS);
            o.w.write_unsigned_byte(OBJECT_CONSUMER);
        }
        o.write_user_value(op.function());
    }
}

fn read_ops(i: &mut ObjectInput) -> Result<Vec<StreamOp>> {
    i.expect_internal(ID_COLLECTIONS, "a stream's operations")?;
    let kind = i.r.read_unsigned_byte()?;
    if kind != ARRAY_DEQUE {
        return Err(Error::UnknownTag { what: "collection of a stream's operations", value: kind as i64 });
    }
    let n = unmarshall_size(&mut i.r)?;
    let mut ops = Vec::new();
    for at in 0..n.max(0) {
        if at == 0 && skip_encoder_map(i) {
            continue;
        }
        i.expect_internal(ID_INTERMEDIATE_OPERATIONS, "a stream's operation")?;
        let kind = i.r.read_unsigned_byte()?;
        if kind == PEEK {
            i.expect_internal(ID_CACHE_BI_CONSUMERS, "unsupported stream operation: peek")?;
            if i.r.read_unsigned_byte()? != OBJECT_CONSUMER {
                return Err(Error::Malformed("unsupported stream operation: a consumer of primitives".into()));
            }
        }
        let function = match i.read_cache_object()? {
            CacheObject::User(u) => u,
            other => return Err(Error::Malformed(format!("unsupported stream function {other:?}"))),
        };
        ops.push(match kind {
            FILTER => StreamOp::Filter(function),
            MAP => StreamOp::Map(function),
            PEEK => StreamOp::ForEach(function),
            FLAT_MAP => StreamOp::FlatMap(function),
            other => return Err(Error::UnknownTag { what: "unsupported intermediate operation of a stream", value: other as i64 }),
        });
    }
    Ok(ops)
}

fn write_reducer(o: &mut ObjectOutput, id: u8) {
    o.write_internal_header(ID_PUBLISHER_REDUCERS);
    o.w.write_unsigned_byte(id);
}

fn read_reducer(i: &mut ObjectInput) -> Result<u8> {
    i.expect_internal(ID_PUBLISHER_REDUCERS, "unsupported stream operation")?;
    i.r.read_unsigned_byte()
}

fn write_collector(o: &mut ObjectOutput, id: u8, supplier: &UserValue) {
    write_reducer(o, id);
    o.w.write_raw(CACHE_COLLECTOR);
    o.write_user_value(supplier);
}

fn read_collector(i: &mut ObjectInput) -> Result<UserValue> {
    if i.r.read_raw(CACHE_COLLECTOR.len())? != CACHE_COLLECTOR {
        return Err(Error::Malformed("unsupported stream collector: only those of CacheCollectors".into()));
    }
    match i.read_cache_object()? {
        CacheObject::User(u) => Ok(u),
        other => Err(Error::Malformed(format!("unsupported stream collector {other:?}"))),
    }
}

/// One result of a stream: an entry, or what a `map` made of one.
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::large_enum_variant)] // a batch is a vector of these and is not kept
pub enum StreamItem {
    /// A cache entry.
    Entry(InternalCacheEntry),
    /// A mapped value.
    Object(CacheObject),
}

impl StreamItem {
    fn write(&self, o: &mut ObjectOutput) {
        match self {
            StreamItem::Entry(e) => o.write_internal_cache_entry(e),
            StreamItem::Object(v) => o.write_cache_object(v),
        }
    }

    fn read(i: &mut ObjectInput) -> Result<Self> {
        // an internal object is an entry here; anything else is a key or value
        let mut peek = i.r;
        if peek.read_unsigned_byte()? == ID_INTERNAL {
            Ok(StreamItem::Entry(i.read_internal_cache_entry()?))
        } else {
            Ok(StreamItem::Object(i.read_cache_object()?))
        }
    }
}

/// `PublisherResponse`, and with `keys` `KeyPublisherResponse`: a batch of an iteration.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PublisherResponse {
    /// Segments all of whose results have been sent.
    pub completed: Option<IntSet>,
    /// Segments this node could not answer for, to be asked again.
    pub lost: Option<IntSet>,
    /// Whether this is the last batch.
    pub complete: bool,
    /// `(segment, count)` of the results, in their order.
    pub segment_results: Vec<(i32, u32)>,
    /// The results.
    pub results: Vec<StreamItem>,
    /// With tracked keys, the keys of the segment still open.
    pub keys: Option<Vec<CacheObject>>,
}

/// `SegmentPublisherResult`: what a reduction made of the segments it answered for.
#[derive(Debug, Clone, PartialEq)]
pub struct SegmentResult {
    /// Segments not reduced, to be asked again.
    pub suspected: Option<IntSet>,
    /// The result of the others.
    pub value: Reduced,
}

/// The result of a [`Reducer`].
#[derive(Debug, Clone, PartialEq)]
pub enum Reduced {
    /// `count()`'s.
    Count(i64),
    /// Each result with its count, as the map of `counting()`'s `long[1]` containers that Java sends.
    Groups(Vec<(CacheObject, CacheObject)>),
}

fn write_optional_segments(o: &mut ObjectOutput, s: Option<&IntSet>) {
    match s {
        Some(s) => write_segments(o, s),
        None => o.write_null(),
    }
}

fn read_optional_segments(i: &mut ObjectInput) -> Result<Option<IntSet>> {
    let mut peek = i.r;
    if peek.read_unsigned_byte()? == ID_NULL {
        i.r = peek;
        return Ok(None);
    }
    read_segments(i).map(Some)
}

impl PublisherResponse {
    /// `writeObject` of the response.
    pub(crate) fn write(&self, o: &mut ObjectOutput) {
        o.write_internal_header(ID_PUBLISHER_RESPONSE);
        write_optional_segments(o, self.completed.as_ref());
        write_optional_segments(o, self.lost.as_ref());
        o.w.write_boolean(self.complete);
        o.write_unsigned_int(self.segment_results.len() as u32);
        for &(segment, count) in &self.segment_results {
            o.write_unsigned_int(segment as u32);
            o.write_unsigned_int(count);
        }
        o.write_unsigned_int(self.results.len() as u32);
        for item in &self.results {
            item.write(o);
        }
        o.w.write_boolean(self.keys.is_some());
        if let Some(keys) = &self.keys {
            o.write_unsigned_int(keys.len() as u32);
            for k in keys {
                o.write_cache_object(k);
            }
        }
    }

    /// `readObject` of one.
    pub(crate) fn read(i: &mut ObjectInput) -> Result<Self> {
        i.expect_internal(ID_PUBLISHER_RESPONSE, "a publisher response")?;
        let completed = read_optional_segments(i)?;
        let lost = read_optional_segments(i)?;
        let complete = i.r.read_boolean()?;
        let mut segment_results = Vec::new();
        for _ in 0..i.read_unsigned_int()? {
            segment_results.push((i.read_unsigned_int()? as i32, i.read_unsigned_int()?));
        }
        let n = i.read_unsigned_int()? as usize;
        let mut results = Vec::with_capacity(n.min(i.r.remaining()));
        for _ in 0..n {
            results.push(StreamItem::read(i)?);
        }
        let keys = if i.r.read_boolean()? {
            let n = i.read_unsigned_int()? as usize;
            let mut keys = Vec::with_capacity(n.min(i.r.remaining()));
            for _ in 0..n {
                keys.push(i.read_cache_object()?);
            }
            Some(keys)
        } else {
            None
        };
        Ok(Self { completed, lost, complete, segment_results, results, keys })
    }
}

impl SegmentResult {
    /// `writeObject` of the result.
    pub(crate) fn write(&self, o: &mut ObjectOutput) {
        o.write_internal_header(ID_SEGMENT_PUBLISHER_RESULT);
        write_optional_segments(o, self.suspected.as_ref());
        match &self.value {
            Reduced::Count(count) => o.write_cache_object(&CacheObject::Primitive(PrimitiveValue::LongObj(*count))),
            Reduced::Groups(groups) => {
                o.write_internal_header(ID_MAPS);
                o.w.write_unsigned_byte(HASH_MAP);
                o.write_map(groups);
            }
        }
    }

    /// `readObject` of one.
    pub(crate) fn read(i: &mut ObjectInput) -> Result<Self> {
        i.expect_internal(ID_SEGMENT_PUBLISHER_RESULT, "a segment publisher result")?;
        let suspected = read_optional_segments(i)?;
        let mut peek = i.r;
        if peek.read_unsigned_byte()? == ID_INTERNAL && peek.read_unsigned_byte()? == ID_MAPS {
            i.expect_internal(ID_MAPS, "a map")?;
            let kind = i.r.read_unsigned_byte()?;
            if kind != HASH_MAP {
                return Err(Error::UnknownTag { what: "map of a collect", value: kind as i64 });
            }
            return Ok(Self { suspected, value: Reduced::Groups(i.read_map()?) });
        }
        match i.read_cache_object()? {
            CacheObject::Primitive(PrimitiveValue::LongObj(count)) => Ok(Self { suspected, value: Reduced::Count(count) }),
            other => Err(Error::Malformed(format!("a count of {other:?}"))),
        }
    }
}
