//! The user-facing cache API on one node: what `CacheImpl`/`EncoderCache` do before a command enters the
//! interceptor chain (`cache/impl/CacheImpl.java`, `EncoderCache.java:661-686`): build the command with
//! its segment, default metadata, matcher, flags and a fresh `CommandInvocationId`, run it through the
//! [`CacheEngine`], and turn the outcome into the Java return value.
//!
//! Matchers per operation (`PutKeyValueCommand`/`ReplaceCommand`/`RemoveCommand` constructors):
//! `put` `MATCH_ALWAYS`; `putIfAbsent` `MATCH_EXPECTED`; `replace(k, v)` `MATCH_NON_NULL`;
//! `replace(k, old, new)` and `remove(k, v)` `MATCH_EXPECTED`; `remove(k)` `MATCH_ALWAYS`.

use std::sync::Arc;
use std::time::Duration;

use super::container::key_bytes;
use super::write_pipeline::{CacheEngine, CacheError, EntryListener, Outcome};
use crate::ch::address::Address;
use crate::commands::compute_function::BiFunctionMapper;
use crate::commands::object::UserValue;
use crate::commands::metadata::{Expiry, Metadata};
use crate::commands::object::CacheObject;
use crate::commands::write::*;
use crate::marshall::primitives::PrimitiveValue;
use crate::notify::cache_notifier::ListenerFilters;
use crate::notify::listener_registration::{ListenerDefinition, NotifierError};

/// `EncoderCache`: the application's handle on a clustered cache.
#[derive(Clone)]
pub struct Cache {
    engine: Arc<CacheEngine>,
    flags: i64,
}

impl Cache {
    /// The cache running on `engine`.
    pub fn new(engine: Arc<CacheEngine>) -> Self {
        Self { engine, flags: 0 }
    }

    /// The engine the cache runs on.
    pub fn engine(&self) -> &Arc<CacheEngine> {
        &self.engine
    }

    /// The cache's name.
    pub fn name(&self) -> &str {
        &self.engine.cfg.name
    }

    /// The local node's address.
    pub fn address(&self) -> Address {
        self.engine.address()
    }

    /// `AdvancedCache.withFlags`.
    pub fn with_flags(&self, flags: i64) -> Cache {
        Cache { engine: self.engine.clone(), flags: self.flags | flags }
    }

    /// `entrySet().stream()`: over the whole cache, or with `CACHE_MODE_LOCAL` over what this node holds.
    pub fn entry_stream(&self) -> super::stream::CacheStream {
        super::stream::CacheStream::new(self.engine.clone(), self.flags)
    }

    /// Registers `l`, called after each change applied on this node.
    pub fn add_listener(&self, l: Arc<dyn EntryListener>) {
        self.engine.add_listener(l);
    }

    /// `Cache.addListener(listener)`: register an annotated listener (see [`crate::notify`]).
    pub fn add_cache_listener(&self, l: &Arc<ListenerDefinition>) -> Result<(), NotifierError> {
        self.engine.add_cache_listener(l, ListenerFilters::default())
    }

    /// `Listenable.addListener(listener, filter, converter)`.
    pub fn add_cache_listener_filtered(&self, l: &Arc<ListenerDefinition>, filters: ListenerFilters) -> Result<(), NotifierError> {
        self.engine.add_cache_listener(l, filters)
    }

    /// `Cache.removeListener(listener)`.
    pub fn remove_cache_listener(&self, l: &Arc<ListenerDefinition>) -> Result<(), NotifierError> {
        self.engine.notifier().remove_listener(l)
    }

    /// `AdvancedCache.getListeners()`.
    pub fn cache_listeners(&self) -> Vec<Arc<ListenerDefinition>> {
        self.engine.notifier().get_listeners()
    }

    fn id(&self) -> CommandInvocationId {
        CommandInvocationId::generate(self.address())
    }

    fn visible(&self, value: CacheObject) -> Option<CacheObject> {
        if self.flags & flags::IGNORE_RETURN_VALUES != 0 || value.is_null() { None } else { Some(value) }
    }

    async fn run(&self, cmd: WriteCommand) -> Result<Outcome, CacheError> {
        self.engine.execute(cmd).await
    }

    /// `put(key, value)`: stores `value` and returns the previous one.
    pub async fn put(&self, key: &CacheObject, value: &CacheObject) -> Result<Option<CacheObject>, CacheError> {
        self.put_with_metadata(key, value, Metadata::DEFAULT).await
    }

    /// `put(key, value, lifespan, unit)`.
    pub async fn put_with_lifespan(&self, key: &CacheObject, value: &CacheObject, lifespan: Duration) -> Result<Option<CacheObject>, CacheError> {
        let m = Metadata { expiry: Expiry::Expirable { lifespan: lifespan.as_millis() as i64, max_idle: -1 }, version: None };
        self.put_with_metadata(key, value, m).await
    }

    /// `put` with the expiration and version in `metadata`.
    pub async fn put_with_metadata(&self, key: &CacheObject, value: &CacheObject, metadata: Metadata) -> Result<Option<CacheObject>, CacheError> {
        let o = self
            .run(WriteCommand::Put(PutKeyValue { internal_metadata: None,
                key: key.clone(),
                value: value.clone(),
                segment: self.engine.segment_of(key)?,
                metadata: Some(metadata),
                value_matcher: ValueMatcher::MatchAlways,
                invocation_id: self.id(),
                flags: self.flags,
                put_if_absent: false,
                return_entry: false,
                topology_id: -1,
            }))
            .await?;
        Ok(self.visible(o.value))
    }

    /// `putAll(map)`: stores every entry; of a key given twice the last value counts. The previous values are not
    /// asked for (`CacheImpl.putAll` adds `IGNORE_RETURN_VALUES`).
    pub async fn put_all(&self, entries: &[(CacheObject, CacheObject)]) -> Result<(), CacheError> {
        self.put_all_with_metadata(entries, Metadata::DEFAULT).await
    }

    /// `putAll(map, lifespan, unit)`.
    pub async fn put_all_with_lifespan(&self, entries: &[(CacheObject, CacheObject)], lifespan: Duration) -> Result<(), CacheError> {
        let m = Metadata { expiry: Expiry::Expirable { lifespan: lifespan.as_millis() as i64, max_idle: -1 }, version: None };
        self.put_all_with_metadata(entries, m).await
    }

    /// `putAll` with the expiration and version in `metadata`.
    pub async fn put_all_with_metadata(&self, entries: &[(CacheObject, CacheObject)], metadata: Metadata) -> Result<(), CacheError> {
        self.put_map(entries, metadata, flags::IGNORE_RETURN_VALUES).await.map(|_| ())
    }

    /// `getAndPutAll(map)`: as [`Self::put_all`], returning the keys that had a value, with it.
    pub async fn get_and_put_all(&self, entries: &[(CacheObject, CacheObject)]) -> Result<Vec<(CacheObject, CacheObject)>, CacheError> {
        let mut previous = self.put_map(entries, Metadata::DEFAULT, 0).await?;
        previous.retain(|(_, value)| !value.is_null());
        Ok(previous)
    }

    async fn put_map(&self, entries: &[(CacheObject, CacheObject)], metadata: Metadata, extra: i64) -> Result<Vec<(CacheObject, CacheObject)>, CacheError> {
        if entries.is_empty() {
            return Ok(Vec::new());
        }
        let mut seen = std::collections::HashSet::with_capacity(entries.len());
        let mut last: Vec<(CacheObject, CacheObject)> = entries.iter().rev().filter(|(key, _)| seen.insert(key_bytes(key))).cloned().collect();
        last.reverse();
        self.engine
            .execute_put_map(PutMap {
                entries: last,
                metadata: Some(metadata),
                forwarded: false,
                flags: self.flags | extra,
                invocation_id: self.id(),
                topology_id: -1,
                internal_metadata: Vec::new(),
            })
            .await
    }

    /// `putIfAbsent`: the existing value, or `None` when the value was stored.
    pub async fn put_if_absent(&self, key: &CacheObject, value: &CacheObject) -> Result<Option<CacheObject>, CacheError> {
        self.put_if_absent_with_metadata(key, value, Metadata::DEFAULT).await
    }

    /// `putIfAbsent(key, value, lifespan, unit, maxIdle, unit)`: [`Self::put_if_absent`] with the expiration in
    /// `metadata`.
    pub async fn put_if_absent_with_metadata(&self, key: &CacheObject, value: &CacheObject, metadata: Metadata) -> Result<Option<CacheObject>, CacheError> {
        let o = self
            .run(WriteCommand::Put(PutKeyValue { internal_metadata: None,
                key: key.clone(),
                value: value.clone(),
                segment: self.engine.segment_of(key)?,
                metadata: Some(metadata),
                value_matcher: ValueMatcher::MatchExpected,
                invocation_id: self.id(),
                flags: self.flags,
                put_if_absent: true,
                return_entry: false,
                topology_id: -1,
            }))
            .await?;
        Ok(if o.value.is_null() { None } else { Some(o.value) })
    }

    /// `compute(key, function)`: the new value (`None` when the function removed or never created it).
    pub async fn compute(&self, key: &CacheObject, function: UserValue) -> Result<Option<CacheObject>, CacheError> {
        self.compute_command(key, function, false, Metadata::DEFAULT).await
    }

    /// `computeIfPresent(key, function)`: [`Self::compute`] of a key that has a value; `None` otherwise.
    pub async fn compute_if_present(&self, key: &CacheObject, function: UserValue) -> Result<Option<CacheObject>, CacheError> {
        self.compute_command(key, function, true, Metadata::DEFAULT).await
    }

    /// `computeIfPresent(key, function, lifespan, unit, maxIdle, unit)`: the value the function returns, the one it
    /// was given included, is stored with the expiration in `metadata`.
    pub async fn compute_if_present_with_metadata(&self, key: &CacheObject, function: UserValue, metadata: Metadata) -> Result<Option<CacheObject>, CacheError> {
        self.compute_command(key, function, true, metadata).await
    }

    async fn compute_command(&self, key: &CacheObject, function: UserValue, compute_if_present: bool, metadata: Metadata) -> Result<Option<CacheObject>, CacheError> {
        let o = self
            .run(WriteCommand::Compute(Compute { internal_metadata: None,
                key: key.clone(),
                compute_if_present,
                function: BiFunctionMapper::for_default_cache(function),
                segment: self.engine.segment_of(key)?,
                metadata: Some(metadata),
                invocation_id: self.id(),
                flags: self.flags,
                topology_id: -1,
            }))
            .await?;
        Ok(if o.value.is_null() { None } else { Some(o.value) })
    }

    /// `replace(key, value)`: the previous value, `None` (and nothing stored) when the key was absent.
    pub async fn replace(&self, key: &CacheObject, value: &CacheObject) -> Result<Option<CacheObject>, CacheError> {
        let o = self.replace_command(key, CacheObject::Null, value, ValueMatcher::MatchNonNull).await?;
        Ok(self.visible(o.value))
    }

    /// `replace(key, oldValue, newValue)`.
    pub async fn replace_if(&self, key: &CacheObject, old: &CacheObject, new: &CacheObject) -> Result<bool, CacheError> {
        let o = self.replace_command(key, old.clone(), new, ValueMatcher::MatchExpected).await?;
        Ok(o.successful && o.value == CacheObject::Primitive(PrimitiveValue::BooleanObj(true)))
    }

    async fn replace_command(&self, key: &CacheObject, old: CacheObject, new: &CacheObject, matcher: ValueMatcher) -> Result<Outcome, CacheError> {
        self.run(WriteCommand::Replace(Replace { internal_metadata: None,
            key: key.clone(),
            old_value: old,
            new_value: new.clone(),
            return_entry: false,
            segment: self.engine.segment_of(key)?,
            metadata: Some(Metadata::DEFAULT),
            value_matcher: matcher,
            flags: self.flags,
            invocation_id: self.id(),
            topology_id: -1,
        }))
        .await
    }

    /// `remove(key)`: the removed value.
    pub async fn remove(&self, key: &CacheObject) -> Result<Option<CacheObject>, CacheError> {
        let o = self.remove_command(key, CacheObject::Null, ValueMatcher::MatchAlways).await?;
        Ok(self.visible(o.value))
    }

    /// `remove(key, value)`.
    pub async fn remove_if(&self, key: &CacheObject, value: &CacheObject) -> Result<bool, CacheError> {
        let o = self.remove_command(key, value.clone(), ValueMatcher::MatchExpected).await?;
        Ok(o.successful && o.value == CacheObject::Primitive(PrimitiveValue::BooleanObj(true)))
    }

    async fn remove_command(&self, key: &CacheObject, value: CacheObject, matcher: ValueMatcher) -> Result<Outcome, CacheError> {
        self.run(WriteCommand::Remove(Remove { internal_metadata: None,
            key: key.clone(),
            value,
            return_entry: false,
            segment: self.engine.segment_of(key)?,
            metadata: None,
            flags: self.flags,
            value_matcher: matcher,
            invocation_id: self.id(),
            topology_id: -1,
        }))
        .await
    }

    /// `evict(key)`: node-local, not replicated (see [`CacheEngine::evict`]).
    pub fn evict(&self, key: &CacheObject) -> bool {
        self.engine.evict(key)
    }

    /// `clear()`: removes every entry, on every node.
    pub async fn clear(&self) -> Result<(), CacheError> {
        self.run(WriteCommand::Clear(Clear { flags: self.flags, topology_id: -1 })).await.map(|_| ())
    }

    /// `get(key)`.
    pub async fn get(&self, key: &CacheObject) -> Result<Option<CacheObject>, CacheError> {
        self.engine.get_with_flags(key, self.flags).await
    }

    /// `containsKey(key)`.
    pub async fn contains_key(&self, key: &CacheObject) -> Result<bool, CacheError> {
        Ok(self.get(key).await?.is_some())
    }

    /// `size()` of this node's entries. In a replicated cache that is the cache's size; in a distributed one it is the
    /// size of this node's share (Java's `size()` asks every node, which is not ported).
    pub fn size(&self) -> usize {
        self.engine.size()
    }

    /// Whether the cache holds no entry on this node.
    pub fn is_empty(&self) -> bool {
        self.size() == 0
    }

    /// The keys on this node.
    pub fn keys(&self) -> Vec<CacheObject> {
        self.engine.keys()
    }

    /// The entries on this node.
    pub fn entries(&self) -> Vec<(CacheObject, CacheObject)> {
        self.engine.entries()
    }
}
