//! Which segment a key is in: `KeyPartitioner`, and groups (`distribution/group/`,
//! core 15.0.19.Final).
//!
//! Infinispan hashes a key as the Java object it holds: `MurmurHash3.hash(Object)` hashes strings,
//! `byte[]` and `long[]` by content and everything else by its `hashCode()`. A Rust key states which of
//! these Java would do through [`JavaKey`].

use std::borrow::Cow;
use std::sync::Arc;

use super::hash_function_partitioner::HashFunctionPartitioner;
use super::java_util::{boolean_hash_code, long_hash_code};
use super::murmur_hash3::{HashKey, hash_bytes, hash_int, hash_longs, hash_object, hash_str};
use crate::marshall::schema::JavaHashCode;
use crate::protostream::types::Uuid;

/// A key as Java hashes it, and the group it belongs to.
///
/// For a Java key that is not one of the types implemented here, return [`hash_int`] of the Java class's
/// `hashCode()` from [`murmur_hash`](JavaKey::murmur_hash), or use [`HashKey::JavaHashCode`].
pub trait JavaKey {
    /// `MurmurHash3.hash(key)`.
    fn murmur_hash(&self) -> i32;

    /// What the key's `@Group` method returns; `None` without one.
    fn group(&self) -> Option<Cow<'_, str>> {
        None
    }
}

impl JavaKey for str {
    fn murmur_hash(&self) -> i32 {
        hash_str(self)
    }
}

impl JavaKey for String {
    fn murmur_hash(&self) -> i32 {
        hash_str(self)
    }
}

impl JavaKey for [u8] {
    fn murmur_hash(&self) -> i32 {
        hash_bytes(self)
    }
}

/// `long[]`; Java throws on an empty one.
impl JavaKey for [i64] {
    fn murmur_hash(&self) -> i32 {
        hash_longs(self)
    }
}

/// `java.lang.Integer`.
impl JavaKey for i32 {
    fn murmur_hash(&self) -> i32 {
        hash_int(*self)
    }
}

/// `java.lang.Long`.
impl JavaKey for i64 {
    fn murmur_hash(&self) -> i32 {
        hash_int(long_hash_code(*self))
    }
}

/// `java.lang.Boolean`.
impl JavaKey for bool {
    fn murmur_hash(&self) -> i32 {
        hash_int(boolean_hash_code(*self))
    }
}

/// `java.util.UUID`.
impl JavaKey for Uuid {
    fn murmur_hash(&self) -> i32 {
        hash_int(self.java_hash_code())
    }
}

impl JavaKey for HashKey {
    fn murmur_hash(&self) -> i32 {
        hash_object(self)
    }
}

/// `KeyPartitioner`.
pub trait KeyPartitioner<K: ?Sized> {
    /// The segment of `key`.
    fn segment(&self, key: &K) -> i32;
}

impl<K: JavaKey + ?Sized> KeyPartitioner<K> for HashFunctionPartitioner {
    fn segment(&self, key: &K) -> i32 {
        self.segment_for_hash(key.murmur_hash())
    }
}

/// `Grouper<T>`: an application's say on the group of keys of one type. Each grouper receives the
/// group computed so far (`@Group`'s result, then the earlier groupers') and returns the group.
pub trait Grouper<K: ?Sized>: Send + Sync {
    /// `computeGroup`.
    fn compute_group<'a>(&self, key: &'a K, group: Option<Cow<'a, str>>) -> Option<Cow<'a, str>>;
}

/// `GroupManagerImpl.getGroup` for keys of type `K`, with the groupers in their configured order.
pub struct GroupManager<K: ?Sized> {
    groupers: Vec<Arc<dyn Grouper<K>>>,
}

impl<K: JavaKey + ?Sized> GroupManager<K> {
    /// A manager with `groupers`, applied in order.
    pub fn new(groupers: Vec<Arc<dyn Grouper<K>>>) -> Self {
        Self { groupers }
    }

    /// The group of `key`, or `None` for an ungrouped key.
    pub fn group<'a>(&self, key: &'a K) -> Option<Cow<'a, str>> {
        self.groupers.iter().fold(key.group(), |group, g| g.compute_group(key, group))
    }
}

/// `GroupingPartitioner`: a grouped key is in its group's segment.
pub struct GroupingPartitioner<K: ?Sized> {
    partitioner: HashFunctionPartitioner,
    groups: GroupManager<K>,
}

impl<K: JavaKey + ?Sized> GroupingPartitioner<K> {
    /// `partitioner` over the groups of `groups`.
    pub fn new(partitioner: HashFunctionPartitioner, groups: GroupManager<K>) -> Self {
        Self { partitioner, groups }
    }

    /// The partitioner groups are hashed with (`unwrap`): a group's own segment.
    pub fn unwrap(&self) -> &HashFunctionPartitioner {
        &self.partitioner
    }

    /// The group manager.
    pub fn groups(&self) -> &GroupManager<K> {
        &self.groups
    }
}

impl<K: JavaKey + ?Sized> KeyPartitioner<K> for GroupingPartitioner<K> {
    fn segment(&self, key: &K) -> i32 {
        match self.groups.group(key) {
            Some(group) => self.partitioner.segment(&*group),
            None => self.partitioner.segment(key),
        }
    }
}
