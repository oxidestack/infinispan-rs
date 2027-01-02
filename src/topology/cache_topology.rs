//! Port of `CacheTopology` and its `Phase` (core 15.0.19.Final, `topology/CacheTopology.java`),
//! plus the `ConsistentHash` it carries and the factory kinds that build it.

use super::messages::ConsistentHashFactoryKind;
use super::wire::{ID_NULL, ObjectInput, ObjectOutput, Reusable, require_members};
use crate::ch::address::{Address, CapacityFactors};
use crate::ch::default_consistent_hash::DefaultConsistentHash;
use crate::ch::replicated_consistent_hash::ReplicatedConsistentHash;
use crate::ch::{
    default_consistent_hash_factory as distributed, replicated_consistent_hash_factory as replicated,
    sync_consistent_hash_factory as sync, sync_replicated_consistent_hash_factory as sync_replicated,
    topology_aware_sync_consistent_hash_factory as topology_aware,
};
use crate::marshall::error::{Error, Result};
use crate::marshall::marshall_util::{marshall_enum_ordinal, unmarshall_enum_ordinal};

/// The externalizer id of `CacheTopology`.
pub const ID_CACHE_TOPOLOGY: u8 = 37;
/// The id of a cache's first topology.
pub const INITIAL_TOPOLOGY_ID: i32 = 1;
/// The id of a cache's first rebalance.
pub const INITIAL_REBALANCE_ID: i32 = 1;

/// `CacheTopology.Phase` (`:249-290`); the discriminant is the wire ordinal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Phase {
    /// `NO_REBALANCE`: no rebalance is in progress; reads and writes go to the current owners.
    NoRebalance = 0,
    /// `CONFLICT_RESOLUTION`: conflicts between partitions are being resolved.
    ConflictResolution = 1,
    /// `READ_OLD_WRITE_ALL`: state is transferred; reads go to the old owners, writes to old and new.
    ReadOldWriteAll = 2,
    /// `READ_ALL_WRITE_ALL`: reads and writes go to old and new owners.
    ReadAllWriteAll = 3,
    /// `READ_NEW_WRITE_ALL`: reads go to the new owners, writes to old and new.
    ReadNewWriteAll = 4,
}

impl Phase {
    /// `Phase.isRebalance`.
    pub fn is_rebalance(self) -> bool {
        self == Phase::ReadOldWriteAll
    }

    /// `Phase.valueOf(int)`.
    pub fn from_ordinal(o: u8) -> Result<Phase> {
        Ok(match o {
            0 => Phase::NoRebalance,
            1 => Phase::ConflictResolution,
            2 => Phase::ReadOldWriteAll,
            3 => Phase::ReadAllWriteAll,
            4 => Phase::ReadNewWriteAll,
            other => return Err(Error::Malformed(format!("Unknown enum. ordinal {other}"))),
        })
    }

    /// `Enum.name()`, as used in `CacheTopology.toString`.
    pub fn name(self) -> &'static str {
        match self {
            Phase::NoRebalance => "NO_REBALANCE",
            Phase::ConflictResolution => "CONFLICT_RESOLUTION",
            Phase::ReadOldWriteAll => "READ_OLD_WRITE_ALL",
            Phase::ReadAllWriteAll => "READ_ALL_WRITE_ALL",
            Phase::ReadNewWriteAll => "READ_NEW_WRITE_ALL",
        }
    }
}

/// The consistent hash of a cache.
#[derive(Debug, Clone, PartialEq)]
pub enum ConsistentHash {
    /// A replicated cache's consistent hash.
    Replicated(ReplicatedConsistentHash),
    /// A distributed cache's consistent hash.
    Distributed(DefaultConsistentHash),
}

impl ConsistentHash {
    /// The members the hash assigns segments to.
    pub fn members(&self) -> &[Address] {
        match self {
            ConsistentHash::Replicated(c) => c.members(),
            ConsistentHash::Distributed(c) => c.members(),
        }
    }

    /// The number of segments.
    pub fn num_segments(&self) -> usize {
        match self {
            ConsistentHash::Replicated(c) => c.num_segments(),
            ConsistentHash::Distributed(c) => c.num_segments(),
        }
    }

    /// `locateOwnersForSegment`: the owners, primary first.
    pub fn locate_owners_for_segment(&self, segment: usize) -> Vec<Address> {
        match self {
            ConsistentHash::Replicated(c) => c.locate_owners_for_segment(segment),
            ConsistentHash::Distributed(c) => c.locate_owners_for_segment(segment).to_vec(),
        }
    }

    /// `locatePrimaryOwnerForSegment`.
    pub fn locate_primary_owner_for_segment(&self, segment: usize) -> &Address {
        match self {
            ConsistentHash::Replicated(c) => c.locate_primary_owner_for_segment(segment),
            ConsistentHash::Distributed(c) => c.locate_primary_owner_for_segment(segment),
        }
    }

    /// Whether `node` is one of the owners of `segment`.
    pub fn is_segment_owner(&self, node: &Address, segment: usize) -> bool {
        match self {
            ConsistentHash::Replicated(c) => c.locate_owners_for_segment(segment).contains(node),
            ConsistentHash::Distributed(c) => c.is_segment_local_to_node(node, segment),
        }
    }

    /// `getSegmentsForOwner`, ascending.
    pub fn segments_for_owner(&self, owner: &Address) -> Vec<usize> {
        match self {
            ConsistentHash::Replicated(c) => c.segments_for_owner(owner),
            ConsistentHash::Distributed(c) => c.segments_for_owner(owner),
        }
    }

    /// The replicated consistent hash inside, `None` for a distributed cache's.
    pub fn as_replicated(&self) -> Option<&ReplicatedConsistentHash> {
        match self {
            ConsistentHash::Replicated(c) => Some(c),
            ConsistentHash::Distributed(_) => None,
        }
    }
}

/// `CacheTopology` (`topology/CacheTopology.java`): a cache's consistent hashes and the phase of its rebalance, numbered by a topology id.
#[derive(Debug, Clone)]
pub struct CacheTopology {
    /// The topology id, incremented by every new topology.
    pub topology_id: i32,
    /// The rebalance id, incremented by every rebalance.
    pub rebalance_id: i32,
    /// Whether the topology was restored from persistent state.
    pub restored_from_state: bool,
    /// The consistent hash reads and writes use when no rebalance is in progress.
    pub current_ch: Option<ConsistentHash>,
    /// The consistent hash a rebalance moves to.
    pub pending_ch: Option<ConsistentHash>,
    /// The union of the current and pending hashes, during a rebalance.
    pub union_ch: Option<ConsistentHash>,
    /// The rebalance phase.
    pub phase: Phase,
    /// The members that have the cache running.
    pub actual_members: Vec<Address>,
    /// The persistent UUID of each actual member (`null` when absent).
    pub persistent_uuids: Option<Vec<Address>>,
}

impl CacheTopology {
    /// The widest constructor (`:62-76`), with its two precondition checks.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        topology_id: i32,
        rebalance_id: i32,
        restored_topology: bool,
        current_ch: Option<ConsistentHash>,
        pending_ch: Option<ConsistentHash>,
        union_ch: Option<ConsistentHash>,
        phase: Phase,
        actual_members: Vec<Address>,
        persistent_uuids: Option<Vec<Address>>,
    ) -> std::result::Result<Self, String> {
        if let (Some(p), Some(c)) = (&pending_ch, &current_ch)
            && !c.members().iter().all(|m| p.members().contains(m))
        {
            return Err("A cache topology's pending consistent hash must contain all the current consistent hash's members".into());
        }
        if let Some(u) = &persistent_uuids
            && u.len() != actual_members.len()
        {
            return Err("There must be one persistent UUID for each actual member".into());
        }
        Ok(Self {
            topology_id,
            rebalance_id,
            restored_from_state: restored_topology,
            current_ch,
            pending_ch,
            union_ch,
            phase,
            actual_members,
            persistent_uuids,
        })
    }

    /// `getMembers()` (`:112-119`): the pending CH's members, else the current CH's.
    pub fn members(&self) -> &[Address] {
        match (&self.pending_ch, &self.current_ch) {
            (Some(p), _) => p.members(),
            (None, Some(c)) => c.members(),
            _ => &[],
        }
    }

    /// `getReadConsistentHash()` (`:136-161`).
    pub fn read_consistent_hash(&self) -> Option<&ConsistentHash> {
        match self.phase {
            Phase::ConflictResolution | Phase::NoRebalance | Phase::ReadOldWriteAll => self.current_ch.as_ref(),
            Phase::ReadNewWriteAll => self.pending_ch.as_ref(),
            Phase::ReadAllWriteAll => self.union_ch.as_ref(),
        }
    }

    /// `getWriteConsistentHash()` (`:166-186`).
    pub fn write_consistent_hash(&self) -> Option<&ConsistentHash> {
        match self.phase {
            Phase::ConflictResolution | Phase::NoRebalance => self.current_ch.as_ref(),
            Phase::ReadOldWriteAll | Phase::ReadAllWriteAll | Phase::ReadNewWriteAll => self.union_ch.as_ref(),
        }
    }
}

impl PartialEq for CacheTopology {
    /// `equals` (`:188-207`): persistent UUIDs and `restoredFromState` do not take part.
    fn eq(&self, o: &Self) -> bool {
        self.topology_id == o.topology_id
            && self.rebalance_id == o.rebalance_id
            && self.phase == o.phase
            && self.current_ch == o.current_ch
            && self.pending_ch == o.pending_ch
            && self.union_ch == o.union_ch
            && self.actual_members == o.actual_members
    }
}

impl ObjectOutput {
    /// `writeObject(ConsistentHash)` or `null`.
    pub fn write_consistent_hash(&mut self, ch: Option<&ConsistentHash>) {
        match ch {
            None => self.write_null(),
            Some(ConsistentHash::Replicated(c)) => self.write_replicated_consistent_hash(c),
            Some(ConsistentHash::Distributed(c)) => self.write_default_consistent_hash(c),
        }
    }

    /// `writeObject(CacheTopology)` or `null`: `CacheTopology.Externalizer` (`:210-230`).
    pub fn write_cache_topology(&mut self, t: Option<&CacheTopology>) {
        let Some(t) = t else {
            return self.write_null();
        };
        self.write_internal_header(ID_CACHE_TOPOLOGY);
        let t2 = t.clone();
        self.write_reusable(Reusable::Topology(Box::new(t.clone())), true, move |o| {
            o.w.write_int(t2.topology_id);
            o.w.write_int(t2.rebalance_id);
            o.w.write_boolean(t2.restored_from_state);
            o.write_consistent_hash(t2.current_ch.as_ref());
            o.write_consistent_hash(t2.pending_ch.as_ref());
            o.write_consistent_hash(t2.union_ch.as_ref());
            o.write_address_list(&t2.actual_members);
            match &t2.persistent_uuids {
                None => o.write_null(),
                Some(u) => o.write_address_list(u),
            }
            marshall_enum_ordinal(&mut o.w, Some(t2.phase as u8));
        });
    }
}

impl ObjectInput<'_> {
    /// `readObject()` for a nullable `ConsistentHash`.
    pub fn read_consistent_hash(&mut self) -> Result<Option<ConsistentHash>> {
        let mut peek = self.r;
        let tag = peek.read_unsigned_byte()?;
        if tag == ID_NULL {
            self.r.read_unsigned_byte()?;
            return Ok(None);
        }
        let id = peek.read_unsigned_byte()?;
        match id {
            super::wire::ID_REPLICATED_CONSISTENT_HASH => {
                Ok(Some(ConsistentHash::Replicated(self.read_replicated_consistent_hash()?)))
            }
            super::wire::ID_DEFAULT_CONSISTENT_HASH => {
                Ok(Some(ConsistentHash::Distributed(self.read_default_consistent_hash()?)))
            }
            other => Err(Error::UnknownTag { what: "consistent hash externalizer id", value: other as i64 }),
        }
    }

    /// `readObject()` for a nullable `CacheTopology`.
    pub fn read_cache_topology(&mut self) -> Result<Option<CacheTopology>> {
        let tag = {
            let mut peek = self.r;
            peek.read_unsigned_byte()?
        };
        if tag == ID_NULL {
            self.r.read_unsigned_byte()?;
            return Ok(None);
        }
        self.expect_internal(ID_CACHE_TOPOLOGY, "CacheTopology header")?;
        match self.read_reusable(true, |o| {
            let topology_id = o.r.read_int()?;
            let rebalance_id = o.r.read_int()?;
            let restored = o.r.read_boolean()?;
            let current = o.read_consistent_hash()?;
            let pending = o.read_consistent_hash()?;
            let union = o.read_consistent_hash()?;
            let actual_members = o.read_address_list()?;
            require_members(&actual_members)?;
            let persistent = o.read_nullable_address_list()?;
            let phase = Phase::from_ordinal(
                unmarshall_enum_ordinal(&mut o.r)?.ok_or_else(|| Error::Malformed("null phase".into()))?,
            )?;
            let t = CacheTopology::new(topology_id, rebalance_id, restored, current, pending, union, phase, actual_members, persistent)
                .map_err(Error::Malformed)?;
            Ok(Reusable::Topology(Box::new(t)))
        })? {
            Reusable::Topology(t) => Ok(Some(*t)),
            _ => Err(Error::Malformed("back-reference is not a CacheTopology".into())),
        }
    }
}

/// `ConsistentHashFactory` operations. A factory takes only the hashes it builds; another kind is the
/// `ClassCastException` Java raises, as an error.
impl ConsistentHashFactoryKind {
    fn mismatch(self) -> String {
        format!("ConsistentHashFactory {self:?} was given the hash of another kind of cache")
    }

    /// `create`.
    pub fn create(
        self,
        num_owners: i32,
        num_segments: i32,
        members: &[Address],
        capacity_factors: Option<&CapacityFactors>,
    ) -> std::result::Result<ConsistentHash, String> {
        use ConsistentHash::{Distributed, Replicated as Repl};
        match self {
            Self::SyncReplicated => sync_replicated::create(num_owners, num_segments, members, capacity_factors).map(Repl),
            Self::Replicated => replicated::create(num_owners, num_segments, members, capacity_factors).map(Repl),
            Self::Sync => sync::create(num_owners, num_segments, members, capacity_factors).map(Distributed),
            Self::TopologyAwareSync => {
                topology_aware::create(num_owners, num_segments, members, capacity_factors).map(Distributed)
            }
            Self::Default => distributed::create(num_owners, num_segments, members, capacity_factors).map(Distributed),
        }
    }

    /// `updateMembers`.
    pub fn update_members(
        self,
        base: &ConsistentHash,
        new_members: &[Address],
        capacity_factors: Option<&CapacityFactors>,
    ) -> std::result::Result<ConsistentHash, String> {
        use ConsistentHash::{Distributed, Replicated as Repl};
        match (self, base) {
            (Self::SyncReplicated, Repl(b)) => sync_replicated::update_members(b, new_members, capacity_factors).map(Repl),
            (Self::Replicated, Repl(b)) => replicated::update_members(b, new_members, capacity_factors).map(Repl),
            (Self::Sync, Distributed(b)) => sync::update_members(b, new_members, capacity_factors).map(Distributed),
            (Self::TopologyAwareSync, Distributed(b)) => {
                topology_aware::update_members(b, new_members, capacity_factors).map(Distributed)
            }
            (Self::Default, Distributed(b)) => distributed::update_members(b, new_members, capacity_factors).map(Distributed),
            _ => Err(self.mismatch()),
        }
    }

    /// `rebalance`.
    pub fn rebalance(self, base: &ConsistentHash) -> std::result::Result<ConsistentHash, String> {
        use ConsistentHash::{Distributed, Replicated as Repl};
        match (self, base) {
            (Self::SyncReplicated, Repl(b)) => sync_replicated::rebalance(b).map(Repl),
            (Self::Replicated, Repl(b)) => replicated::rebalance(b).map(Repl),
            (Self::Sync, Distributed(b)) => sync::rebalance(b).map(Distributed),
            (Self::TopologyAwareSync, Distributed(b)) => topology_aware::rebalance(b).map(Distributed),
            (Self::Default, Distributed(b)) => distributed::rebalance(b).map(Distributed),
            _ => Err(self.mismatch()),
        }
    }

    /// `union`.
    pub fn union(self, a: &ConsistentHash, b: &ConsistentHash) -> std::result::Result<ConsistentHash, String> {
        use ConsistentHash::{Distributed, Replicated as Repl};
        match (self, a, b) {
            (Self::SyncReplicated | Self::Replicated, Repl(a), Repl(b)) => a.union(b).map(Repl),
            (Self::Sync | Self::TopologyAwareSync | Self::Default, Distributed(a), Distributed(b)) => {
                a.union(b).map(Distributed)
            }
            _ => Err(self.mismatch()),
        }
    }
}
