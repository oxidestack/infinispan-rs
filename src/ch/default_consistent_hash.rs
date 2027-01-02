//! `DefaultConsistentHash` (core 15.0.19.Final, `distribution/ch/impl/DefaultConsistentHash.java` and
//! `AbstractConsistentHash.java`): each segment's owners, immutable. Its externalizer is in
//! [`super::externalizer`]. Persistence (`toScopedState`, `fromPersistentState`, `remapAddresses`) is not ported:
//! only a node that keeps persistent global state calls it, and this port keeps none.
//!
//! The routing table is one buffer of member indices and one of per-segment offsets, not a list of
//! addresses per segment: an address is stored once, and the wire form writes these indices.

use super::address::{Address, CapacityFactors};
use super::java_util::HashMapInit;

/// `DefaultConsistentHash`: each segment's owners, the first of them primary.
#[derive(Debug, Clone)]
pub struct DefaultConsistentHash {
    num_owners: i32,
    members: Box<[Address]>,
    /// `float[]` aligned with `members` (`AbstractConsistentHash.capacityFactors`), or `None`.
    capacity_factors: Option<Box<[f32]>>,
    /// Segment `s` owns `owners[offsets[s]..offsets[s + 1]]`; `offsets.len() == num_segments + 1`.
    offsets: Box<[u32]>,
    owners: Box<[u32]>,
}

/// The owners of one segment, primary first.
#[derive(Debug, Clone, Copy)]
pub struct Owners<'a> {
    members: &'a [Address],
    indices: &'a [u32],
}

impl<'a> Owners<'a> {
    /// The number of owners.
    pub fn len(&self) -> usize {
        self.indices.len()
    }

    /// Whether there is no owner (never the case in a constructed hash).
    pub fn is_empty(&self) -> bool {
        self.indices.is_empty()
    }

    /// The owner at `position`; position 0 is the primary.
    pub fn get(&self, position: usize) -> Option<&'a Address> {
        self.indices.get(position).map(|&i| &self.members[i as usize])
    }

    /// The owners in order.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = &'a Address> + use<'a> {
        let members = self.members;
        self.indices.iter().map(move |&i| &members[i as usize])
    }

    /// Whether `node` is one of the owners.
    pub fn contains(&self, node: &Address) -> bool {
        self.iter().any(|o| o == node)
    }

    /// The owners as indices into [`DefaultConsistentHash::members`].
    pub fn indices(&self) -> &'a [u32] {
        self.indices
    }

    /// The owners, copied.
    pub fn to_vec(&self) -> Vec<Address> {
        self.iter().cloned().collect()
    }
}

impl DefaultConsistentHash {
    /// The public constructor (`:49-62`). Panics with Java's `IllegalArgumentException` text, and if an
    /// owner is not one of `members`.
    pub fn new(
        num_owners: i32,
        num_segments: i32,
        members: &[Address],
        capacity_factors: Option<&CapacityFactors>,
        segment_owners: Vec<Vec<Address>>,
    ) -> Self {
        let indices = segment_owners[..num_segments.max(0) as usize].iter().map(|owners| {
            owners.iter().map(|o| members.iter().position(|m| m == o).expect("segment owner is a member") as u32)
        });
        let cf = capacity_factors
            .map(|m| members.iter().map(|a| m.get(a).expect("capacity factor for member")).collect());
        Self::from_indices(num_owners, members.into(), cf, indices)
    }

    /// Builds from per-segment owner indices into `members`.
    pub(crate) fn from_indices<O: IntoIterator<Item = u32>>(
        num_owners: i32,
        members: Box<[Address]>,
        capacity_factors: Option<Box<[f32]>>,
        segment_owners: impl ExactSizeIterator<Item = O>,
    ) -> Self {
        let num_segments = segment_owners.len();
        assert!(num_segments >= 1, "The number of segments must be strictly positive");
        assert!(num_owners >= 1, "The number of owners must be strictly positive");
        let mut offsets = Vec::with_capacity(num_segments + 1);
        // a hint: the two numbers of a hash off the wire do not say how many owners follow
        let per_segment = (num_owners as usize).min(members.len()).min(4);
        let mut owners = Vec::with_capacity(num_segments * per_segment);
        offsets.push(0);
        for segment in segment_owners {
            let before = owners.len();
            owners.extend(segment);
            assert!(owners.len() > before, "Segment owner list cannot be null or empty");
            offsets.push(owners.len() as u32);
        }
        Self { num_owners, members, capacity_factors, offsets: offsets.into(), owners: owners.into() }
    }

    /// The number of segments.
    pub fn num_segments(&self) -> usize {
        self.offsets.len() - 1
    }

    /// How many owners each segment should have.
    pub fn num_owners(&self) -> i32 {
        self.num_owners
    }

    /// The members.
    pub fn members(&self) -> &[Address] {
        &self.members
    }

    fn owner_indices(&self, segment: usize) -> &[u32] {
        &self.owners[self.offsets[segment] as usize..self.offsets[segment + 1] as usize]
    }

    /// The owners of `segment`, primary first.
    pub fn locate_owners_for_segment(&self, segment: usize) -> Owners<'_> {
        Owners { members: &self.members, indices: self.owner_indices(segment) }
    }

    /// The primary owner of `segment`.
    pub fn locate_primary_owner_for_segment(&self, segment: usize) -> &Address {
        &self.members[self.owners[self.offsets[segment] as usize] as usize]
    }

    fn member_index(&self, node: &Address) -> Option<u32> {
        self.members.iter().position(|m| m == node).map(|i| i as u32)
    }

    /// `isSegmentLocalToNode`.
    pub fn is_segment_local_to_node(&self, node: &Address, segment: usize) -> bool {
        self.locate_owners_for_segment(segment).contains(node)
    }

    /// `getSegmentsForOwner` (`:93-108`), ascending; empty for a non-member.
    pub fn segments_for_owner(&self, owner: &Address) -> Vec<usize> {
        let Some(i) = self.member_index(owner) else { return Vec::new() };
        (0..self.num_segments()).filter(|&s| self.owner_indices(s).contains(&i)).collect()
    }

    /// `getPrimarySegmentsForOwner` (`:110-125`), ascending; empty for a non-member.
    pub fn primary_segments_for_owner(&self, owner: &Address) -> Vec<usize> {
        let Some(i) = self.member_index(owner) else { return Vec::new() };
        (0..self.num_segments()).filter(|&s| self.owner_indices(s)[0] == i).collect()
    }

    /// `capacityFactors`: aligned with [`Self::members`].
    pub fn capacity_factor_array(&self) -> Option<&[f32]> {
        self.capacity_factors.as_deref()
    }

    /// `getCapacityFactors()`: a fresh `HashMap` built in member order (`AbstractConsistentHash.java:128`).
    pub fn capacity_factors(&self) -> Option<CapacityFactors> {
        self.capacity_factors.as_ref().map(|cf| {
            let entries = self.members.iter().cloned().zip(cf.iter().copied()).collect();
            CapacityFactors::java_hash_map(entries, HashMapInit::Capacity(self.members.len() as i32))
        })
    }

    /// `union` (`:217-241`): this hash's owners first in every segment, then the other's that are new;
    /// members likewise.
    pub fn union(&self, other: &DefaultConsistentHash) -> Result<DefaultConsistentHash, String> {
        if self.num_segments() != other.num_segments() {
            return Err("The consistent hash objects must have the same number of segments".into());
        }
        if self.num_owners != other.num_owners {
            return Err("The consistent hash objects must have the same number of owners".into());
        }
        let mut members = self.members.to_vec();
        // other's member index -> index in the union
        let map: Vec<u32> = other
            .members
            .iter()
            .map(|m| match members.iter().position(|x| x == m) {
                Some(i) => i as u32,
                None => {
                    members.push(m.clone());
                    members.len() as u32 - 1
                }
            })
            .collect();
        // unionCapacityFactors (`AbstractConsistentHash.java:139-160`): the other hash's value wins.
        let capacity_factors = (self.capacity_factors.is_some() || other.capacity_factors.is_some()).then(|| {
            let mut cf = vec![1.0f32; members.len()];
            if let Some(mine) = &self.capacity_factors {
                cf[..mine.len()].copy_from_slice(mine);
            }
            for (j, &i) in map.iter().enumerate() {
                cf[i as usize] = other.capacity_factors.as_ref().map_or(1.0, |c| c[j]);
            }
            cf.into_boxed_slice()
        });
        let mut merged = Vec::new();
        let segments: Vec<Vec<u32>> = (0..self.num_segments())
            .map(|s| {
                merged.clear();
                merged.extend_from_slice(self.owner_indices(s));
                for &j in other.owner_indices(s) {
                    let i = map[j as usize];
                    if !merged.contains(&i) {
                        merged.push(i);
                    }
                }
                merged.clone()
            })
            .collect();
        Ok(Self::from_indices(self.num_owners, members.into(), capacity_factors, segments.into_iter()))
    }

    /// `getRoutingTableAsString`: per segment, the owners' member indices.
    pub fn routing_table_as_string(&self) -> String {
        use std::fmt::Write;
        let mut out = String::new();
        for s in 0..self.num_segments() {
            if s > 0 {
                out.push_str(", ");
            }
            let _ = write!(out, "{s}:");
            for i in self.owner_indices(s) {
                let _ = write!(out, " {i}");
            }
        }
        out
    }
}

impl PartialEq for DefaultConsistentHash {
    /// `DefaultConsistentHash.equals`: numOwners, members, per-segment owner lists (not capacity factors).
    fn eq(&self, o: &Self) -> bool {
        // Owners are compared as indices: equal member lists make equal indices equal owners.
        self.num_owners == o.num_owners
            && self.offsets == o.offsets
            && self.owners == o.owners
            && self.members == o.members
    }
}
