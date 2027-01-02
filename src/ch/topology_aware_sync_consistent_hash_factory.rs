//! `TopologyAwareSyncConsistentHashFactory` (core 15.0.19.Final,
//! `distribution/ch/impl/TopologyAwareSyncConsistentHashFactory.java`): `SyncConsistentHashFactory` whose
//! backup owners go to other sites, then racks, then machines. Every member must be topology aware (an
//! `ExtendedUUID` address); Infinispan picks this factory only when the transport has a site, rack or
//! machine set.

use super::address::{Address, CapacityFactors};
use super::default_consistent_hash::DefaultConsistentHash;
use super::sync_consistent_hash_factory::{self as sync, Builder};
use super::topology_info::Placement;

/// `create`.
pub fn create(
    num_owners: i32,
    num_segments: i32,
    members: &[Address],
    capacity_factors: Option<&CapacityFactors>,
) -> Result<DefaultConsistentHash, String> {
    sync::check_capacity_factors(members, capacity_factors)?;
    let mut builder = Builder::new(num_owners, num_segments, members, capacity_factors);
    let placement = Placement::new(
        num_segments as usize,
        builder.actual_num_owners(),
        members,
        builder.sorted_members(),
        capacity_factors,
    )?;
    builder.set_placement(placement);
    Ok(builder.build(num_owners, members, capacity_factors))
}

/// `updateMembers`, inherited; a segment left without owners takes them from [`create`].
pub fn update_members(
    base: &DefaultConsistentHash,
    new_members: &[Address],
    actual_capacity_factors: Option<&CapacityFactors>,
) -> Result<DefaultConsistentHash, String> {
    sync::update_members_with(create, base, new_members, actual_capacity_factors)
}

/// `rebalance`, inherited.
pub fn rebalance(base: &DefaultConsistentHash) -> Result<DefaultConsistentHash, String> {
    sync::rebalance_with(create, base)
}

/// `union`, inherited.
pub fn union(a: &DefaultConsistentHash, b: &DefaultConsistentHash) -> Result<DefaultConsistentHash, String> {
    a.union(b)
}
