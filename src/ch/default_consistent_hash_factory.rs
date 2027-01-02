//! `DefaultConsistentHashFactory` and the part of `AbstractConsistentHashFactory` it uses (core
//! 15.0.19.Final, `distribution/ch/impl/`): owners balanced by capacity, moving as few segments as
//! possible from the hash before.

use super::address::{Address, CapacityFactors};
use super::default_consistent_hash::DefaultConsistentHash;
use super::ownership_statistics::OwnershipStatistics;

/// `checkCapacityFactors` (`AbstractConsistentHashFactory.java`). Factors whose sum is not finite pass, as in Java: this
/// placement ends on them, unlike `SyncConsistentHashFactory`'s. Not a number passes in Java and breaks a later member
/// change (`IndexOutOfBoundsException`): it is refused here.
fn check_capacity_factors(members: &[Address], capacity_factors: Option<&CapacityFactors>) -> Result<(), String> {
    if members.is_empty() {
        return Err("Can't construct a consistent hash without any members".into());
    }
    if let Some(cf) = capacity_factors {
        let mut total = 0f32;
        for node in members {
            match cf.get(node) {
                Some(f) if f >= 0.0 => total += f,
                _ => return Err(format!("Invalid capacity factor for node {node:?}")),
            }
        }
        if total == 0.0 {
            return Err("There must be at least one node with a non-zero capacity factor".into());
        }
    }
    Ok(())
}

/// `create`.
pub fn create(
    num_owners: i32,
    num_segments: i32,
    members: &[Address],
    capacity_factors: Option<&CapacityFactors>,
) -> Result<DefaultConsistentHash, String> {
    if num_owners <= 0 {
        return Err("The number of owners should be greater than 0".into());
    }
    if num_segments < 1 {
        return Err("The number of segments must be strictly positive".into());
    }
    check_capacity_factors(members, capacity_factors)?;
    let mut builder = Builder::new(num_owners, members, capacity_factors, vec![Vec::new(); num_segments as usize]);
    builder.rebalance();
    Ok(builder.build())
}

/// `updateMembers`: leavers are removed and only segments left without owners get new ones, those a
/// rebalance would choose. Returns a clone of `base` when nothing changes.
pub fn update_members(
    base: &DefaultConsistentHash,
    actual_members: &[Address],
    actual_capacity_factors: Option<&CapacityFactors>,
) -> Result<DefaultConsistentHash, String> {
    check_capacity_factors(actual_members, actual_capacity_factors)?;
    let base_cf = base.capacity_factors();
    let same_cf = match actual_capacity_factors {
        None => base_cf.is_none(),
        Some(a) => base_cf.as_ref() == Some(a),
    };
    if actual_members == base.members() && same_cf {
        return Ok(base.clone());
    }
    let mut builder = Builder::from_base(base, actual_members, actual_capacity_factors);
    let mut balanced: Option<Builder> = None;
    for segment in 0..base.num_segments() {
        if builder.owners[segment].is_empty() {
            let balanced = balanced.get_or_insert_with(|| {
                let mut copy = builder.clone();
                copy.rebalance();
                copy
            });
            for owner in balanced.owners[segment].clone() {
                builder.add_owner(segment, owner);
            }
        }
    }
    Ok(builder.build())
}

/// `rebalance`: every segment gets its owners, balanced by capacity. Returns a clone of `base` when
/// nothing changes.
pub fn rebalance(base: &DefaultConsistentHash) -> Result<DefaultConsistentHash, String> {
    let cf = base.capacity_factors();
    let mut builder = Builder::from_base(base, base.members(), cf.as_ref());
    builder.rebalance();
    let balanced = builder.build();
    Ok(if &balanced == base { base.clone() } else { balanced })
}

/// `union`.
pub fn union(a: &DefaultConsistentHash, b: &DefaultConsistentHash) -> Result<DefaultConsistentHash, String> {
    a.union(b)
}

/// `DefaultConsistentHashFactory.Builder`; a node is its index in `members`.
#[derive(Clone)]
struct Builder<'a> {
    initial_num_owners: i32,
    actual_num_owners: usize,
    members: &'a [Address],
    /// Aligned with `members`; all ones when `explicit_capacity` is false.
    capacity: Vec<f32>,
    explicit_capacity: bool,
    owners: Vec<Vec<u32>>,
    owned: Vec<i32>,
    primary_owned: Vec<i32>,
}

impl<'a> Builder<'a> {
    fn new(
        num_owners: i32,
        members: &'a [Address],
        capacity_factors: Option<&CapacityFactors>,
        owners: Vec<Vec<u32>>,
    ) -> Self {
        let capacity: Vec<f32> = members
            .iter()
            .map(|m| capacity_factors.map_or(1.0, |c| c.get(m).expect("checked capacity factor")))
            .collect();
        let with_load = capacity.iter().filter(|&&c| c != 0.0).count();
        Builder {
            initial_num_owners: num_owners,
            actual_num_owners: (num_owners as usize).min(with_load),
            members,
            explicit_capacity: capacity_factors.is_some(),
            capacity,
            owners,
            owned: vec![0; members.len()],
            primary_owned: vec![0; members.len()],
        }
    }

    /// `Builder(baseCH, actualMembers, actualCapacityFactors)`: the owners that stayed. The statistics
    /// are counted on the base hash, so a segment whose primary left has no primary counted.
    fn from_base(
        base: &DefaultConsistentHash,
        members: &'a [Address],
        capacity_factors: Option<&CapacityFactors>,
    ) -> Self {
        let kept: Vec<Option<u32>> =
            base.members().iter().map(|m| members.iter().position(|n| n == m).map(|i| i as u32)).collect();
        let owners = (0..base.num_segments())
            .map(|s| base.locate_owners_for_segment(s).indices().iter().filter_map(|&i| kept[i as usize]).collect())
            .collect();
        let mut builder = Self::new(base.num_owners(), members, capacity_factors, owners);
        (builder.primary_owned, builder.owned) = OwnershipStatistics::new(base, members).into_counts();
        builder
    }

    fn build(self) -> DefaultConsistentHash {
        let capacity = self.explicit_capacity.then(|| self.capacity.into_boxed_slice());
        DefaultConsistentHash::from_indices(
            self.initial_num_owners,
            self.members.into(),
            capacity,
            self.owners.into_iter(),
        )
    }

    fn all_nodes(&self) -> Vec<u32> {
        (0..self.members.len() as u32).collect()
    }

    fn add_owner(&mut self, segment: usize, node: u32) {
        let owners = &mut self.owners[segment];
        if owners.contains(&node) {
            return;
        }
        owners.push(node);
        self.owned[node as usize] += 1;
        if owners.len() == 1 {
            self.primary_owned[node as usize] += 1;
        }
    }

    fn remove_owner(&mut self, segment: usize, node: u32) {
        let owners = &mut self.owners[segment];
        if owners[0] == node {
            self.primary_owned[node as usize] -= 1;
        }
        if let Some(at) = owners.iter().position(|&o| o == node) {
            owners.remove(at);
            self.owned[node as usize] -= 1;
        }
    }

    fn add_primary_owner(&mut self, segment: usize, node: u32) {
        let owners = &mut self.owners[segment];
        if let Some(&old) = owners.first() {
            self.primary_owned[old as usize] -= 1;
        }
        owners.insert(0, node);
        self.owned[node as usize] += 1;
        self.primary_owned[node as usize] += 1;
    }

    fn replace_primary_owner_with_backup(&mut self, segment: usize, node: u32) {
        let owners = &mut self.owners[segment];
        let at = owners.iter().position(|&o| o == node).expect("the new primary is a backup");
        self.primary_owned[owners[0] as usize] -= 1;
        owners.remove(at);
        owners.insert(0, node);
        self.primary_owned[node as usize] += 1;
    }

    fn rebalance(&mut self) {
        self.add_primary_owners();
        self.add_backup_owners();
    }

    fn add_primary_owners(&mut self) {
        let all = self.all_nodes();
        for segment in 0..self.owners.len() {
            if self.owners[segment].is_empty()
                && let Some(primary) = self.find_new_primary_owner(&all, None)
            {
                self.add_primary_owner(segment, primary);
            }
        }
        // Swap an overloaded primary with one of the segment's backups.
        let mut backups = Vec::new();
        for segment in (0..self.owners.len()).rev() {
            let Some((&primary, rest)) = self.owners[segment].split_first() else { continue };
            backups.clear();
            backups.extend_from_slice(rest);
            if let Some(new_primary) = self.find_new_primary_owner(&backups, Some(primary)) {
                self.replace_primary_owner_with_backup(segment, new_primary);
            }
        }
        self.replace_primary_owners(&all, self.actual_num_owners);
        self.replace_primary_owners(&all, self.actual_num_owners + 1);
    }

    fn replace_primary_owners(&mut self, all: &[u32], max_owners: usize) {
        let mut replaced = true;
        while replaced {
            let mut worst = self.find_worst_primary_owner(all);
            replaced = false;
            for segment in (0..self.owners.len()).rev() {
                let owners = &self.owners[segment];
                if owners.len() >= max_owners || owners.first().copied() != worst {
                    continue;
                }
                if let Some(new_primary) = self.find_new_primary_owner(all, worst)
                    && !self.owners[segment].contains(&new_primary)
                {
                    self.add_primary_owner(segment, new_primary);
                    replaced = true;
                    worst = self.find_worst_primary_owner(all);
                }
            }
        }
    }

    fn find_worst_primary_owner(&self, nodes: &[u32]) -> Option<u32> {
        let mut worst = None;
        let mut max_per_capacity = -1f32;
        for &node in nodes {
            let capacity = self.capacity[node as usize];
            let less_one = (self.primary_owned[node as usize] - 1) as f32;
            if less_one >= capacity * max_per_capacity {
                worst = Some(node);
                max_per_capacity = if capacity != 0.0 { less_one / capacity } else { 0.0 };
            }
        }
        worst
    }

    fn find_new_primary_owner(&self, candidates: &[u32], primary: Option<u32>) -> Option<u32> {
        let mut best = None;
        let mut best_per_capacity = match primary {
            Some(p) if self.capacity[p as usize] != 0.0 => {
                (self.primary_owned[p as usize] - 1) as f32 / self.capacity[p as usize]
            }
            _ => f32::MAX,
        };
        for &node in candidates {
            let more_one = (self.primary_owned[node as usize] + 1) as f32;
            let capacity = self.capacity[node as usize];
            if more_one <= capacity * best_per_capacity {
                best = Some(node);
                best_per_capacity = more_one / capacity;
            }
        }
        best
    }

    fn add_backup_owners(&mut self) {
        self.remove_extra_backup_owners();
        for segment in 0..self.owners.len() {
            while self.owners[segment].len() < self.actual_num_owners {
                let node = self.find_new_backup_owner(segment, None).expect("a node can still own the segment");
                self.add_owner(segment, node);
            }
        }
        self.replace_backup_owners();
    }

    fn remove_extra_backup_owners(&mut self) {
        let mut untested = self.all_nodes();
        while !untested.is_empty() {
            let mut removed = false;
            let mut worst = self.find_worst_backup_owner(&untested);
            for segment in (0..self.owners.len()).rev() {
                let owners = &self.owners[segment];
                if owners.len() <= self.actual_num_owners {
                    continue;
                }
                // Not the primary.
                if owners.iter().position(|&o| o == worst).is_some_and(|at| at > 0) {
                    self.remove_owner(segment, worst);
                    removed = true;
                    untested = self.all_nodes();
                    worst = self.find_worst_backup_owner(&untested);
                }
            }
            if !removed {
                untested.retain(|&n| n != worst);
            }
        }
    }

    /// `nodes` is not empty.
    fn find_worst_backup_owner(&self, nodes: &[u32]) -> u32 {
        let mut worst = None;
        let mut max_per_capacity = -1f32;
        for &node in nodes {
            let capacity = self.capacity[node as usize];
            let less_one = (self.owned[node as usize] - 1) as f32;
            if worst.is_none() || less_one >= capacity * max_per_capacity {
                worst = Some(node);
                max_per_capacity = if capacity != 0.0 { less_one / capacity } else { 0.0 };
            }
        }
        worst.expect("nodes is not empty")
    }

    fn find_new_backup_owner(&self, segment: usize, replaced: Option<u32>) -> Option<u32> {
        let excludes = &self.owners[segment];
        let mut best = None;
        let mut best_per_capacity = match replaced {
            Some(o) if self.capacity[o as usize] != 0.0 => {
                (self.owned[o as usize] - 1) as f32 / self.capacity[o as usize]
            }
            _ => f32::MAX,
        };
        for node in 0..self.members.len() as u32 {
            if !excludes.contains(&node) {
                let more_one = (self.owned[node as usize] + 1) as f32;
                let capacity = self.capacity[node as usize];
                if more_one <= capacity * best_per_capacity {
                    best = Some(node);
                    best_per_capacity = more_one / capacity;
                }
            }
        }
        best
    }

    fn replace_backup_owners(&mut self) {
        let mut untested = self.all_nodes();
        while !untested.is_empty() {
            let mut worst = self.find_worst_backup_owner(&untested);
            let mut replaced = false;
            for segment in (0..self.owners.len()).rev() {
                // Not the primary.
                if !self.owners[segment].iter().position(|&o| o == worst).is_some_and(|at| at > 0) {
                    continue;
                }
                if let Some(replacement) = self.find_new_backup_owner(segment, Some(worst)) {
                    self.remove_owner(segment, worst);
                    self.add_owner(segment, replacement);
                    replaced = true;
                    untested = self.all_nodes();
                    worst = self.find_worst_backup_owner(&untested);
                }
            }
            if !replaced {
                untested.retain(|&n| n != worst);
            }
        }
    }
}
