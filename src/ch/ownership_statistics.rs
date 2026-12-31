//! `OwnershipStatistics` (core 15.0.19.Final, `distribution/ch/impl/OwnershipStatistics.java`): how many
//! segments each node owns and primary-owns.

use super::address::Address;
use super::default_consistent_hash::DefaultConsistentHash;

/// Owned and primary-owned segment counts per node.
#[derive(Debug, Clone)]
pub struct OwnershipStatistics {
    nodes: Vec<Address>,
    primary_owned: Vec<i32>,
    owned: Vec<i32>,
}

impl OwnershipStatistics {
    /// The counts of `ch` for `active_nodes`; an owner that is not one of them is not counted.
    pub fn new(ch: &DefaultConsistentHash, active_nodes: &[Address]) -> Self {
        let mut primary_owned = vec![0; active_nodes.len()];
        let mut owned = vec![0; active_nodes.len()];
        let index: Vec<Option<usize>> =
            ch.members().iter().map(|m| active_nodes.iter().position(|n| n == m)).collect();
        for s in 0..ch.num_segments() {
            for (position, &member) in ch.locate_owners_for_segment(s).indices().iter().enumerate() {
                if let Some(node) = index[member as usize] {
                    if position == 0 {
                        primary_owned[node] += 1;
                    }
                    owned[node] += 1;
                }
            }
        }
        Self { nodes: active_nodes.to_vec(), primary_owned, owned }
    }

    fn count(&self, counts: &[i32], node: &Address) -> i32 {
        self.nodes.iter().position(|n| n == node).map_or(0, |i| counts[i])
    }

    /// `getPrimaryOwned`; 0 for an unknown node.
    pub fn primary_owned(&self, node: &Address) -> i32 {
        self.count(&self.primary_owned, node)
    }

    /// `getOwned`; 0 for an unknown node.
    pub fn owned(&self, node: &Address) -> i32 {
        self.count(&self.owned, node)
    }

    /// `sumPrimaryOwned`.
    pub fn sum_primary_owned(&self) -> i32 {
        self.primary_owned.iter().sum()
    }

    /// `sumOwned`.
    pub fn sum_owned(&self) -> i32 {
        self.owned.iter().sum()
    }

    pub(crate) fn into_counts(self) -> (Vec<i32>, Vec<i32>) {
        (self.primary_owned, self.owned)
    }
}
