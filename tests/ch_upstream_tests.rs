//! Upstream's consistent hash tests (core 15.0.19.Final, `distribution/ch/`), ported:
//! `DefaultConsistentHashFactoryTest`, `SyncConsistentHashFactoryTest` (which extends it),
//! `SyncConsistentHashFactoryKeyDistributionTest`, `TopologyAwareSyncConsistentHashFactoryKeyDistributionTest`
//! and the consistent hash part of `CapacityFactorsFunctionalTest`.

use std::collections::HashSet;

use infinispan::ch::address::{Address, CapacityFactors};
use infinispan::ch::default_consistent_hash::DefaultConsistentHash;
use infinispan::ch::murmur_hash3::hash_int;
use infinispan::ch::ownership_statistics::OwnershipStatistics;
use infinispan::ch::{
    default_consistent_hash_factory as default_factory, sync_consistent_hash_factory as sync,
    topology_aware_sync_consistent_hash_factory as topology,
};
use jgroups::wire::address::Address as JAddress;

type Create = fn(i32, i32, &[Address], Option<&CapacityFactors>) -> Result<DefaultConsistentHash, String>;
type Update =
    fn(&DefaultConsistentHash, &[Address], Option<&CapacityFactors>) -> Result<DefaultConsistentHash, String>;
type Rebalance = fn(&DefaultConsistentHash) -> Result<DefaultConsistentHash, String>;

struct Factory {
    create: Create,
    update: Update,
    rebalance: Rebalance,
    /// `SyncConsistentHashFactoryTest` overrides the parent's bounds.
    sync_bounds: bool,
}

const DEFAULT: Factory = Factory {
    create: default_factory::create,
    update: default_factory::update_members,
    rebalance: default_factory::rebalance,
    sync_bounds: false,
};

const SYNC: Factory =
    Factory { create: sync::create, update: sync::update_members, rebalance: sync::rebalance, sync_bounds: true };

/// `TestAddress(n)`: `hashCode()` is `n`. A `PersistentUUID` with the low half `n` gives
/// `SyncConsistentHashFactory.nodeHash` the same input, `[n, 0]`.
fn test_address(n: i32) -> Address {
    Address::Persistent { msb: 0, lsb: n as i64 }
}

const NUM_SEGMENTS: [i32; 8] = [1, 2, 4, 8, 16, 60, 256, 512];
const NUM_NODES: [i32; 7] = [1, 2, 3, 4, 7, 10, 100];
const NUM_OWNERS: [i32; 4] = [1, 2, 3, 5];
const CAPACITY_FACTORS: [&[f32]; 4] = [&[1.0], &[2.0], &[1.0, 100.0], &[2.0, 0.0, 1.0]];
const NODE_CHANGES: [(usize, usize); 8] = [(1, 0), (2, 0), (0, 1), (0, 2), (2, 1), (1, 2), (10, 0), (0, 10)];

fn factor(cf: Option<&CapacityFactors>, a: &Address) -> f32 {
    cf.map_or(1.0, |c| c.get(a).unwrap())
}

fn nodes_with_load(members: &[Address], cf: Option<&CapacityFactors>) -> usize {
    members.iter().filter(|m| factor(cf, m) != 0.0).count()
}

fn total_capacity(members: &[Address], cf: Option<&CapacityFactors>) -> f32 {
    members.iter().fold(0.0, |t, m| t + factor(cf, m))
}

impl Factory {
    fn max_owned(&self, segments: i32, owners: usize, nodes: usize, expected: f32) -> f32 {
        if !self.sync_bounds {
            return expected + (nodes - 1) as f32 + 0.01 * expected;
        }
        if expected == 0.0 {
            return 0.0;
        }
        let average = (segments * owners as i32) as f32 / nodes as f32;
        let diff = if expected >= average { 0.10 * expected } else { 0.10 * (expected + average) };
        expected + diff.max(1.0)
    }

    fn min_owned(&self, segments: i32, owners: usize, nodes: usize, expected: f32) -> f32 {
        if !self.sync_bounds {
            return expected - f32::max(1.0, (segments * owners as i32) as f32 / expected * nodes as f32);
        }
        if expected == 0.0 {
            return 0.0;
        }
        let average = (segments * owners as i32) as f32 / nodes as f32;
        let diff = if expected >= average { 0.15 * expected } else { 0.05 * (expected + average) };
        expected - diff.max(1.0)
    }

    fn allowed_extra_moves(&self, old: &DefaultConsistentHash, new: &DefaultConsistentHash) -> f32 {
        if !self.sync_bounds {
            return f32::max(1.0, 0.1 * old.num_owners() as f32 * old.num_segments() as f32);
        }
        let size = |ch: &DefaultConsistentHash| nodes_with_load(ch.members(), ch.capacity_factors().as_ref());
        f32::max(size(old).max(size(new)) as f32, 0.15 * new.num_owners() as f32 * new.num_segments() as f32)
    }

    fn check_distribution(&self, ch: &DefaultConsistentHash, cf: Option<&CapacityFactors>) {
        let segments = ch.num_segments() as i32;
        let nodes = ch.members();
        let loaded = nodes_with_load(nodes, cf);
        let owners = (ch.num_owners() as usize).min(loaded);
        let stats = OwnershipStatistics::new(ch, nodes);
        for s in 0..ch.num_segments() {
            let list = ch.locate_owners_for_segment(s);
            assert_eq!(owners, list.len());
            assert_eq!(list.iter().collect::<HashSet<_>>().len(), list.len(), "the same owner twice");
        }
        // computeExpectedOwned
        let mut expected = vec![f32::min(segments as f32, (segments * owners as i32) as f32 / loaded as f32); nodes.len()];
        if let Some(cf) = cf {
            let mut sorted: Vec<usize> = (0..nodes.len()).collect();
            sorted.sort_by(|&a, &b| factor(Some(cf), &nodes[b]).total_cmp(&factor(Some(cf), &nodes[a])));
            let mut total = total_capacity(nodes, Some(cf));
            let mut copies = owners as i32 * segments;
            for i in sorted {
                let load = factor(Some(cf), &nodes[i]);
                expected[i] = if copies as f32 * load / total > segments as f32 {
                    total -= load;
                    copies -= segments;
                    segments as f32
                } else if load != 0.0 {
                    copies as f32 * load / total
                } else {
                    0.0
                };
            }
        }
        let total = total_capacity(nodes, cf);
        for (i, node) in nodes.iter().enumerate() {
            let primary = segments as f32 * factor(cf, node) / total;
            let min = self.min_owned(segments, 1, loaded, primary).floor() as i32;
            let max = self.max_owned(segments, 1, loaded, primary).ceil() as i32;
            let got = stats.primary_owned(node);
            assert!((min..=max).contains(&got), "primary owned {got} not in {min}..={max}");
            let min = self.min_owned(segments, owners, loaded, expected[i]).floor() as i32;
            let max = self.max_owned(segments, owners, loaded, expected[i]).ceil() as i32;
            let got = stats.owned(node);
            assert!((min..=max).contains(&got), "owned {got} not in {min}..={max}");
        }
    }

    fn check_moved_segments(&self, old: &DefaultConsistentHash, new: &DefaultConsistentHash) {
        let common: HashSet<&Address> = old.members().iter().filter(|m| new.members().contains(m)).collect();
        let segments_of = |ch: &DefaultConsistentHash| -> usize {
            ch.members().iter().filter(|m| !common.contains(m)).map(|m| ch.segments_for_owner(m).len()).sum()
        };
        let (leaver, joiner) = (segments_of(old), segments_of(new));
        let (mut added, mut removed, mut switched) = (0usize, 0usize, 0usize);
        for s in 0..old.num_segments() {
            let (before, after) = (old.locate_owners_for_segment(s), new.locate_owners_for_segment(s));
            added += after.iter().filter(|o| common.contains(o) && !before.contains(o)).count();
            removed += before.iter().filter(|o| common.contains(o) && !after.contains(o)).count();
            let (p0, p1) = (old.locate_primary_owner_for_segment(s), new.locate_primary_owner_for_segment(s));
            if p0 != p1 && after.contains(p0) && before.contains(p1) {
                switched += 1;
            }
        }
        let moved = added.saturating_sub(leaver);
        assert_eq!(moved, removed.saturating_sub(joiner));
        let allowed = self.allowed_extra_moves(old, new).ceil() as usize;
        assert!(moved <= allowed, "too many moved segments: expected {allowed}, got {moved}");
        let acceptable =
            (0.5 * (joiner + leaver) as f64 / old.num_owners() as f64 * old.num_segments() as f64).ceil();
        assert!(switched as f64 <= acceptable, "primary switched with backup in {switched} segments");
    }

    fn modifications(&self, nodes: &[Address], segments: i32, owners: i32, capacity: &[f32]) {
        let mut cf = CapacityFactors::default();
        for (i, node) in nodes.iter().enumerate() {
            cf.put(node.clone(), capacity[i % capacity.len()]);
        }
        let mut cf = Some(cf);
        let mut base = (self.create)(owners, segments, nodes, cf.as_ref()).unwrap();
        assert_eq!(base.capacity_factors(), cf);
        self.check_distribution(&base, cf.as_ref());
        assert_eq!((self.update)(&base, base.members(), cf.as_ref()).unwrap(), base);
        assert_eq!((self.rebalance)(&base).unwrap(), base);
        let mut node_index = base.members().len() as i32;
        for (to_add, to_remove) in NODE_CHANGES {
            let members = base.members().to_vec();
            if to_remove > members.len() || (to_remove == members.len() && to_add == 0) {
                break;
            }
            let mut new_members = members.clone();
            let mut new_cf = cf.clone();
            for k in 0..to_remove {
                let at = (hash_int(k as i32) % new_members.len() as i32).unsigned_abs() as usize;
                let leaver = new_members.remove(at);
                if let Some(c) = &mut new_cf {
                    c.0.retain(|(a, _)| *a != leaver);
                }
            }
            for k in 0..to_add {
                let joiner = test_address(node_index);
                node_index += 1;
                new_members.push(joiner.clone());
                if let Some(c) = &mut new_cf {
                    c.put(joiner, cf.as_ref().unwrap().get(&members[k % members.len()]).unwrap());
                }
            }
            base = self.rebalance_iteration(&base, to_remove, &new_members, new_cf.as_ref());
            cf = new_cf;
        }
    }

    fn rebalance_iteration(
        &self,
        base: &DefaultConsistentHash,
        to_remove: usize,
        new_members: &[Address],
        cf: Option<&CapacityFactors>,
    ) -> DefaultConsistentHash {
        let owners = (base.num_owners() as usize).min(nodes_with_load(new_members, cf));
        let updated = (self.update)(base, new_members, cf).unwrap();
        assert_eq!(updated.capacity_factors().as_ref(), cf);
        if to_remove > 0 {
            for s in 0..updated.num_segments() {
                let n = updated.locate_owners_for_segment(s).len();
                assert!(n >= 1 && n <= owners);
            }
        }
        let rebalanced = (self.rebalance)(&updated).unwrap();
        self.check_distribution(&rebalanced, cf);
        self.check_moved_segments(base, &rebalanced);
        let union = updated.union(&rebalanced).unwrap();
        for s in 0..updated.num_segments() {
            assert!(rebalanced.locate_owners_for_segment(s).len() >= owners);
            let all = union.locate_owners_for_segment(s);
            assert!(updated.locate_owners_for_segment(s).iter().all(|o| all.contains(o)));
            assert!(rebalanced.locate_owners_for_segment(s).iter().all(|o| all.contains(o)));
        }
        assert_eq!(base.num_segments(), rebalanced.num_segments());
        assert_eq!(base.num_owners(), rebalanced.num_owners());
        assert_eq!(new_members, rebalanced.members());
        rebalanced
    }

    /// `testConsistentHashDistribution`.
    fn distribution(&self) {
        for nn in NUM_NODES {
            let nodes: Vec<Address> = (0..nn).map(test_address).collect();
            for ns in NUM_SEGMENTS {
                if nn < ns {
                    for no in NUM_OWNERS {
                        for capacity in CAPACITY_FACTORS {
                            self.modifications(&nodes, ns, no, capacity);
                        }
                    }
                }
            }
        }
    }

    /// `testNullCapacityFactors` and `testDifferentCapacityFactors`.
    fn capacity_factor_cases(&self) {
        let nodes: Vec<Address> = (0..4).map(test_address).collect();
        for (last, check) in [(1.0, false), (100.0, true)] {
            let mut cf = CapacityFactors::default();
            for (i, node) in nodes.iter().enumerate() {
                cf.put(node.clone(), if i == 3 { last } else { 1.0 });
            }
            let mut ch = (self.create)(2, 60, &nodes[..1], Some(&cf)).unwrap();
            if check {
                self.check_distribution(&ch, Some(&cf));
            } else {
                assert_eq!(ch, (self.create)(2, 60, &nodes[..1], None).unwrap());
            }
            for n in 2..=4 {
                let with = (self.rebalance)(&(self.update)(&ch, &nodes[..n], Some(&cf)).unwrap()).unwrap();
                if check {
                    self.check_distribution(&with, Some(&cf));
                } else {
                    let without = (self.rebalance)(&(self.update)(&ch, &nodes[..n], None).unwrap()).unwrap();
                    assert_eq!(with, without);
                }
                ch = with;
            }
        }
    }
}

#[test]
fn default_factory_consistent_hash_distribution() {
    DEFAULT.distribution();
}

#[test]
fn default_factory_capacity_factor_cases() {
    DEFAULT.capacity_factor_cases();
}

#[test]
fn sync_factory_consistent_hash_distribution() {
    SYNC.distribution();
}

#[test]
fn sync_factory_capacity_factor_cases() {
    SYNC.capacity_factor_cases();
}

#[test]
fn sync_factory_fudge_expected_segments() {
    let cases: [(f32, &[i32]); 8] = [
        (0.1, &[0, 0, 0, 0, 1, 2]),
        (0.9, &[0, 0, 0, 1, 2]),
        (1.4, &[0, 0, 0, 1, 2]),
        (1.6, &[0, 0, 1, 2, 3]),
        (4.4, &[1, 2, 3, 4, 5]),
        (4.6, &[2, 3, 4, 5, 6]),
        (10.0, &[7, 8, 9, 10, 11]),
        (100.0, &[97, 98, 99, 100, 101]),
    ];
    let large: (f32, &[i32]) = (1000.0, &[997, 998, 999, 1000, 1001]);
    for (ideal, expected) in cases.into_iter().chain([large]) {
        for (iteration, &want) in expected.iter().enumerate() {
            assert_eq!(sync::fudge_expected_segments(ideal, 10.0, iteration as i32), want, "{ideal} {iteration}");
        }
    }
}

/// The key distribution tests create 1000 hashes per case to print percentiles; their assertions are on
/// the owned counts of each hash, checked here on 20.
const LOOPS: usize = 20;

fn check_key_distribution(create: Create, update: Update, rebalance: Rebalance, address: fn(usize) -> Address) {
    for nodes in [11usize, 22] {
        for segments in [200i32, 1000] {
            let mut members: Vec<Address> = (0..nodes).map(address).collect();
            let check = |ch: &DefaultConsistentHash| {
                let stats = OwnershipStatistics::new(ch, ch.members());
                assert_eq!(stats.sum_owned(), segments * 2);
                assert_eq!(stats.sum_primary_owned(), segments);
            };
            // testDistribution
            let mut ch = create(2, segments, &members, None).unwrap();
            check(&ch);
            // testRebalanceDistribution
            for i in 0..LOOPS {
                members.remove(0);
                ch = rebalance(&update(&ch, &members, None).unwrap()).unwrap();
                members.push(address(nodes + i));
                ch = rebalance(&update(&ch, &members, None).unwrap()).unwrap();
                check(&ch);
            }
        }
    }
}

/// Stands in for `UUID.randomUUID()`, the same on every run.
fn scattered(i: usize) -> (i64, i64) {
    let h = |salt: u64| {
        let mut z = (i as u64 + salt).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        (z ^ (z >> 31)) as i64
    };
    (h(1), h(1 << 32))
}

#[test]
fn sync_factory_key_distribution() {
    check_key_distribution(sync::create, sync::update_members, sync::rebalance, |i| {
        let (msb, lsb) = scattered(i);
        Address::uuid(msb, lsb)
    });
}

#[test]
fn topology_aware_sync_factory_key_distribution() {
    check_key_distribution(topology::create, topology::update_members, topology::rebalance, |i| {
        let (msb, lsb) = scattered(i);
        let entries = vec![
            (b"site-id".to_vec(), format!("s{}", i % 2).into_bytes()),
            (b"machine-id".to_vec(), format!("m{i}").into_bytes()),
        ];
        Address::JGroups(JAddress::ExtendedUuid { most_sig_bits: msb, least_sig_bits: lsb, flags: 0, entries })
    });
}

/// `CapacityFactorsFunctionalTest.testCapacityFactors`, the hash: four nodes join a `DIST_SYNC` cache
/// of 60 segments with capacity factors 0.5, 1.5, 0 and 1.
#[test]
fn capacity_factors_as_nodes_join() {
    const SEGMENTS: i32 = 60;
    let nodes: Vec<Address> = (0..4).map(|i| Address::uuid(scattered(i).0, scattered(i).1)).collect();
    let factors = [0.5f32, 1.5, 0.0, 1.0];
    let primary: [&[i32]; 4] = [&[60], &[15, 45], &[15, 45, 0], &[10, 30, 0, 20]];
    let owned: [&[i32]; 4] = [&[60], &[60, 60], &[60, 60, 0], &[20, 60, 0, 40]];
    let mut ch: Option<DefaultConsistentHash> = None;
    for n in 1..=4 {
        let mut cf = CapacityFactors::default();
        for i in 0..n {
            cf.put(nodes[i].clone(), factors[i]);
        }
        let next = match &ch {
            None => sync::create(2, SEGMENTS, &nodes[..n], Some(&cf)).unwrap(),
            Some(ch) => sync::rebalance(&sync::update_members(ch, &nodes[..n], Some(&cf)).unwrap()).unwrap(),
        };
        assert_eq!(next.capacity_factors(), Some(cf));
        let stats = OwnershipStatistics::new(&next, next.members());
        let between = |expected: i32, delta: f64, got: i32| {
            let d = expected as f64 * delta;
            assert!(got as f64 >= expected as f64 - 2.0 * d && got as f64 <= expected as f64 + d, "{expected} {got}");
        };
        for i in 0..n {
            between(primary[n - 1][i], 0.15, stats.primary_owned(&nodes[i]));
            between(owned[n - 1][i], 0.25, stats.owned(&nodes[i]));
        }
        ch = Some(next);
    }
}
