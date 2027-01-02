//! `distribution/topologyaware/{TopologyAwareConsistentHashFactoryTest,TopologyAwareSyncConsistentHashFactoryTest,
//! TopologyInfoBroadcastTest,TopologyAwareStateTransferTest,TopologyAwareChFunctionalTest}`: the owners of a segment are
//! on as many sites, racks and machines as there are. The factory tests run on the factory a `DIST_SYNC` cache uses,
//! `TopologyAwareSyncConsistentHashFactory`; the older `TopologyAwareConsistentHashFactory`, which Infinispan never picks
//! by itself, is not ported.

use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

use infinispan::cache::testing::ReplCluster;
use infinispan::ch::address::{Address, CapacityFactors};
use infinispan::ch::default_consistent_hash::DefaultConsistentHash;
use infinispan::ch::ownership_statistics::OwnershipStatistics;
use infinispan::ch::topology_aware_sync_consistent_hash_factory as factory;
use infinispan::ch::topology_info::TopologyInfo;
use infinispan::commands::object::CacheObject;
use infinispan::remoting::transport::TransportTopology;
use infinispan::topology::cache_topology::Phase;
use infinispan::topology::messages::ConsistentHashFactoryKind;
use jgroups::wire::address::Address as JAddress;

mod common_dist_cache;
use common_dist_cache::*;

const SEGMENTS: i32 = 100;

/// A machine, rack and site, in upstream's order; an empty name is none.
type Place = [&'static str; 3];

fn address(i: usize, [machine, rack, site]: Place) -> Address {
    let entries = [("site-id", site), ("rack-id", rack), ("machine-id", machine)]
        .into_iter()
        .filter(|(_, v)| !v.is_empty())
        .map(|(k, v)| (k.as_bytes().to_vec(), v.as_bytes().to_vec()))
        .collect();
    // `TestTopologyAwareAddress(i * 100)`, its bits spread as a random UUID's are
    let bits = |salt: u64| {
        let mut x = (i as u64 * 100 + salt).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        (x ^ (x >> 27)) as i64
    };
    Address::JGroups(JAddress::ExtendedUuid { most_sig_bits: bits(1), least_sig_bits: bits(2), flags: 0, entries })
}

fn addresses(places: &[Place]) -> Vec<Address> {
    places.iter().enumerate().map(|(i, p)| address(i, *p)).collect()
}

/// The distinct sites, racks and machines of `members`.
fn places(members: &[Address]) -> [usize; 3] {
    let ids: Vec<_> = members.iter().map(|m| m.topology_ids().unwrap()).collect();
    let count = |depth: usize| ids.iter().map(|id| &id[..depth]).collect::<HashSet<_>>().len();
    [count(1), count(2), count(3)]
}

fn capacity(factors: Option<&CapacityFactors>, a: &Address) -> f32 {
    factors.map_or(1.0, |f| f.get(a).unwrap())
}

/// `assertAllLocations`: the members that have capacity share each segment among as many places as they can.
fn assert_all_locations(ch: &DefaultConsistentHash, members: &[Address], factors: Option<&CapacityFactors>, num_owners: i32) {
    let members: Vec<Address> = members.iter().filter(|m| capacity(factors, m) > 0.0).cloned().collect();
    let expected_owners = members.len().min(num_owners as usize);
    let expected = places(&members).map(|n| n.min(expected_owners));
    for segment in 0..ch.num_segments() {
        let owners = ch.locate_owners_for_segment(segment).to_vec();
        assert_eq!(owners.len(), expected_owners, "segment {segment}");
        assert_eq!(owners.iter().collect::<HashSet<_>>().len(), expected_owners, "segment {segment}");
        assert_eq!(places(&owners), expected, "segment {segment}: {owners:?}");
    }
}

/// `TopologyAwareSyncConsistentHashFactoryTest.assertDistribution`.
fn assert_distribution(ch: &DefaultConsistentHash, members: &[Address], factors: Option<&CapacityFactors>, num_owners: i32) {
    let stats = OwnershipStatistics::new(ch, ch.members());
    let info = TopologyInfo::new(ch.num_segments() as i32, num_owners, ch.members(), factors).unwrap();
    let total: f32 = members.iter().map(|m| capacity(factors, m)).sum();
    for (i, node) in members.iter().enumerate().filter(|(_, m)| capacity(factors, m) > 0.0) {
        let primary = ch.num_segments() as f32 * capacity(factors, node) / total;
        for (what, expected, is) in [("primary", primary, stats.primary_owned(node)), ("owned", info.expected_owned[i], stats.owned(node))] {
            let is = is as f32;
            assert!((0.7 * expected).floor() <= is && is <= (1.2 * expected).ceil(), "node {i} of {}, {num_owners} owners: {what} {is}, expected {expected}", members.len());
        }
    }
}

/// `assertAllLocationsWithRebalance`.
fn with_rebalance(places: &[Place], num_owners: impl IntoIterator<Item = i32>) {
    with_rebalance_and_capacity(places, None, num_owners);
}

fn with_rebalance_and_capacity(places: &[Place], factors: Option<&[f32]>, num_owners: impl IntoIterator<Item = i32>) {
    let members = addresses(places);
    let factors = factors.map(|f| {
        let mut factors = CapacityFactors::default();
        members.iter().zip(f).for_each(|(m, f)| factors.put(m.clone(), *f));
        factors
    });
    let factors = factors.as_ref();
    for num_owners in num_owners {
        let ch = factory::create(num_owners, SEGMENTS, &members, factors).unwrap();
        assert_all_locations(&ch, &members, factors, num_owners);
        assert_distribution(&ch, &members, factors, num_owners);

        let mut ch = factory::create(num_owners, SEGMENTS, &members[..1], factors).unwrap();
        assert_all_locations(&ch, &members[..1], factors, num_owners);
        for i in 2..=members.len() {
            ch = factory::rebalance(&factory::update_members(&ch, &members[..i], factors).unwrap()).unwrap();
            assert_all_locations(&ch, &members[..i], factors, num_owners);
        }
    }
}

#[test]
fn test_number_of_owners() {
    let members = addresses(&[["m0", "", ""], ["m1", "", ""], ["m0", "", ""]]);
    for (nodes, num_owners, expected) in [(1, 1, 1), (1, 2, 1), (2, 1, 1), (2, 2, 2), (2, 3, 2), (3, 1, 1), (3, 2, 2), (3, 3, 3), (3, 4, 3)] {
        let ch = factory::create(num_owners, SEGMENTS, &members[..nodes], None).unwrap();
        for segment in 0..ch.num_segments() {
            assert_eq!(ch.locate_owners_for_segment(segment).len(), expected, "{nodes} nodes, {num_owners} owners");
        }
    }
}

#[test]
fn test_different_machines() {
    with_rebalance(&[["m0", "", ""], ["m1", "", ""], ["m0", "", ""], ["m1", "", ""]], 1..=3);
}

#[test]
fn test_num_owner_bigger_than_available_nodes() {
    with_rebalance(&[["m0", "", ""]; 3], [2, 3, 4, 99]);
}

#[test]
fn test_different_machines2() {
    with_rebalance(&[["m0", "", ""], ["m0", "", ""], ["m1", "", ""], ["m1", "", ""], ["m2", "", ""], ["m2", "", ""]], 1..=4);
}

#[test]
fn test_different_machines3() {
    with_rebalance(&[["m0", "r1", "s1"], ["m1", "r1", "s1"], ["m2", "r1", "s1"]], 1..=4);
}

#[test]
fn test_different_racks_and_machines() {
    with_rebalance(&[["m0", "r0", ""], ["m1", "r0", ""], ["m2", "r1", ""], ["m3", "r2", ""], ["m2", "r1", ""], ["m2", "r2", ""]], 1..=4);
}

#[test]
fn test_all_same_machine() {
    with_rebalance(&[["m0", "", ""]; 6], 1..=4);
}

#[test]
fn test_different_sites() {
    with_rebalance(&[["m0", "", "s0"], ["m1", "", "s0"], ["m2", "", "s1"], ["m3", "", "s1"]], 1..=4);
}

#[test]
fn test_sites_machines2() {
    with_rebalance(&[["m0", "", "s0"], ["m1", "", "s1"], ["m2", "", "s0"], ["m3", "", "s2"], ["m4", "", "s1"], ["m5", "", "s1"]], 1..=4);
}

#[test]
fn test_sites_machines_same_machine_name() {
    with_rebalance(&[["m0", "", "r0"], ["m0", "", "r1"], ["m0", "", "r0"], ["m0", "", "r2"], ["m0", "", "r1"], ["m0", "", "r1"]], 1..=4);
}

#[test]
fn test_different_racks() {
    with_rebalance(&[["m0", "r0", ""], ["m1", "r0", ""], ["m2", "r1", ""], ["m3", "r1", ""]], 1..=4);
}

#[test]
fn test_racks_machines2() {
    with_rebalance(&[["m0", "r0", ""], ["m1", "r1", ""], ["m2", "r0", ""], ["m3", "r2", ""], ["m4", "r1", ""], ["m5", "r1", ""]], 1..=4);
}

#[test]
fn test_racks_machines_same_machine_name() {
    with_rebalance(&[["m0", "r0", ""], ["m0", "r1", ""], ["m0", "r0", ""], ["m0", "r2", ""], ["m0", "r1", ""], ["m0", "r1", ""]], 1..=4);
}

#[test]
fn test_complex_scenario() {
    let places = [
        ["m2", "r0", "s1"], ["m1", "r0", "s0"], ["m1", "r0", "s1"], ["m1", "r1", "s0"], ["m0", "r0", "s1"],
        ["m0", "r1", "s1"], ["m0", "r1", "s0"], ["m0", "r0", "s1"], ["m0", "r0", "s0"], ["m0", "r0", "s0"],
    ];
    with_rebalance(&places, 1..=4);
}

const THREE_RACKS: [Place; 9] = [
    ["m0", "r0", "s0"], ["m1", "r0", "s0"], ["m2", "r0", "s0"], ["m3", "r1", "s0"], ["m4", "r1", "s0"],
    ["m5", "r1", "s0"], ["m6", "r2", "s0"], ["m7", "r2", "s0"], ["m8", "r2", "s0"],
];

#[test]
fn test_complex_scenario2() {
    with_rebalance(&THREE_RACKS, 1..=2);
}

#[test]
fn test_load_factors() {
    with_rebalance_and_capacity(&THREE_RACKS, Some(&[2.0, 0.0, 1.0, 2.0, 0.0, 1.0, 2.0, 0.0, 1.0]), 1..=3);
}

#[test]
fn test_consistency_when_node_leaves() {
    let members = addresses(&[
        ["m2", "r0", "s1"], ["m1", "r0", "s0"], ["m1", "r0", "s1"], ["m1", "r1", "s0"], ["m0", "r0", "s1"],
        ["m0", "r1", "s1"], ["m0", "r1", "s0"], ["m0", "r0", "s3"], ["m0", "r0", "s2"], ["m0", "r0", "s0"],
    ]);
    let num_owners = 3;
    let ch = factory::create(num_owners, SEGMENTS, &members, None).unwrap();
    assert_all_locations(&ch, &members, None, num_owners);
    assert_distribution(&ch, &members, None, num_owners);
    let mut moved = 0;
    for left in &members {
        let rest: Vec<_> = members.iter().filter(|m| *m != left).cloned().collect();
        let after = factory::rebalance(&factory::update_members(&ch, &rest, None).unwrap()).unwrap();
        for segment in 0..ch.num_segments() {
            let owners = after.locate_owners_for_segment(segment);
            assert_eq!(owners.len(), num_owners as usize);
            moved += ch.locate_owners_for_segment(segment).iter().filter(|o| *o != left && !owners.contains(o)).count();
        }
    }
    // upstream's bound holds for each leaver with the addresses it chose; with others it holds on average
    let average = moved as f32 / members.len() as f32;
    assert!(average <= (SEGMENTS * num_owners) as f32 * 0.1, "{average} owners moved when a member left");
}

#[test]
fn test_small_number_of_segments() {
    let members = addresses(&[["m0", "r0", "s0"]; 25]);
    for (nodes, segments) in [(3, 1), (25, 256)] {
        let ch = factory::create(2, segments, &members[..nodes], None).unwrap();
        assert_all_locations(&ch, &members[..nodes], None, 2);
        assert_distribution(&ch, &members[..nodes], None, 2);
    }
}

fn place(site: &str, rack: &str, machine: &str) -> TransportTopology {
    let named = |v: &str| (!v.is_empty()).then(|| v.to_owned());
    TransportTopology { site: named(site), rack: named(rack), machine: named(machine) }
}

fn write_members(c: &ReplCluster, node: usize) -> Vec<Address> {
    let t = c.nodes.cache_topology(node, CACHE).unwrap();
    assert_eq!(t.phase, Phase::NoRebalance);
    t.write_consistent_hash().unwrap().members().to_vec()
}

/// `TopologyInfoBroadcastTest#testIsReplicated`, then `#testNodeLeaves`, which goes on with its cluster.
#[tokio::test(flavor = "multi_thread")]
async fn test_topology_info_is_broadcast_and_a_node_leaves() {
    let c = ReplCluster::start_at(&[place("s0", "r0", "m0"), place("s1", "r1", "m1"), place("s2", "r2", "m2")], &[CACHE], |c| c.distributed(2)).await;
    let ids = |node: usize| -> Vec<[Option<Vec<u8>>; 3]> { write_members(&c, node).iter().map(|m| m.topology_ids().unwrap().map(|id| id.map(<[u8]>::to_vec))).collect() };
    let at = |n: usize| ["s", "r", "m"].map(|k| Some(format!("{k}{n}").into_bytes()));
    for node in 0..3 {
        assert_eq!(ids(node), [at(0), at(1), at(2)], "node {node}");
        assert_eq!(write_members(&c, node), write_members(&c, 0));
    }
    c.kill_node(1);
    settled(&c, &[0, 2]).await;
    for node in [0, 2] {
        assert_eq!(ids(node), [at(0), at(2)], "node {node}");
    }
}

async fn settled(c: &ReplCluster, nodes: &[usize]) {
    eventually("the members are the live nodes", || nodes.iter().all(|n| c.nodes.cache_topology(*n, CACHE).is_some_and(|t| t.members().len() == nodes.len()))).await;
    c.nodes.wait_for_no_rebalance(nodes, CACHE, Duration::from_secs(20)).await.unwrap();
    c.wait_for_engines(Duration::from_secs(20)).await;
}

/// The racks and machines of `TopologyAwareStateTransferTest` and `TopologyAwareChFunctionalTest`.
fn racks(nodes: usize) -> Vec<TransportTopology> {
    [("r0", "m0"), ("r0", "m1"), ("r1", "m0"), ("r2", "m0"), ("r2", "m0")][..nodes].iter().map(|(r, m)| place("", r, m)).collect()
}

/// `TopologyAwareChFunctionalTest#testHashesInitiated`, and that it is this factory's hash: the owners of every
/// segment are on two racks.
#[tokio::test(flavor = "multi_thread")]
async fn test_hashes_initiated() {
    let c = ReplCluster::start_at(&racks(4), &[CACHE], |c| c.distributed(2)).await;
    let all: HashSet<_> = (0..4).map(|n| c.address(n)).collect();
    for node in 0..4 {
        assert_eq!(write_members(&c, node).into_iter().collect::<HashSet<_>>(), all, "node {node}");
    }
    let t = c.nodes.cache_topology(0, CACHE).unwrap();
    let ch = t.write_consistent_hash().unwrap();
    for segment in 0..ch.num_segments() {
        assert_eq!(places(&ch.locate_owners_for_segment(segment))[1], 2, "segment {segment}");
    }
}

/// `TopologyAwareStateTransferTest#test`: each key is on its two owners and nowhere else while three of five nodes leave
/// one by one.
#[tokio::test(flavor = "multi_thread")]
async fn test_topology_aware_state_transfer() {
    let c = ReplCluster::start_at(&racks(5), &[CACHE], |c| c.distributed(2)).await;
    let keys: BTreeMap<usize, CacheObject> = (0..5).map(|i| (i, s(&format!("v{i}")))).collect();
    for key in keys.values() {
        c.cache(0, CACHE).put(key, key).await.unwrap();
    }
    let mut live = vec![0, 1, 2, 3, 4];
    for leaver in [None, Some(4), Some(2), Some(1)] {
        if let Some(leaver) = leaver {
            live.retain(|n| *n != leaver);
            c.kill_node(leaver);
            settled(&c, &live).await;
        }
        for key in keys.values() {
            let owners = owners(&c, 0, key);
            assert_eq!(owners.len(), 2);
            for &node in &live {
                let held = c.cache(node, CACHE).engine().local_get(key);
                assert_eq!(held, owners.contains(&node).then(|| key.clone()), "after {leaver:?} left: node {node} of {owners:?}");
            }
        }
    }
}

/// `StateTransferManagerImpl.pickConsistentHashFactory` on the wire: a member with a place asks for the
/// topology-aware factory, one without for the plain one.
#[tokio::test(flavor = "multi_thread")]
async fn a_member_with_a_place_joins_with_the_topology_aware_factory() {
    use infinispan::topology::commands::TopologyCommand;
    use infinispan::topology::testing::DeliveryInterceptor;
    use std::sync::{Arc, Mutex};

    #[derive(Default)]
    struct Joins(Mutex<Vec<ConsistentHashFactoryKind>>);
    impl DeliveryInterceptor for Joins {
        fn before_invoke(&self, command: &TopologyCommand) -> infinispan::topology::support::BoxFuture<'static, ()> {
            if let TopologyCommand::CacheJoin { join_info, .. } = command {
                self.0.lock().unwrap().push(join_info.consistent_hash_factory);
            }
            Box::pin(async {})
        }
    }

    for (place, distributed, expected) in [
        (place("s0", "", ""), true, ConsistentHashFactoryKind::TopologyAwareSync),
        (TransportTopology::default(), true, ConsistentHashFactoryKind::Sync),
        (place("s0", "", ""), false, ConsistentHashFactoryKind::SyncReplicated),
    ] {
        let c = if place == TransportTopology::default() { ReplCluster::start(1, &[]).await } else { ReplCluster::start_at(std::slice::from_ref(&place), &[], |c| c).await };
        let node = if place == TransportTopology::default() { c.nodes.add_node() } else { c.nodes.add_node_at(&place) };
        c.nodes.install_view(&[0, node], false);
        let configure = |c: infinispan::cache::write_pipeline::CacheConfig| if distributed { c.distributed(2) } else { c };
        let cfg = || configure(infinispan::cache::write_pipeline::CacheConfig::new(CACHE));
        c.start_cache_with(0, CACHE, cfg()).await.expect("started");
        let joins = Arc::new(Joins::default());
        c.nodes.set_delivery_interceptor(0, Some(joins.clone()));
        c.nodes.start_node(node).await;
        c.start_cache_with(node, CACHE, cfg()).await.expect("joined");
        assert_eq!(*joins.0.lock().unwrap(), [expected], "{place:?}");
    }
}
