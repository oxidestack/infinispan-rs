//! The join information and topologies of a distributed cache against tests/vectors/dist_topology.hex, the bytes
//! of the unmodified Infinispan 15.0.19.Final classes: the hashes are built here through the factory kind a join
//! names and must marshal as Java's do.

mod common_dist;

use common_dist::{capacity, member, members, vector_lines};
use infinispan::ch::address::Address;
use infinispan::ch::default_consistent_hash::DefaultConsistentHash;
use infinispan::topology::cache_topology::{CacheTopology, ConsistentHash, Phase};
use infinispan::topology::messages::{CacheJoinInfo, ConsistentHashFactoryKind};
use infinispan::topology::wire::{ObjectInput, ObjectOutput};

fn kind(name: &str) -> ConsistentHashFactoryKind {
    match name {
        "default" => ConsistentHashFactoryKind::Default,
        "sync" => ConsistentHashFactoryKind::Sync,
        "topology" => ConsistentHashFactoryKind::TopologyAwareSync,
        other => panic!("unknown factory {other}"),
    }
}

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len()).step_by(2).map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap()).collect()
}

fn persistent(addresses: &[Address]) -> Vec<Address> {
    let uuid = |a: &Address| a.uuid_bits().unwrap();
    addresses.iter().map(|a| Address::Persistent { msb: uuid(a).0, lsb: uuid(a).1 }).collect()
}

#[test]
fn join_information_of_a_distributed_cache_matches_java() {
    let mut joins = 0;
    for f in vector_lines("dist_topology.hex").iter().filter(|f| f[0] == "join") {
        let bytes = unhex(&f[6]);
        let read = ObjectInput::new(&bytes).read_cache_join_info().unwrap().unwrap();
        let expected = CacheJoinInfo {
            consistent_hash_factory: kind(&f[1]),
            num_segments: f[2].parse().unwrap(),
            num_owners: f[3].parse().unwrap(),
            capacity_factor: f[4].parse().unwrap(),
            persistent_uuid: Some(member(&f[5])),
            ..read.clone()
        };
        assert_eq!(read, expected, "{}", f[1]);
        let mut out = ObjectOutput::new();
        out.write_cache_join_info(Some(&read));
        assert_eq!(out.into_bytes(), bytes, "{}", f[1]);
        joins += 1;
    }
    assert_eq!(joins, 3);
}

#[test]
fn the_factory_kind_of_a_join_builds_the_topologies_java_sends() {
    let mut topologies = 0;
    for f in vector_lines("dist_topology.hex").iter().filter(|f| f[0] == "topology") {
        let (factory, what) = (kind(&f[1]), format!("{} {} cf={}", f[1], f[2], f[4]));
        let all = members(&f[3]);
        let old = &all[..all.len() - 1];
        let cf = capacity(&all, &f[4]);
        let old_cf = cf.as_ref().map(|c| {
            let text: Vec<String> = old.iter().map(|a| c.get(a).unwrap().to_string()).collect();
            capacity(old, &text.join(",")).unwrap()
        });
        let current = factory.create(2, 16, old, old_cf.as_ref()).unwrap();
        let topology = match f[2].as_str() {
            "NO_REBALANCE" => CacheTopology::new(
                4,
                1,
                false,
                Some(current),
                None,
                None,
                Phase::NoRebalance,
                old.to_vec(),
                Some(persistent(old)),
            ),
            "READ_OLD_WRITE_ALL" => {
                let updated = factory.update_members(&current, &all, cf.as_ref()).unwrap();
                let pending = factory.rebalance(&updated).unwrap();
                let union = factory.union(&current, &pending).unwrap();
                CacheTopology::new(
                    5,
                    2,
                    false,
                    Some(current),
                    Some(pending),
                    Some(union),
                    Phase::ReadOldWriteAll,
                    all.clone(),
                    Some(persistent(&all)),
                )
            }
            other => panic!("unknown phase {other}"),
        }
        .unwrap();
        let bytes = unhex(&f[5]);
        let mut out = ObjectOutput::new();
        out.write_cache_topology(Some(&topology));
        assert_eq!(out.into_bytes(), bytes, "{what}");
        assert_eq!(ObjectInput::new(&bytes).read_cache_topology().unwrap().unwrap(), topology, "{what}");
        topologies += 1;
    }
    assert_eq!(topologies, 12);
}

#[test]
fn a_hash_that_cannot_come_from_a_cluster_is_refused() {
    let write = |ch: &DefaultConsistentHash| {
        let mut out = ObjectOutput::new();
        out.write_default_consistent_hash(ch);
        out.into_bytes()
    };
    let node = Address::Persistent { msb: 1, lsb: 2 };
    let persisted = DefaultConsistentHash::new(1, 1, std::slice::from_ref(&node), None, vec![vec![node.clone()]]);
    assert!(ObjectInput::new(&write(&persisted)).read_default_consistent_hash().is_err());

    // more segments than a segment set can hold
    let node = Address::uuid(1, 2);
    let segments = (1 << 20) + 1;
    let large = DefaultConsistentHash::new(1, segments, std::slice::from_ref(&node), None, vec![
        vec![node.clone()];
        segments as usize
    ]);
    assert!(ObjectInput::new(&write(&large)).read_default_consistent_hash().is_err());
}

#[test]
fn a_factory_refuses_the_hash_of_another_kind_of_cache() {
    let members = [Address::uuid(1, 2)];
    let replicated = ConsistentHashFactoryKind::SyncReplicated.create(2, 4, &members, None).unwrap();
    let distributed = ConsistentHashFactoryKind::Sync.create(2, 4, &members, None).unwrap();
    assert!(matches!(distributed, ConsistentHash::Distributed(_)));
    assert!(ConsistentHashFactoryKind::Sync.rebalance(&replicated).is_err());
    assert!(ConsistentHashFactoryKind::SyncReplicated.update_members(&distributed, &members, None).is_err());
    assert!(ConsistentHashFactoryKind::Sync.union(&distributed, &replicated).is_err());
    assert!(ConsistentHashFactoryKind::Sync.create(2, 4, &[], None).is_err());
}
