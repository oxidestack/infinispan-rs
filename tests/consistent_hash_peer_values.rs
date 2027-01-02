//! The member list, the join info and the topology are other nodes' to write: no value of them may panic a node or
//! leave its segment placement running for ever.

mod common;

use std::sync::mpsc;
use std::sync::Arc;
use std::time::Duration;

use common::st_env::{Answer, MockEnv};
use common::unhex;
use infinispan::ch::address::{Address, CapacityFactors};
use infinispan::ch::replicated_consistent_hash::ReplicatedConsistentHash;
use infinispan::statetransfer::commit_manager::CommitManager;
use infinispan::statetransfer::consumer::StateConsumer;
use infinispan::statetransfer::lock::{DistributionManager, StateTransferLock};
use infinispan::topology::cache_topology::{CacheTopology, ConsistentHash, Phase};
use infinispan::topology::messages::ConsistentHashFactoryKind::{Replicated, SyncReplicated};
use infinispan::topology::messages::{CacheJoinInfo, CacheMode};
use infinispan::topology::wire::{ObjectInput, ObjectOutput};
use jgroups::wire::address::try_read_address;
use jgroups::wire::stream::WireReader;

/// A view member as `Util.writeAddress` puts it on the wire, here an `IpAddress`.
fn view_member(hex: &str) -> Address {
    let bytes = unhex(&format!("10{hex}"));
    Address::JGroups(try_read_address(&mut WireReader::new(&bytes)).unwrap().unwrap())
}

// `new JGroupsAddress(new IpAddress(host, port)).hashCode()`, recorded from the jars of Infinispan 14.0.35.Final and
// JGroups 5.2.28.Final.
#[test]
fn an_ip_address_member_hashes_as_java_hashes_it() {
    for (host, scope_id, port, java) in [
        ("127.0.0.1", 0, 7800u16, 2130714233),
        ("10.1.2.3", 0, 65535, 167903746),
        ("255.255.255.255", 0, 65535, 65534),
        ("127.255.255.255", 0, 7800, -2147475849),
        ("0.0.0.0", 0, 0, 0),
        ("::1", 0, 7800, 7801),
        ("fe80::1ff:fe23:4567:890a", 0, 65535, 1139181356),
        ("fe80::8000:80ff:ffff:ffff", 5, 7800, 2088672630),
    ] {
        let address = Address::JGroups(jgroups::wire::address::Address::IpAddress { ip: host.parse().unwrap(), scope_id, port });
        assert_eq!(address.hash_code(), java, "{host}:{port}");
    }
}

// The hash of the two members is `SyncReplicatedConsistentHashFactory`'s of Infinispan 14.0.35.Final for
// `127.0.0.1:7800` and `10.1.2.3:65535`.
#[test]
fn ip_address_members_of_a_view_own_segments_as_in_java() {
    let members = [view_member("047f0000011e78"), view_member("040a010203ffff")];
    let ch = SyncReplicated.create(2, 16, &members, None).unwrap();
    let primaries: String = (0..16)
        .map(|s| if ch.locate_owners_for_segment(s)[0] == members[0] { '0' } else { '1' })
        .collect();
    assert_eq!(primaries, "1111000000001111");
}

/// `capacity_factor` as the coordinator reads it off a joiner's `CacheJoinInfo`.
fn joined_with(capacity_factor: f32) -> f32 {
    let info = CacheJoinInfo {
        consistent_hash_factory: SyncReplicated,
        num_segments: 16,
        num_owners: 2,
        timeout: 1000,
        cache_mode: CacheMode::ReplSync,
        capacity_factor,
        persistent_uuid: None,
        persistent_state_checksum: None,
    };
    let mut o = ObjectOutput::new();
    o.write_cache_join_info(Some(&info));
    ObjectInput::new(&o.into_bytes()).read_cache_join_info().unwrap().unwrap().capacity_factor
}

// Java 14.0.35.Final never ends its placement for [inf, inf], [MAX, MAX] and [1, NaN] (no answer in 10 s), and
// refuses [1, inf].
#[test]
fn a_capacity_factor_without_a_finite_share_is_an_error() {
    for factors in [[f32::INFINITY, f32::INFINITY], [f32::MAX, f32::MAX], [1.0, f32::INFINITY], [1.0, f32::NAN]] {
        let (done, answer) = mpsc::channel();
        // on its own thread: the placement of segments must end, not only answer
        std::thread::spawn(move || {
            let members = vec![Address::uuid(1, 1), Address::uuid(2, 2)];
            let cf = CapacityFactors(members.iter().cloned().zip(factors.map(joined_with)).collect());
            let _ = done.send(SyncReplicated.create(2, 16, &members, Some(&cf)).is_err());
        });
        assert_eq!(answer.recv_timeout(Duration::from_secs(10)), Ok(true), "{factors:?}");
    }
}

/// `ch` as the next node reads it.
fn received(ch: &ReplicatedConsistentHash) -> ConsistentHash {
    let mut o = ObjectOutput::new();
    o.write_replicated_consistent_hash(ch);
    ConsistentHash::Replicated(ObjectInput::new(&o.into_bytes()).read_replicated_consistent_hash().unwrap())
}

// A member without capacity that owns nothing is the "most used" node of the round robin factory, and has no segment
// to give away. Java 14.0.35.Final throws a `NullPointerException` here.
#[test]
fn a_rebalance_of_an_unbalanced_hash_with_a_node_without_capacity_does_not_panic() {
    let members: Vec<Address> = (1..5).map(|n| Address::uuid(n, n)).collect();
    let cf = CapacityFactors(members.iter().cloned().zip([1.0, 1.0, 0.0, 1.0]).collect());
    let base = ReplicatedConsistentHash::new(members.clone(), Some(&cf), vec![members[2].clone()], vec![0, 0, 3, 3, 3, 3, 3, 3]);
    let balanced = Replicated.rebalance(&received(&base)).unwrap();
    assert_eq!(balanced.as_replicated().primary_owners(), [0, 0, 1, 1, 3, 3, 3, 3]);
}

// The coordinator writes the topology: its current hash may have fewer segments than its write hash.
#[tokio::test(flavor = "multi_thread")]
async fn a_topology_whose_hashes_differ_in_segments_does_not_panic_the_state_consumer() {
    let all: Vec<Address> = (1..5).map(|n| Address::uuid(n, n)).collect();
    let current = &all[..3];
    let old = SyncReplicated.create(2, 40, current, None).unwrap();
    let short = SyncReplicated.create(2, 4, current, None).unwrap();
    let new = SyncReplicated.create(2, 40, &all, None).unwrap();
    let topology = CacheTopology::new(
        2,
        2,
        false,
        Some(short),
        Some(new.clone()),
        Some(new),
        Phase::ReadOldWriteAll,
        all.clone(),
        None,
    )
    .unwrap();
    let mut o = ObjectOutput::new();
    o.write_cache_topology(Some(&topology));
    let topology = ObjectInput::new(&o.into_bytes()).read_cache_topology().unwrap().unwrap();

    let env = MockEnv::new(all[3].clone(), Answer::Successful);
    let consumer = StateConsumer::new(env, "c", 40, Duration::from_secs(30), Arc::new(CommitManager::new()), DistributionManager::new(), Arc::new(StateTransferLock::new()));
    let joined = CacheTopology::new(1, 1, false, Some(old), None, None, Phase::NoRebalance, current.to_vec(), None).unwrap();
    drop(consumer.on_topology_update(joined, false));
    drop(consumer.on_topology_update(topology, true));
    // the segments the current hash has are asked for, the others have no owner to ask
    assert_eq!(consumer.inflight_request_count(), 4);
}
