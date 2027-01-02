//! The member list, the join info and the topology are other nodes' to write: no value of them may panic a node or
//! leave its segment placement running for ever.

mod common;

use common::unhex;
use infinispan::ch::address::Address;
use infinispan::topology::messages::ConsistentHashFactoryKind::{SyncReplicated};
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
