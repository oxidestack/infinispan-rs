//! `org.infinispan.remoting.transport.Address` as the consistent hash sees it: a
//! `JGroupsAddress` wrapping a JGroups address, or a `PersistentUUID`.

use super::java_util::{HashMapInit, hash_map_iteration_order, uuid_hash_code};
use jgroups::wire::address::Address as JAddress;
use std::net::IpAddr;

/// A node's address: a JGroups address or a persistent UUID.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Address {
    /// `JGroupsAddress` (`remoting/transport/jgroups/JGroupsAddress.java`).
    JGroups(JAddress),
    /// `PersistentUUID` (`topology/PersistentUUID.java`): a `java.util.UUID` with value equality.
    Persistent {
        /// The high 64 bits.
        msb: i64,
        /// The low 64 bits.
        lsb: i64,
    },
}

impl Address {
    /// A JGroups UUID address from its two halves.
    pub fn uuid(msb: i64, lsb: i64) -> Self {
        Address::JGroups(JAddress::uuid(msb, lsb))
    }

    /// `(mostSigBits, leastSigBits)` for the UUID-shaped addresses `SyncConsistentHashFactory.nodeHash`
    /// feeds to MurmurHash3 (`jgroups UUID` and `ExtendedUUID` are `instanceof UUID`).
    pub fn uuid_bits(&self) -> Option<(i64, i64)> {
        match self {
            Address::JGroups(JAddress::Uuid { most_sig_bits, least_sig_bits })
            | Address::JGroups(JAddress::ExtendedUuid { most_sig_bits, least_sig_bits, .. }) => {
                Some((*most_sig_bits, *least_sig_bits))
            }
            Address::JGroups(JAddress::IpAddress { .. } | JAddress::IpAddressNoHost { .. }) => None,
            Address::Persistent { msb, lsb } => Some((*msb, *lsb)),
        }
    }

    /// The site, rack and machine ids of a topology-aware address (`JGroupsTopologyAwareAddress`,
    /// which wraps an `ExtendedUUID`), each absent when unset; `None` for any other address.
    pub fn topology_ids(&self) -> Option<[Option<&[u8]>; 3]> {
        let Address::JGroups(JAddress::ExtendedUuid { entries, .. }) = self else { return None };
        let get = |key: &[u8]| entries.iter().find(|(k, _)| k == key).map(|(_, v)| v.as_slice());
        Some([get(b"site-id"), get(b"rack-id"), get(b"machine-id")])
    }

    /// `Address.hashCode()`. `org.jgroups.util.UUID.hashCode` (`UUID.java:168`) and
    /// `java.util.UUID.hashCode` differ: the former mixes the halves with `>> 32` on both, the
    /// latter XORs them first.
    ///
    /// An `IpAddress` hashes to `InetAddress.hashCode()` plus its port, and to its port alone without a host
    /// (`IpAddress.hashCode`). A member is a `UUID` in every shipped stack, but a view is a peer's to write.
    pub fn hash_code(&self) -> i32 {
        match self {
            Address::JGroups(JAddress::Uuid { most_sig_bits: m, least_sig_bits: l })
            | Address::JGroups(JAddress::ExtendedUuid { most_sig_bits: m, least_sig_bits: l, .. }) => {
                ((m >> 32) ^ m ^ (l >> 32) ^ l) as i32
            }
            Address::JGroups(JAddress::IpAddressNoHost { port }) => i32::from(*port),
            Address::JGroups(JAddress::IpAddress { ip, port, .. }) => inet_address_hash_code(ip).wrapping_add(i32::from(*port)),
            Address::Persistent { msb, lsb } => uuid_hash_code(*msb, *lsb),
        }
    }
}

/// `InetAddress.hashCode()`: an IPv4 address as a big-endian `int`; for IPv6 the sum of its four words, each
/// built from signed bytes (`component = (component << 8) + byte`). The scope id takes no part.
fn inet_address_hash_code(ip: &IpAddr) -> i32 {
    match ip {
        IpAddr::V4(v4) => i32::from_be_bytes(v4.octets()),
        IpAddr::V6(v6) => v6.octets().as_chunks::<4>().0.iter().fold(0i32, |hash, word| {
            hash.wrapping_add(word.iter().fold(0i32, |c, &b| c.wrapping_shl(8).wrapping_add(i32::from(b as i8))))
        }),
    }
}

/// `Map<Address, Float>` with Java's `Map.equals`/`get` semantics over an insertion-ordered list.
#[derive(Debug, Clone, Default)]
pub struct CapacityFactors(pub Vec<(Address, f32)>);

impl CapacityFactors {
    /// A `HashMap` built with `init` by putting `entries` in order; entries are stored in the map's
    /// Java iteration order (see [`hash_map_iteration_order`]).
    pub fn java_hash_map(entries: Vec<(Address, f32)>, init: HashMapInit) -> Self {
        let hashes: Vec<i32> = entries.iter().map(|(a, _)| a.hash_code()).collect();
        let order = hash_map_iteration_order(&hashes, init);
        CapacityFactors(order.into_iter().map(|i| entries[i].clone()).collect())
    }

    /// The capacity factor of `a`.
    pub fn get(&self, a: &Address) -> Option<f32> {
        self.0.iter().find(|(k, _)| k == a).map(|(_, v)| *v)
    }

    /// Sets the capacity factor of `a`, appending it if new.
    pub fn put(&mut self, a: Address, v: f32) {
        if let Some(e) = self.0.iter_mut().find(|(k, _)| *k == a) {
            e.1 = v;
        } else {
            self.0.push((a, v));
        }
    }

    /// The number of members.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether the map is empty.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl PartialEq for CapacityFactors {
    /// `AbstractMap.equals`: same size and every entry equal (`Float.equals`: bit-equal, NaN == NaN).
    fn eq(&self, other: &Self) -> bool {
        self.0.len() == other.0.len()
            && self.0.iter().all(|(k, v)| other.get(k).is_some_and(|o| o.to_bits() == v.to_bits()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // JGroups 5.3.16: `new IpAddress(port, false).hashCode()` is the port, which `JGroupsAddress` returns, and it is
    // no `UUID`, so `SyncConsistentHashFactory.nodeHash` takes the hash code.
    #[test]
    fn a_host_less_ip_address_hashes_to_its_port() {
        for port in [0u16, 5555, 65535] {
            let address = Address::JGroups(JAddress::IpAddressNoHost { port });
            assert_eq!(address.uuid_bits(), None);
            assert_eq!(address.hash_code(), i32::from(port));
        }
    }

    // JGroups 5.3.16 / Infinispan 15.0.19.Final: `new JGroupsAddress(new IpAddress(host, port)).hashCode()`, recorded
    // from the released jars.
    #[test]
    fn an_ip_address_with_a_host_hashes_as_java_hashes_it() {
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
            let address = Address::JGroups(JAddress::IpAddress { ip: host.parse().unwrap(), scope_id, port });
            assert_eq!(address.uuid_bits(), None);
            assert_eq!(address.hash_code(), java, "{host}:{port}");
        }
    }
}
