//! Members and capacity factors in the text form of tests/vectors/dist_*.hex.

use infinispan::ch::address::{Address, CapacityFactors};
use infinispan::ch::default_consistent_hash::DefaultConsistentHash;
use jgroups::wire::address::Address as JAddress;

/// `u:msb:lsb`, `p:msb:lsb` or `t:msb:lsb:site:rack:machine` (`-` for an absent id).
pub fn member(s: &str) -> Address {
    let p: Vec<&str> = s.split(':').collect();
    let (msb, lsb): (i64, i64) = (p[1].parse().unwrap(), p[2].parse().unwrap());
    match p[0] {
        "u" => Address::uuid(msb, lsb),
        "p" => Address::Persistent { msb, lsb },
        "t" => {
            let entries = ["site-id", "rack-id", "machine-id"]
                .iter()
                .zip(&p[3..])
                .filter(|(_, v)| **v != "-")
                .map(|(k, v)| (k.as_bytes().to_vec(), v.as_bytes().to_vec()))
                .collect();
            Address::JGroups(JAddress::ExtendedUuid { most_sig_bits: msb, least_sig_bits: lsb, flags: 0, entries })
        }
        other => panic!("unknown member kind {other}"),
    }
}

pub fn members(s: &str) -> Vec<Address> {
    s.split(',').map(member).collect()
}

pub fn capacity(members: &[Address], s: &str) -> Option<CapacityFactors> {
    (s != "-").then(|| {
        let mut cf = CapacityFactors::default();
        for (a, f) in members.iter().zip(s.split(',')) {
            cf.put(a.clone(), f.parse().unwrap());
        }
        cf
    })
}

/// Per segment the owners as indices into `pool`, as the generator writes them.
#[allow(dead_code)] // not every test that reads the members compares owners
pub fn owners(ch: &DefaultConsistentHash, pool: &[Address]) -> String {
    (0..ch.num_segments())
        .map(|s| {
            ch.locate_owners_for_segment(s)
                .iter()
                .map(|o| pool.iter().position(|m| m == o).unwrap().to_string())
                .collect::<Vec<_>>()
                .join(".")
        })
        .collect::<Vec<_>>()
        .join(" ")
}

pub fn vector_lines(name: &str) -> Vec<Vec<String>> {
    let path = format!("{}/tests/vectors/{name}", env!("CARGO_MANIFEST_DIR"));
    std::fs::read_to_string(path).unwrap().lines().map(|l| l.split('\t').map(str::to_owned).collect()).collect()
}
