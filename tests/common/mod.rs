#![allow(dead_code)]
//! Shared helpers for the vector-driven integration tests.

use infinispan::ch::address::{Address, CapacityFactors};

pub fn unhex(s: &str) -> Vec<u8> {
    (0..s.len() / 2).map(|i| u8::from_str_radix(&s[2 * i..2 * i + 2], 16).unwrap()).collect()
}

pub fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

pub fn parse_members(s: &str) -> Vec<Address> {
    if s.is_empty() {
        return Vec::new();
    }
    s.split(',')
        .map(|p| {
            let (m, l) = p.split_once(':').unwrap();
            Address::uuid(m.parse().unwrap(), l.parse().unwrap())
        })
        .collect()
}

pub fn parse_cf(members: &[Address], s: &str) -> Option<CapacityFactors> {
    if s == "-" {
        return None;
    }
    let mut cf = CapacityFactors::default();
    for (a, f) in members.iter().zip(s.split(',')) {
        cf.put(a.clone(), f.parse().unwrap());
    }
    Some(cf)
}

pub fn vector_lines(name: &str) -> Vec<Vec<String>> {
    let path = format!("{}/tests/vectors/{name}", env!("CARGO_MANIFEST_DIR"));
    std::fs::read_to_string(path).unwrap().lines().map(|l| l.split('\t').map(String::from).collect()).collect()
}

/// Mirrors `gen.Marshal.member(int)`.
pub fn member(i: i64) -> Address {
    let msb = 0x6a09e667f3bcc908u64.wrapping_mul((i + 1) as u64) ^ (0x243f6a8885a308d3u64 >> i);
    let lsb = 0xbb67ae8584caa73bu64.wrapping_mul((i + 3) as u64).wrapping_add(i as u64);
    Address::uuid(msb as i64, lsb as i64)
}

pub fn members_n(n: i64) -> Vec<Address> {
    (0..n).map(member).collect()
}
pub mod cluster_listener;
pub mod repl;
pub mod st_env;
pub mod scenarios;

/// A Java node writes a consistent hash's capacity map in an order its JVM picks at random: sorts the entries of
/// every such map (`ID_INTERNAL` `MAPS` `HASHMAP`, size, then a back-referenced address and a `Float` each), so
/// that bytes built here can be compared with a Java node's exactly. A back-reference adds nothing to the
/// reference table, so an entry's bytes do not depend on its position.
pub fn canonical_maps(bytes: &[u8]) -> Vec<u8> {
    const ENTRY: usize = 10;
    let mut out = bytes.to_vec();
    let mut i = 0;
    while i + 4 <= out.len() {
        let n = out[i + 3] as usize;
        let is_entry = |e: &[u8]| e[..3] == [2, 20, 2] && e[4..6] == [1, 20];
        let entries = out.get(i + 4..i + 4 + n * ENTRY);
        if out[i..i + 3] == [2, 1, 0] && entries.is_some_and(|e| e.chunks(ENTRY).all(is_entry)) {
            let range = i + 4..i + 4 + n * ENTRY;
            let mut sorted: Vec<Vec<u8>> = out[range.clone()].chunks(ENTRY).map(<[u8]>::to_vec).collect();
            sorted.sort();
            out[range.clone()].copy_from_slice(&sorted.concat());
            i = range.end;
        } else {
            i += 1;
        }
    }
    out
}
