//! The distributed consistent hash against tests/vectors/dist_*.hex, the output of the unmodified
//! Infinispan 15.0.19.Final classes (upstream-tools/generate-distribution-vectors.sh): segment owners of
//! the three factories, the marshalled hash, and key segments.

mod common_dist;

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

use common_dist::{capacity, member, members, owners, vector_lines};
use infinispan::ch::address::{Address, CapacityFactors};
use infinispan::ch::default_consistent_hash::DefaultConsistentHash;
use infinispan::ch::hash_function_partitioner::HashFunctionPartitioner;
use infinispan::ch::key_partitioner::{
    GroupManager, Grouper, GroupingPartitioner, JavaKey, KeyPartitioner,
};
use infinispan::ch::murmur_hash3::{HashKey, hash_int, hash_str, hash_string};
use infinispan::ch::{
    default_consistent_hash_factory as default_factory, sync_consistent_hash_factory as sync,
    topology_aware_sync_consistent_hash_factory as topology,
};
use infinispan::commands::object::UserValue;
use infinispan::marshall::schema::Schema;
use infinispan::protostream::types::Uuid;
use infinispan::topology::wire::{ObjectInput, ObjectOutput};

type Create = fn(i32, i32, &[Address], Option<&CapacityFactors>) -> Result<DefaultConsistentHash, String>;
type Update =
    fn(&DefaultConsistentHash, &[Address], Option<&CapacityFactors>) -> Result<DefaultConsistentHash, String>;
type Rebalance = fn(&DefaultConsistentHash) -> Result<DefaultConsistentHash, String>;
type Union = fn(&DefaultConsistentHash, &DefaultConsistentHash) -> Result<DefaultConsistentHash, String>;

fn factory(kind: &str) -> (Create, Update, Rebalance, Union) {
    match kind {
        "sync" => (sync::create, sync::update_members, sync::rebalance, sync::union),
        "topology" => (topology::create, topology::update_members, topology::rebalance, topology::union),
        "default" => (
            default_factory::create,
            default_factory::update_members,
            default_factory::rebalance,
            default_factory::union,
        ),
        other => panic!("unknown factory {other}"),
    }
}

#[test]
fn owners_of_every_factory_through_member_changes_match_java() {
    let mut pools = HashMap::new();
    let mut hashes: HashMap<String, usize> = HashMap::new();
    for f in vector_lines("dist_ch.hex") {
        if f[0] == "pool" {
            pools.insert(f[1].clone(), members(&f[2]));
            continue;
        }
        let (kind, pool) = (f[1].as_str(), &pools[&f[2]]);
        let (create, update, rebalance, union) = factory(kind);
        let (num_owners, segments): (i32, i32) = (f[3].parse().unwrap(), f[4].parse().unwrap());
        let what = format!("{kind} {} owners={num_owners} segments={segments} {}", f[2], f[5]);
        let mut current: Option<DefaultConsistentHash> = None;
        for (step, expected) in f[5].split('|').zip(f[6].split('|')) {
            let (indices, cf) = step.split_once(';').unwrap();
            let nodes: Vec<Address> = indices.split(',').map(|i| pool[i.parse::<usize>().unwrap()].clone()).collect();
            let cf = capacity(&nodes, cf);
            current = Some(match current {
                None => {
                    let ch = create(num_owners, segments, &nodes, cf.as_ref()).unwrap();
                    assert_eq!(owners(&ch, pool), expected, "create: {what}");
                    *hashes.entry(kind.into()).or_default() += 1;
                    ch
                }
                Some(previous) => {
                    let mut want = expected.split('/');
                    let updated = update(&previous, &nodes, cf.as_ref()).unwrap();
                    assert_eq!(owners(&updated, pool), want.next().unwrap(), "updateMembers to {step}: {what}");
                    let balanced = rebalance(&updated).unwrap();
                    assert_eq!(owners(&balanced, pool), want.next().unwrap(), "rebalance at {step}: {what}");
                    let both = union(&previous, &updated).unwrap();
                    assert_eq!(owners(&both, pool), want.next().unwrap(), "union at {step}: {what}");
                    *hashes.entry(kind.into()).or_default() += 3;
                    balanced
                }
            });
        }
    }
    assert!(hashes["sync"] > 500 && hashes["topology"] > 500 && hashes["default"] > 500, "{hashes:?}");
}

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len()).step_by(2).map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap()).collect()
}

#[test]
fn the_marshalled_hash_matches_java_and_reads_back() {
    let (mut hashes, mut addresses, mut pairs) = (0, 0, 0);
    let mut same = None;
    for f in vector_lines("dist_wire.hex") {
        match f[0].as_str() {
            "address" => {
                let (address, bytes) = (member(&f[1]), unhex(&f[2]));
                let mut out = ObjectOutput::new();
                out.write_address(&address);
                assert_eq!(out.into_bytes(), bytes, "{}", f[1]);
                assert_eq!(ObjectInput::new(&bytes).read_address().unwrap(), address, "{}", f[1]);
                addresses += 1;
            }
            "ch" => {
                let nodes = members(&f[2]);
                let cf = capacity(&nodes, &f[3]);
                let num_owners: i32 = f[4].parse().unwrap();
                let segment_owners = f[5]
                    .split(' ')
                    .map(|s| s.split('.').map(|i| nodes[i.parse::<usize>().unwrap()].clone()).collect())
                    .collect::<Vec<Vec<_>>>();
                let segments = segment_owners.len() as i32;
                let ch = DefaultConsistentHash::new(num_owners, segments, &nodes, cf.as_ref(), segment_owners);
                let bytes = unhex(&f[6]);
                let mut out = ObjectOutput::new();
                out.write_default_consistent_hash(&ch);
                assert_eq!(out.into_bytes(), bytes, "{}", f[1]);
                // Java can write a hash over PersistentUUIDs, which no topology carries: this port refuses to read
                // one, as it does for a replicated hash.
                if f[1] == "persistent" {
                    assert!(ObjectInput::new(&bytes).read_default_consistent_hash().is_err());
                    hashes += 1;
                    continue;
                }
                let read = ObjectInput::new(&bytes).read_default_consistent_hash().unwrap();
                assert_eq!(read, ch, "{}", f[1]);
                assert_eq!(read.capacity_factors(), cf, "{}", f[1]);
                // A routing table cut short, or an owner index past the members, is an error.
                assert!(ObjectInput::new(&bytes[..bytes.len() - 1]).read_default_consistent_hash().is_err());
                let mut bad = bytes.clone();
                bad[bytes.len() - 1] = nodes.len() as u8;
                assert!(ObjectInput::new(&bad).read_default_consistent_hash().is_err());
                if f[1] == "sync" {
                    same = Some(ch);
                }
                hashes += 1;
            }
            "pair" => {
                // `ArrayList` of one hash twice: each element is a session of its own, so no back-reference.
                let ch = same.as_ref().expect("the sync vector comes first");
                let mut one = ObjectOutput::new();
                one.write_default_consistent_hash(ch);
                let one = one.into_bytes();
                let bytes = unhex(&f[2]);
                assert_eq!(bytes[bytes.len() - one.len()..], one[..]);
                assert_eq!(bytes[bytes.len() - 2 * one.len()..bytes.len() - one.len()], one[..]);
                pairs += 1;
            }
            other => panic!("unknown kind {other}"),
        }
    }
    assert_eq!((addresses, hashes, pairs), (4, 6, 1));
}

/// The groupers of the generator (`DistKeyVectorGen`).
struct PrefixGrouper;

impl Grouper<str> for PrefixGrouper {
    fn compute_group<'a>(&self, key: &'a str, group: Option<Cow<'a, str>>) -> Option<Cow<'a, str>> {
        key.split_once('/').map(|(first, _)| Cow::Borrowed(first)).or(group)
    }
}

struct Annotated {
    group: String,
    hash: i32,
}

impl JavaKey for Annotated {
    fn murmur_hash(&self) -> i32 {
        hash_int(self.hash)
    }

    fn group(&self) -> Option<Cow<'_, str>> {
        Some(Cow::Borrowed(&self.group))
    }
}

struct SuffixGrouper;

impl Grouper<Annotated> for SuffixGrouper {
    fn compute_group<'a>(&self, key: &'a Annotated, group: Option<Cow<'a, str>>) -> Option<Cow<'a, str>> {
        if key.hash < 0 {
            None
        } else if key.hash % 2 == 0 {
            group
        } else {
            group.map(|g| Cow::Owned(format!("{g}!")))
        }
    }
}

const SEGMENTS: [i32; 5] = [1, 7, 60, 256, 1000];

fn segments<K: JavaKey + ?Sized>(key: &K) -> String {
    SEGMENTS.map(|n| HashFunctionPartitioner::new(n).unwrap().segment(key).to_string()).join(",")
}

#[test]
fn key_segments_match_java() {
    let text = |hex: &str| String::from_utf8(unhex(hex)).unwrap();
    let mut counts: HashMap<String, usize> = HashMap::new();
    for f in vector_lines("dist_keys.hex") {
        let (kind, value) = (f[0].as_str(), f[1].as_str());
        let got = match kind {
            "string" => {
                let s = text(value);
                let units: Vec<u16> = s.encode_utf16().collect();
                assert_eq!(hash_str(&s), hash_string(&units), "{value}");
                segments(s.as_str())
            }
            "bytes" => segments(unhex(value).as_slice()),
            "longs" => {
                let longs: Vec<i64> = value.split(',').map(|v| v.parse().unwrap()).collect();
                segments(longs.as_slice())
            }
            "int" => segments(&value.parse::<i32>().unwrap()),
            "hashcode" => segments(&HashKey::JavaHashCode(value.parse().unwrap())),
            "long" => segments(&value.parse::<i64>().unwrap()),
            // java.util.UUID.hashCode, of the protostream type itself and as a cache's schema resolves it
            "uuid" => {
                let (msb, lsb) = value.split_once(',').unwrap();
                let uuid = Uuid {
                    most_significant_bits: msb.parse::<i64>().unwrap() as u64,
                    least_significant_bits: lsb.parse::<i64>().unwrap() as u64,
                };
                let user = UserValue::of(&uuid).unwrap();
                let hash = Schema::default().java_hash_code(&user).unwrap();
                assert_eq!(segments(&HashKey::JavaHashCode(hash)), segments(&uuid), "{value}");
                segments(&uuid)
            }
            "boolean" => segments(&(value == "true")),
            "grouped-string" => {
                let key = text(value);
                SEGMENTS
                    .map(|n| {
                        let groups = GroupManager::<str>::new(vec![Arc::new(PrefixGrouper)]);
                        let p = GroupingPartitioner::new(HashFunctionPartitioner::new(n).unwrap(), groups);
                        p.segment(key.as_str()).to_string()
                    })
                    .join(",")
            }
            "grouped-annotated" => {
                let (group, hash) = value.split_once(',').unwrap();
                let key = Annotated { group: text(group), hash: hash.parse().unwrap() };
                SEGMENTS
                    .map(|n| {
                        let groups = GroupManager::new(vec![Arc::new(SuffixGrouper) as Arc<dyn Grouper<_>>]);
                        let p = GroupingPartitioner::new(HashFunctionPartitioner::new(n).unwrap(), groups);
                        p.segment(&key).to_string()
                    })
                    .join(",")
            }
            other => panic!("unknown kind {other}"),
        };
        assert_eq!(got, f[2], "{kind} {value}");
        *counts.entry(kind.into()).or_default() += 1;
    }
    assert_eq!(counts.len(), 10, "{counts:?}");
}

#[test]
fn what_the_topology_aware_factory_cannot_place_is_an_error() {
    let plain = vec![Address::uuid(1, 2)];
    assert!(topology::create(2, 16, &plain, None).unwrap_err().ends_with("is not a topology aware address"));
}
