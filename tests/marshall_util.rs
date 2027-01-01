//! Upstream `MarshallUtilTest`: the variable-length size, enum ordinal and UUID encodings.

use infinispan::marshall::marshall_util::*;
use infinispan::marshall::primitives::{ByteReader, ByteWriter};

const NR_RANDOM: usize = 1000;

/// A fixed-seed xorshift: the upstream test draws random values, here the same ones every run.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

/// Writes `value`, reads it back and checks that nothing is left; returns what was read and the length.
fn size_round_trip(value: i32) -> (i32, usize) {
    let mut w = ByteWriter::new();
    marshall_size(&mut w, value);
    let bytes = w.into_bytes();
    let mut r = ByteReader::new(&bytes);
    let read = unmarshall_size(&mut r).unwrap();
    assert_eq!(r.remaining(), 0, "{value}");
    (read, bytes.len())
}

#[test]
fn positive_range() {
    let check = |value, expected| assert_eq!(size_round_trip(value), (value, expected), "{value}");
    check(0, 1);
    for (min, max, expected) in [
        (1, 1 << 6, 1),
        (1 << 6, 1 << 13, 2),
        (1 << 13, 1 << 20, 3),
        (1 << 20, 1 << 27, 4),
        (1 << 27, i32::MAX, 5),
    ] {
        let mut value: i32 = min;
        while value > 0 && value < max {
            check(value, expected);
            value = value.wrapping_shl(1);
        }
    }
    check(i32::MAX, 5);
}

#[test]
fn negative_range() {
    for shift in 0..31 {
        assert_eq!(size_round_trip(-(1 << shift)), (-1, 1));
    }
    assert_eq!(size_round_trip(i32::MIN), (-1, 1));
}

#[test]
fn random_positive_and_negative_ints() {
    let mut random = Random(0x9e37_79b9_7f4a_7c15);
    for _ in 0..NR_RANDOM {
        let value = (random.next() as i32 & i32::MAX).max(1);
        assert_eq!(size_round_trip(value).0, value);
        assert_eq!(size_round_trip(-value).0, -1);
    }
}

#[test]
fn enum_ordinals() {
    for ordinal in [None, Some(0), Some(1), Some(2)] {
        let mut w = ByteWriter::new();
        marshall_enum_ordinal(&mut w, ordinal);
        let bytes = w.into_bytes();
        let mut r = ByteReader::new(&bytes);
        assert_eq!(unmarshall_enum_ordinal(&mut r).unwrap(), ordinal);
        assert_eq!(r.remaining(), 0);
    }
}

#[test]
fn uuids() {
    let mut random = Random(0x2545_f491_4f6c_dd1d);
    let round_trip = |uuid, check_null| {
        let mut w = ByteWriter::new();
        marshall_uuid(&mut w, uuid, check_null);
        let bytes = w.into_bytes();
        let mut r = ByteReader::new(&bytes);
        assert_eq!(unmarshall_uuid(&mut r, check_null).unwrap(), uuid);
        assert_eq!(r.remaining(), 0);
    };
    round_trip(None, true);
    for _ in 0..NR_RANDOM {
        let uuid = (u128::from(random.next()) << 64) | u128::from(random.next());
        round_trip(Some(uuid), false);
        round_trip(Some(uuid), true);
    }
}
