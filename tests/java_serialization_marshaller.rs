//! Upstream `JavaSerializationMarshallerTest`: the streams a real JDK writes for its scenarios
//! (tests/vectors/marshaller_values.hex, `java:` lines) decode and re-encode byte for byte. Arrays other than
//! `byte[]` are not decoded yet.

mod common;

use common::*;
use infinispan::marshall::java_serial::{decode_one, encode_one};

fn check(names: &[&str]) {
    let vectors = vector_lines("marshaller_values.hex");
    for name in names {
        let label = format!("java:{name}");
        let line = vectors.iter().find(|l| l[0] == label).unwrap_or_else(|| panic!("no vector {label}"));
        let value = decode_one(&unhex(&line[1])).unwrap_or_else(|e| panic!("{label}: {e}"));
        assert_eq!(hex(&encode_one(&value)), line[1], "{label}");
    }
}

#[test]
fn byte_array() {
    check(&["byte-array"]);
}

#[test]
fn boxed_primitives() {
    check(&["Byte", "Short", "Integer", "Long", "Float", "Double", "Character", "String"]);
}

#[test]
fn math() {
    check(&["BigDecimal", "BigInteger"]);
}

#[test]
fn date() {
    check(&["Instant"]);
}
