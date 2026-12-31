//! ProtoStream's `core/src/test/java/org/infinispan/protostream/impl/UnknownFieldSetImplTest.java`. Its
//! `testSerializationRoundtrip` (Java serialization of the set) has no counterpart here.

mod protostream_support;

use infinispan::protostream::{Message, TagReader, TagWriter, UnknownFieldSet};
use protostream_support::User;

#[test]
fn test_protobuf_roundtrip() {
    let bytes = User::new(1, "John", "Batman").to_bytes().unwrap();
    let mut set = UnknownFieldSet::default();
    set.read_all_fields(&mut TagReader::new(&bytes)).unwrap();
    let mut w = TagWriter::new();
    set.write_to(&mut w);
    assert_eq!(w.into_bytes(), bytes);
}
