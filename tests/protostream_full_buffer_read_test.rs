//! ProtoStream's `core/src/test/java/org/infinispan/protostream/impl/FullBufferReadTest.java`: a codec is handed
//! exactly the bytes of its message. The port has no `fullBufferArray` call, whose stream form and misuse the other
//! two methods test.

mod protostream_support;

use infinispan::protostream::Message;
use protostream_support::{X, unwrap, upstream};

#[test]
fn test_full_array_marshaller() {
    let x = X {
        f1: Some(1234),
        f2: Some(4321),
    };
    let bytes = x.to_value().unwrap().to_bytes();
    assert_eq!(bytes, upstream("x_two_fields.wrapped"));
    assert_eq!(unwrap(&bytes, X::TYPE), [8, 0xd2, 9, 16, 0xe1, 33]);
}
