//! The codec cases of ProtoStream's `core/src/test/java/org/infinispan/protostream/ProtobufUtilTest.java`. The rest
//! of that class is canonical JSON and message-size computation, which are not ported.

mod protostream_support;

use infinispan::protostream::Message;
use infinispan::protostream::wrapped::Value;
use protostream_support::{Address, User};

fn user() -> User {
    let mut user = User::new(1, "John", "Batman");
    user.addresses.push(Address {
        street: "Bond Street".into(),
        post_code: "W23".into(),
        number: 2,
    });
    user
}

fn padded(mut bytes: Vec<u8>) -> Vec<u8> {
    bytes.resize(bytes.len() + 20, 42);
    bytes
}

#[test]
fn test_from_byte_array_with_extra_padding() {
    assert!(User::from_bytes(&padded(user().to_bytes().unwrap())).is_err());
}

#[test]
fn test_from_wrapped_byte_array_with_extra_padding() {
    assert!(Value::from_bytes(&padded(user().to_value().unwrap().to_bytes())).is_err());
}
