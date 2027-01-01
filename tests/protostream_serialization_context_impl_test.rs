//! The one codec case of ProtoStream's
//! `core/src/test/java/org/infinispan/protostream/impl/SerializationContextImplTest.java`. The rest of that class
//! tests the schema and marshaller registry, which is not ported.

mod protostream_support;

use infinispan::protostream::Message;
use protostream_support::{X, unwrap, upstream};

#[test]
fn test_marshaller_provider() {
    let x = X {
        f1: Some(1234),
        f2: None,
    };
    let bytes = x.to_value().unwrap().to_bytes();
    assert_eq!(bytes, upstream("x_one_field.wrapped"));
    assert_eq!(X::from_bytes(&unwrap(&bytes, X::TYPE)).unwrap(), x);
}
