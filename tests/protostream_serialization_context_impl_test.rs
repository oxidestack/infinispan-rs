//! The codec case and the type id cases of ProtoStream's
//! `core/src/test/java/org/infinispan/protostream/impl/SerializationContextImplTest.java`. The rest of that class
//! tests the `.proto` parser and marshaller providers, which are not ported.

mod protostream_support;

use infinispan::marshall::schema::Schema;
use infinispan::protostream::{self, Message, TagReader, TagWriter, TypeRef};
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

/// `message M1` and `message M2`, both `@TypeId(100010)`.
struct M1;
struct M2;

impl Message for M1 {
    const TYPE: TypeRef<'static> = TypeRef::Id(100_010);
    fn encode(&self, _w: &mut TagWriter) -> protostream::Result<()> {
        Ok(())
    }
    fn decode(_r: &mut TagReader<'_>) -> protostream::Result<Self> {
        Ok(M1)
    }
}

impl Message for M2 {
    const TYPE: TypeRef<'static> = M1::TYPE;
    fn encode(&self, _w: &mut TagWriter) -> protostream::Result<()> {
        Ok(())
    }
    fn decode(_r: &mut TagReader<'_>) -> protostream::Result<Self> {
        Ok(M2)
    }
}

/// `testDuplicateTypeIdInSameFile` and `InDifferentFiles`: the port has no files, so they are one case.
#[test]
fn test_duplicate_type_id() {
    let mut schema = Schema::default();
    schema.message::<M1>().unwrap();
    let refused = schema.message::<M2>().unwrap_err();
    assert!(refused.to_string().contains("100010"), "{refused}");
}
