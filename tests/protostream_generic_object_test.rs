//! ProtoStream's `core/src/test/java/org/infinispan/protostream/impl/GenericObjectTest.java`: one Rust type written
//! as several protobuf types, told apart by the name in the wrapper. Where upstream asks a marshaller provider and
//! the message descriptor, the caller here knows the fields of each name.

mod protostream_support;

use infinispan::protostream::wrapped::Value;
use infinispan::protostream::{Result, TagReader, TagWriter, TypeRef};
use protostream_support::{upstream, wrap};

#[derive(Debug, Clone, PartialEq)]
enum Property {
    Int(i32),
    Text(String),
}

fn text(value: &str) -> Property {
    Property::Text(value.into())
}

/// The descriptor of each type: its fields from number 2, and whether each is an int32.
fn fields(type_name: &str) -> &'static [(&'static str, bool)] {
    match type_name {
        "type1" => &[("eyes", false), ("age", true)],
        "type2" => &[("country", false), ("currency", false)],
        other => panic!("unknown type {other}"),
    }
}

fn marshal(type_name: &str, properties: &[(&str, Property)]) -> Vec<u8> {
    let mut w = TagWriter::new();
    w.write_string(1, type_name);
    for (number, (_, value)) in (2..).zip(properties) {
        match value {
            Property::Int(v) => w.write_int32(number, *v),
            Property::Text(v) => w.write_string(number, v),
        }
    }
    wrap(type_name, w.into_bytes())
}

fn unmarshal(bytes: &[u8]) -> Result<(String, Vec<(&'static str, Property)>)> {
    let Value::Message {
        ty: TypeRef::Name(type_name),
        body,
    } = Value::from_bytes(bytes)?
    else {
        panic!("not a message named by its type")
    };
    let fields = fields(&type_name);
    let mut r = TagReader::new(&body);
    let mut properties = Vec::new();
    loop {
        let tag = r.read_tag()?;
        if tag == 0 {
            break;
        }
        let number = (tag >> 3) as usize;
        if number == 1 {
            assert_eq!(r.read_string()?, type_name);
            continue;
        }
        let (name, int) = fields[number - 2];
        let value = if int {
            Property::Int(r.read_int32()?)
        } else {
            Property::Text(r.read_string()?.into_owned())
        };
        properties.push((name, value));
    }
    Ok((type_name.into_owned(), properties))
}

#[test]
fn test_marshaller_provider_dynamic_types() {
    for (type_name, properties, vector) in [
        (
            "type1",
            [("eyes", text("blue")), ("age", Property::Int(23))],
            "generic_type1.wrapped",
        ),
        (
            "type2",
            [("country", text("Jamaica")), ("currency", text("jmd"))],
            "generic_type2.wrapped",
        ),
    ] {
        let bytes = marshal(type_name, &properties);
        assert_eq!(bytes, upstream(vector));
        let (found, read) = unmarshal(&bytes).unwrap();
        assert_eq!(found, type_name);
        assert_eq!(read, properties);
    }
}
