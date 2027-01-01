//! ProtoStream's `core/src/test/java/org/infinispan/protostream/impl/TopLevelArrayTest.java`: an array as the top
//! message, a wrapper type with one repeated field.

mod protostream_support;

use std::fmt::Debug;

use infinispan::protostream::{Message, Result, TagReader, TagWriter, TypeRef};
use protostream_support::{unwrap, upstream};

#[derive(Debug, Default, PartialEq)]
struct IntArray(Vec<i32>);

impl Message for IntArray {
    const TYPE: TypeRef<'static> = TypeRef::Id(75000);

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        for &value in &self.0 {
            w.write_int32(1, value);
        }
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> Result<Self> {
        let mut array = IntArray::default();
        loop {
            match r.read_tag()? {
                0 => break,
                0x08 => array.0.push(r.read_int32()?),
                tag => {
                    if !r.skip_field(tag)? {
                        break;
                    }
                }
            }
        }
        Ok(array)
    }
}

#[derive(Debug, Default, PartialEq)]
struct MyMessage(String);

impl Message for MyMessage {
    const TYPE: TypeRef<'static> = TypeRef::Id(75001);

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        w.write_string(1, &self.0);
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> Result<Self> {
        let mut message = MyMessage::default();
        loop {
            match r.read_tag()? {
                0 => break,
                0x0a => message.0 = r.read_string()?.into_owned(),
                tag => {
                    if !r.skip_field(tag)? {
                        break;
                    }
                }
            }
        }
        Ok(message)
    }
}

#[derive(Debug, Default, PartialEq)]
struct MessageArray(Vec<MyMessage>);

impl Message for MessageArray {
    const TYPE: TypeRef<'static> = TypeRef::Id(75000);

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        for message in &self.0 {
            w.write_message(1, |w| message.encode(w))?;
        }
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> Result<Self> {
        let mut array = MessageArray::default();
        loop {
            match r.read_tag()? {
                0 => break,
                0x0a => array.0.push(r.read_message(MyMessage::decode)?),
                tag => {
                    if !r.skip_field(tag)? {
                        break;
                    }
                }
            }
        }
        Ok(array)
    }
}

fn round_trip<M: Message + PartialEq + Debug>(data: M, vector: &str) {
    let bytes = data.to_value().unwrap().to_bytes();
    assert_eq!(bytes, upstream(vector));
    assert_eq!(M::from_bytes(&unwrap(&bytes, M::TYPE)).unwrap(), data);
}

#[test]
fn test_custom_int_array_marshalling() {
    round_trip(IntArray(vec![3, 1, 4, 1, 5]), "int_array.wrapped");
}

#[test]
fn test_custom_message_array_marshalling() {
    let messages = ["1", "2", "3"].map(|text| MyMessage(text.into()));
    round_trip(MessageArray(messages.into()), "message_array.wrapped");
}
