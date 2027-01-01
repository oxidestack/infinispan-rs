//! ProtoStream's `integrationtests/src/test/java/org/infinispan/protostream/integrationtests/compliance/ComplianceTest.java`:
//! protobuf maps, each entry a nested message. Upstream holds ProtoStream to the bytes of Google's protobuf-java;
//! the port is held to ProtoStream's.

mod protostream_support;

use infinispan::protostream::{Message, Result, TagReader, TagWriter, TypeRef};
use protostream_support::upstream;

#[derive(Debug, Default, PartialEq)]
struct CustomValue {
    id: i32,
    s: String,
}

#[derive(Debug, Default, PartialEq)]
struct MapsTest {
    stringmap: Vec<(String, String)>,
    custommap: Vec<(i32, CustomValue)>,
}

impl Message for MapsTest {
    const TYPE: TypeRef<'static> = TypeRef::Name(std::borrow::Cow::Borrowed(
        "org.infinispan.protostream.integrationtests.compliance.MapsTest",
    ));

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        for (key, value) in &self.stringmap {
            w.write_message(1, |w| {
                w.write_string(1, key);
                w.write_string(2, value);
                Ok(())
            })?;
        }
        for (key, value) in &self.custommap {
            w.write_message(2, |w| {
                w.write_int32(1, *key);
                w.write_message(2, |w| {
                    w.write_int32(1, value.id);
                    w.write_string(2, &value.s);
                    Ok(())
                })
            })?;
        }
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> Result<Self> {
        let mut maps = MapsTest::default();
        loop {
            match r.read_tag()? {
                0 => break,
                0x0a => maps.stringmap.push(r.read_message(|r| {
                    let (mut key, mut value) = (String::new(), String::new());
                    loop {
                        match r.read_tag()? {
                            0 => return Ok((key, value)),
                            0x0a => key = r.read_string()?.into_owned(),
                            0x12 => value = r.read_string()?.into_owned(),
                            tag => drop(r.skip_field(tag)?),
                        }
                    }
                })?),
                0x12 => maps.custommap.push(r.read_message(|r| {
                    let (mut key, mut value) = (0, CustomValue::default());
                    loop {
                        match r.read_tag()? {
                            0 => return Ok((key, value)),
                            0x08 => key = r.read_int32()?,
                            0x12 => value = r.read_message(custom_value)?,
                            tag => drop(r.skip_field(tag)?),
                        }
                    }
                })?),
                tag => {
                    if !r.skip_field(tag)? {
                        break;
                    }
                }
            }
        }
        Ok(maps)
    }
}

fn custom_value(r: &mut TagReader<'_>) -> Result<CustomValue> {
    let mut value = CustomValue::default();
    loop {
        match r.read_tag()? {
            0 => return Ok(value),
            0x08 => value.id = r.read_int32()?,
            0x12 => value.s = r.read_string()?.into_owned(),
            tag => drop(r.skip_field(tag)?),
        }
    }
}

#[test]
fn test_map() {
    let map = MapsTest {
        stringmap: vec![("k1".into(), "v1".into()), ("k2".into(), "v2".into())],
        custommap: (1..=2)
            .map(|id| {
                (
                    id,
                    CustomValue {
                        id,
                        s: format!("s{id}"),
                    },
                )
            })
            .collect(),
    };
    let recorded = upstream("maps_test.body");
    assert_eq!(map.to_bytes().unwrap(), recorded);
    assert_eq!(MapsTest::from_bytes(&recorded).unwrap(), map);
}
