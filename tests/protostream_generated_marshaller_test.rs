//! The codec cases of ProtoStream's
//! `integrationtests/src/test/java/org/infinispan/protostream/integrationtests/processor/marshaller/GeneratedMarshallerTest.java`:
//! codecs written as the annotation processor generates them, held to the bytes of the generated ones. The rest of
//! that class tests the processor's own checks and JSON; of the schema registry, that a schema can be registered twice.

mod protostream_support;

use infinispan::commands::object::UserValue;
use infinispan::marshall::schema::Schema;
use infinispan::protostream::types::Uuid;
use infinispan::protostream::{Message, Result, TagReader, TagWriter};
use protostream_support::{X, unwrap, upstream, wrap};

/// `model.SimpleEnum`, by number.
const FIRST: i32 = 0;

/// Runs `field` on every tag of `body`; a tag it answers `false` to is skipped.
fn each(body: &[u8], mut field: impl FnMut(u32, &mut TagReader<'_>) -> Result<bool>) -> Result<()> {
    let mut r = TagReader::new(body);
    loop {
        let tag = r.read_tag()?;
        if tag == 0 {
            return Ok(());
        }
        if !field(tag, &mut r)? && !r.skip_field(tag)? {
            return Ok(());
        }
    }
}

/// A map entry: the key in field 1 and the value, which `value` reads, in field 2.
fn entry<T>(
    r: &mut TagReader<'_>,
    value: impl Fn(&mut TagReader<'_>) -> Result<T>,
) -> Result<(String, T)> {
    let (mut key, mut read) = (String::new(), None);
    each(r.read_bytes()?, |tag, r| {
        if tag == 0x0a {
            key = r.read_string()?.into_owned();
        } else {
            read = Some(value(r)?);
        }
        Ok(true)
    })?;
    Ok((key, read.expect("an entry has a value")))
}

#[test]
fn test_maps() {
    let uuid = Uuid {
        most_significant_bits: 0x0123_4567_89ab_cdef,
        least_significant_bits: 0xfedc_ba98_7654_3210,
    };
    let mut w = TagWriter::new();
    w.write_message(1, |w| {
        w.write_string(1, "b");
        w.write_int32(2, 1);
        Ok(())
    })
    .unwrap();
    w.write_message(2, |w| {
        w.write_string(1, "a");
        w.write_message(2, |w| uuid.encode(w))
    })
    .unwrap();
    w.write_message(3, |w| {
        w.write_string(1, "c");
        w.write_enum(2, FIRST);
        Ok(())
    })
    .unwrap();
    let bytes = wrap("generic.ModelWithMap", w.into_bytes());
    assert_eq!(bytes, upstream("model_with_map.wrapped"));

    let (mut simple, mut adapter, mut enums) = (Vec::new(), Vec::new(), Vec::new());
    let body = unwrap(
        &bytes,
        infinispan::protostream::TypeRef::Name("generic.ModelWithMap".into()),
    );
    each(&body, |tag, r| {
        match tag {
            0x0a => simple.push(entry(r, |r| r.read_int32())?),
            0x12 => adapter.push(entry(r, |r| r.read_message(Uuid::decode))?),
            0x1a => enums.push(entry(r, |r| r.read_enum())?),
            _ => return Ok(false),
        }
        Ok(true)
    })
    .unwrap();
    assert_eq!(simple, [("b".to_owned(), 1)]);
    assert_eq!(adapter, [("a".to_owned(), uuid)]);
    assert_eq!(enums, [("c".to_owned(), FIRST)]);
}

#[test]
fn test_map_of_long() {
    let mut w = TagWriter::new();
    w.write_message(1, |w| {
        w.write_string(1, "1");
        w.write_int64(2, 1);
        Ok(())
    })
    .unwrap();
    let bytes = wrap("generic.MapOfLong", w.into_bytes());
    assert_eq!(bytes, upstream("map_of_long.wrapped"));

    let mut data = Vec::new();
    let body = unwrap(
        &bytes,
        infinispan::protostream::TypeRef::Name("generic.MapOfLong".into()),
    );
    each(&body, |tag, r| {
        if tag != 0x0a {
            return Ok(false);
        }
        data.push(entry(r, |r| r.read_int64())?);
        Ok(true)
    })
    .unwrap();
    assert_eq!(data, [("1".to_owned(), 1)]);
}

/// `model.Player`'s fields but the team, which the null cases leave unset.
#[derive(Debug, Default, PartialEq)]
struct Player {
    name: Option<String>,
    shirt_number: Option<i32>,
    match_rating: i32,
    bytes: Option<Vec<u8>>,
}

impl Player {
    fn write(&self) -> Vec<u8> {
        let mut w = TagWriter::new();
        if let Some(v) = &self.name {
            w.write_string(1, v);
        }
        if let Some(v) = self.shirt_number {
            w.write_int32(3, v);
        }
        w.write_int32(4, self.match_rating);
        if let Some(v) = &self.bytes {
            w.write_bytes(5, v);
        }
        w.into_bytes()
    }

    fn read(body: &[u8]) -> Result<Player> {
        let mut player = Player::default();
        each(body, |tag, r| {
            match tag {
                0x0a => player.name = Some(r.read_string()?.into_owned()),
                0x18 => player.shirt_number = Some(r.read_int32()?),
                0x20 => player.match_rating = r.read_int32()?,
                0x2a => player.bytes = Some(r.read_bytes()?.to_vec()),
                _ => return Ok(false),
            }
            Ok(true)
        })?;
        Ok(player)
    }
}

/// `model.SimpleRecord`.
#[derive(Debug, Default, PartialEq)]
struct SimpleRecord {
    string: Option<String>,
    boxed_int: Option<i32>,
}

impl SimpleRecord {
    fn write(&self) -> Vec<u8> {
        let mut w = TagWriter::new();
        if let Some(v) = &self.string {
            w.write_string(1, v);
        }
        if let Some(v) = self.boxed_int {
            w.write_int32(2, v);
        }
        w.into_bytes()
    }

    fn read(body: &[u8]) -> Result<SimpleRecord> {
        let mut record = SimpleRecord::default();
        each(body, |tag, r| {
            match tag {
                0x0a => record.string = Some(r.read_string()?.into_owned()),
                0x10 => record.boxed_int = Some(r.read_int32()?),
                _ => return Ok(false),
            }
            Ok(true)
        })?;
        Ok(record)
    }
}

/// `model.NullTestModel`.
#[derive(Debug, Default, PartialEq)]
struct NullTestModel {
    string: Option<String>,
    boxed_int: Option<i32>,
    primitive_int: i32,
    bytes: Option<Vec<u8>>,
    simple_enum: Option<i32>,
}

impl NullTestModel {
    fn write(&self) -> Vec<u8> {
        let mut w = TagWriter::new();
        if let Some(v) = &self.string {
            w.write_string(1, v);
        }
        if let Some(v) = self.boxed_int {
            w.write_int32(2, v);
        }
        w.write_int32(3, self.primitive_int);
        if let Some(v) = &self.bytes {
            w.write_bytes(4, v);
        }
        if let Some(v) = self.simple_enum {
            w.write_enum(5, v);
        }
        w.into_bytes()
    }

    fn read(body: &[u8]) -> Result<NullTestModel> {
        let mut model = NullTestModel::default();
        each(body, |tag, r| {
            match tag {
                0x0a => model.string = Some(r.read_string()?.into_owned()),
                0x10 => model.boxed_int = Some(r.read_int32()?),
                0x18 => model.primitive_int = r.read_int32()?,
                0x22 => model.bytes = Some(r.read_bytes()?.to_vec()),
                0x28 => model.simple_enum = Some(r.read_enum()?),
                _ => return Ok(false),
            }
            Ok(true)
        })?;
        Ok(model)
    }
}

/// Writes `body` wrapped as `name`, checks it against `vector` and hands back the body as read.
fn wrapped(name: &str, body: Vec<u8>, vector: &str) -> Vec<u8> {
    let bytes = wrap(name, body);
    assert_eq!(bytes, upstream(vector), "{vector}");
    unwrap(&bytes, infinispan::protostream::TypeRef::Name(name.into()))
}

#[test]
fn proto2_null_fields() {
    let body = wrapped(
        "org.football.Player",
        Player::default().write(),
        "proto2_null_player.wrapped",
    );
    assert_eq!(Player::read(&body).unwrap(), Player::default());

    let body = wrapped(
        "org.football.SimpleRecord",
        SimpleRecord::default().write(),
        "proto2_null_record.wrapped",
    );
    assert_eq!(SimpleRecord::read(&body).unwrap(), SimpleRecord::default());
}

#[test]
fn proto3_allow_null_fields() {
    let body = wrapped(
        "allownulls.NullTestModel",
        NullTestModel::default().write(),
        "allow_nulls_model.wrapped",
    );
    assert_eq!(
        NullTestModel::read(&body).unwrap(),
        NullTestModel::default()
    );

    let body = wrapped(
        "allownulls.SimpleRecord",
        SimpleRecord::default().write(),
        "allow_nulls_record.wrapped",
    );
    assert_eq!(SimpleRecord::read(&body).unwrap(), SimpleRecord::default());
}

#[test]
fn test_register_twice() {
    let mut schema = Schema::default();
    schema.comparable::<X>().unwrap();
    schema.comparable::<X>().unwrap();
    let x = UserValue::of(&X { f1: Some(1), f2: None }).unwrap();
    assert_eq!(schema.equals(&x, &x.clone()), Some(true));
}
