//! `ProtoStreamMarshallerTest` (commons), `ProtostreamUserMarshallerTest`,
//! `ServiceLoadSerializationContextInitializerTest` and `MarshallerPickAfterCacheRestart` (core), 15.0.19.Final: the ProtoStream user marshaller is
//! [`Value`] for the basic types and a [`Schema`] of [`Message`] codecs for an application's.

use std::sync::Arc;
use std::time::Duration;

use infinispan::cache::testing::ReplCluster;
use infinispan::cache::write_pipeline::CacheConfig;
use infinispan::commands::object::{CacheObject, UserValue};
use infinispan::marshall::Error;
use infinispan::marshall::primitives::PrimitiveValue;
use infinispan::marshall::schema::Schema;
use infinispan::protostream::wrapped::{Instant, Value};
use infinispan::protostream::{self, Message, TagReader, TagWriter, TypeRef};

macro_rules! pojo {
    ($name:ident, $id:literal) => {
        #[derive(Debug, Clone, PartialEq)]
        struct $name(String);

        impl Message for $name {
            const TYPE: TypeRef<'static> = TypeRef::Id($id);

            fn encode(&self, w: &mut TagWriter) -> protostream::Result<()> {
                w.write_string(1, &self.0);
                Ok(())
            }

            fn decode(r: &mut TagReader<'_>) -> protostream::Result<Self> {
                let mut value = String::new();
                loop {
                    match r.read_tag()? {
                        0 => return Ok($name(value)),
                        10 => value = r.read_string()?.into_owned(),
                        tag => _ = r.skip_field(tag)?,
                    }
                }
            }
        }
    };
}

pojo!(ExampleUserPojo, 100_100);
pojo!(AnotherExampleUserPojo, 100_101);

fn basic_types() -> Vec<Value<'static>> {
    vec![
        Value::String("a".into()),
        Value::Char(u16::from(b'a')),
        Value::Int32(i32::MAX),
        Value::Int64(i64::MAX),
        Value::Double(f64::MAX),
        Value::Float(f32::MAX),
        Value::Byte(i8::MAX),
        Value::Short(i16::MAX),
        Value::Bool(true),
        Value::DateMillis(0),
        Value::Instant(Instant::of_epoch_second(1_700_000_000, 123_000_000).unwrap()),
        Value::Bytes(Vec::new().into()),
    ]
}

#[test]
fn basic_types_are_marshallable() {
    for value in basic_types() {
        let buffer = value.to_bytes();
        assert_eq!(Value::from_bytes(&buffer).unwrap(), value);
    }
}

#[test]
fn an_unregistered_object_is_refused() {
    let object = UserValue::of(&ExampleUserPojo("x".into())).unwrap();
    let refused = Schema::default().read_predicate(&object).err().unwrap();
    assert_eq!(refused, Error::UnknownType("Unknown type id : 100100".into()));
}

#[test]
fn a_schema_knows_the_types_it_was_given_alone() {
    let mut schema = Schema::default();
    schema.message::<ExampleUserPojo>().unwrap();
    let object = UserValue::of(&ExampleUserPojo("x".into())).unwrap();
    // registered: the refusal is about the role, not the type
    assert!(!matches!(schema.read_predicate(&object).err().unwrap(), Error::UnknownType(_)));
    assert!(matches!(Schema::default().read_predicate(&object).err().unwrap(), Error::UnknownType(_)));
}

#[tokio::test]
async fn registered_objects_are_marshalled_and_put() {
    let mut schema = Schema::default();
    schema.message::<ExampleUserPojo>().unwrap();
    schema.message::<AnotherExampleUserPojo>().unwrap();
    let schema = Arc::new(schema);
    let cluster = ReplCluster::start_with(2, &["c"], |cfg| cfg.with_schema(Arc::clone(&schema))).await;

    let first = CacheObject::User(UserValue::of(&ExampleUserPojo("A Pojo!".into())).unwrap());
    let second = CacheObject::User(UserValue::of(&AnotherExampleUserPojo("And another one!".into())).unwrap());
    for (key, value) in [("ExampleUserPojo", first), ("AnotherExampleUserPojo", second)] {
        let key = CacheObject::string(key);
        cluster.cache(0, "c").put(&key, &value).await.unwrap();
        assert_eq!(cluster.cache(0, "c").engine().local_get(&key), Some(value.clone()));
        assert_eq!(cluster.cache(1, "c").engine().local_get(&key), Some(value));
    }
}

/// A cache that is stopped and started again still marshals with the application's types. Upstream stores
/// binary, which the port has no choice about: a value travels as its marshalled bytes.
#[tokio::test]
async fn the_marshaller_is_picked_again_after_a_cache_restart() {
    let mut schema = Schema::default();
    schema.message::<ExampleUserPojo>().unwrap();
    let schema = Arc::new(schema);
    let config = || CacheConfig::new("c").with_schema(Arc::clone(&schema));
    let cluster = ReplCluster::start_with(2, &["c"], |_| config()).await;

    cluster.stop_cache(1, "c").await;
    cluster.start_cache_with(1, "c", config()).await.unwrap();
    cluster.nodes.wait_for_no_rebalance(&[0, 1], "c", Duration::from_secs(20)).await.unwrap();
    cluster.wait_for_engines(Duration::from_secs(20)).await;

    let key = CacheObject::Primitive(PrimitiveValue::IntObj(1));
    for value in [CacheObject::string("value1"), CacheObject::User(UserValue::of(&ExampleUserPojo("value1".into())).unwrap())] {
        cluster.cache(1, "c").put(&key, &value).await.unwrap();
        assert_eq!(cluster.cache(0, "c").get(&key).await.unwrap(), Some(value));
    }
}
