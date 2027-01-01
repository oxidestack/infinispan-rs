//! An application's schema on the wire, against tests/vectors/user_schema.hex: what a 15.0.19.Final cache manager
//! with the ProtoStream user marshaller and the schema of upstream-tools/topology-vectors/src/main/java/gen/
//! AppTypes.java writes (the Rust types below mirror those classes), and `persistence.core.proto`'s types as its
//! persistence context wraps them.

mod common;

use std::sync::Arc;

use common::*;
use infinispan::cache::testing::ReplCluster;
use infinispan::commands::compute_function::{BiFunctionMapper, ShippedFunction};
use infinispan::commands::metadata::{Expiry, NumericVersion};
use infinispan::commands::object::{CacheObject, UserValue};
use infinispan::commands::rpc::{CacheRpcCommand, CacheRpcPayload};
use infinispan::commands::write::*;
use infinispan::marshall::Error;
use infinispan::marshall::schema::{BiFunction, Consumer, Function, JavaHashCode, Predicate, Schema};
use infinispan::protostream::persistence::*;
use infinispan::protostream::wrapped::Value;
use infinispan::protostream::{self, Message, TagReader, TagWriter, TypeRef};
use infinispan::topology::wire::{ObjectInput, ObjectOutput};

const CACHE: &str = "app";

/// Reads the fields of a message, handing each tag to `field`, which answers whether it was one of its own.
fn read_fields<'a>(
    r: &mut TagReader<'a>,
    mut field: impl FnMut(u32, &mut TagReader<'a>) -> protostream::Result<bool>,
) -> protostream::Result<()> {
    loop {
        let tag = r.read_tag()?;
        if tag == 0 || (!field(tag, r)? && !r.skip_field(tag)?) {
            return Ok(());
        }
    }
}

fn read_one_string(r: &mut TagReader<'_>) -> protostream::Result<String> {
    let mut value = String::new();
    read_fields(r, |tag, r| {
        let known = tag == 10;
        if known {
            value = r.read_string()?.into_owned();
        }
        Ok(known)
    })?;
    Ok(value)
}

macro_rules! one_string_message {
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
                read_one_string(r).map($name)
            }
        }
    };
}

#[derive(Debug, Clone, PartialEq)]
struct Item {
    name: String,
    version: i64,
}

impl Message for Item {
    const TYPE: TypeRef<'static> = TypeRef::Id(100001);

    fn encode(&self, w: &mut TagWriter) -> protostream::Result<()> {
        w.write_string(1, &self.name);
        w.write_int64(2, self.version);
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> protostream::Result<Self> {
        let mut item = Item { name: String::new(), version: 0 };
        read_fields(r, |tag, r| {
            match tag {
                10 => item.name = r.read_string()?.into_owned(),
                16 => item.version = r.read_int64()?,
                _ => return Ok(false),
            }
            Ok(true)
        })?;
        Ok(item)
    }
}

one_string_message!(Key, 100002);
one_string_message!(Append, 100003);
one_string_message!(HasPrefix, 100004);

impl JavaHashCode for Key {
    fn java_hash_code(&self) -> i32 {
        self.0.encode_utf16().fold(0i32, |h, c| h.wrapping_mul(31).wrapping_add(c as i32))
    }
}

impl BiFunction for Append {
    fn apply(&self, _key: &CacheObject, value: Option<&CacheObject>) -> infinispan::marshall::Result<Option<CacheObject>> {
        if self.0.is_empty() {
            return Ok(None);
        }
        let next = match value {
            Some(CacheObject::User(u)) => {
                let item: Item = u.message()?;
                Item { name: item.name + &self.0, version: item.version + 1 }
            }
            _ => Item { name: self.0.clone(), version: 1 },
        };
        Ok(Some(object(&next)))
    }
}

impl Predicate for HasPrefix {
    fn test(&self, value: &CacheObject) -> infinispan::marshall::Result<bool> {
        match value {
            CacheObject::User(u) => Ok(u.message::<Item>()?.name.starts_with(&self.0)),
            _ => Ok(false),
        }
    }
}

fn schema() -> Schema {
    let mut s = Schema::default();
    s.comparable::<Item>().unwrap();
    s.key::<Key>().unwrap();
    s.bi_function::<Append>().unwrap();
    s.predicate::<HasPrefix>().unwrap();
    s
}

fn object(m: &impl Message) -> CacheObject {
    CacheObject::User(UserValue::of(m).unwrap())
}

fn item(name: &str, version: i64) -> Item {
    Item { name: name.into(), version }
}

fn column(name: &str) -> String {
    vector_lines("user_schema.hex").into_iter().find(|l| l[0] == name).unwrap_or_else(|| panic!("no vector {name}"))[1].clone()
}

fn vector(name: &str) -> Vec<u8> {
    unhex(&column(name))
}

/// `objectToByteBuffer` puts the marshaller's version in no byte of its own: the object is the whole stream.
fn read_object(name: &str) -> CacheObject {
    let bytes = vector(name);
    ObjectInput::new(&bytes).read_cache_object().unwrap_or_else(|e| panic!("{name}: {e}"))
}

fn write_object(o: &CacheObject) -> Vec<u8> {
    let mut w = ObjectOutput::new();
    w.write_cache_object(o);
    w.into_bytes()
}

fn single(name: &str) -> WriteCommand {
    match CacheRpcCommand::from_bytes(&vector(name)).unwrap_or_else(|e| panic!("{name}: {e}")).payload {
        CacheRpcPayload::Single(c) => c,
        other => panic!("{name}: {other:?}"),
    }
}

#[test]
fn a_registered_schema_encodes_objects_as_java_does() {
    for (name, mine) in [
        ("object:item", object(&item("apple", 3))),
        ("object:item-default-version", object(&item("", 0))),
        ("object:item-long", object(&item(&"x".repeat(200), i64::MAX))),
        ("object:key", object(&Key("user-1".into()))),
        ("object:append", object(&Append("-pie".into()))),
        ("object:has-prefix", object(&HasPrefix("app".into()))),
    ] {
        assert_eq!(hex(&write_object(&mine)), column(name), "{name}");
        assert_eq!(read_object(name), mine, "{name}");
    }
}

#[test]
fn a_write_and_a_compute_of_the_schema_match_java() {
    for name in ["put:item", "put:user-key", "compute:new", "compute:existing", "compute:remove"] {
        let command = CacheRpcCommand::from_bytes(&vector(name)).unwrap_or_else(|e| panic!("{name}: {e}"));
        assert_eq!(hex(&command.to_bytes()), column(name), "{name}");
    }
    let WriteCommand::Put(put) = single("put:user-key") else { panic!() };
    assert_eq!(put.key, object(&Key("user-1".into())));
    assert_eq!(put.value, object(&item("apple", 3)));

    let WriteCommand::Compute(compute) = single("compute:new") else { panic!() };
    let ShippedFunction::User(function) = &compute.function.function else { panic!("{compute:?}") };
    assert_eq!(function.message::<Append>().unwrap(), Append("-pie".into()));
    let mine = BiFunctionMapper::for_default_cache(UserValue::of(&Append("-pie".into())).unwrap());
    assert_eq!(compute.function, mine);
}

#[test]
fn a_shipped_function_leaves_the_value_java_leaves() {
    let s = schema();
    for (command, existing, result) in [
        ("compute:new", None, "result:compute-new"),
        ("compute:existing", Some(object(&item("apple", 3))), "result:compute-existing"),
        ("compute:remove", Some(object(&item("apple-pie", 4))), "result:compute-remove"),
    ] {
        let WriteCommand::Compute(c) = single(command) else { panic!("{command}") };
        let new = c.function.function.apply(&s, &c.key, existing.as_ref()).unwrap();
        assert_eq!(hex(&write_object(&new.unwrap_or(CacheObject::Null))), column(result), "{command}");
    }
}

#[test]
fn a_shipped_predicate_runs_on_the_receiving_side() {
    let CacheObject::User(wire) = read_object("object:has-prefix") else { panic!() };
    let predicate = schema().read_predicate(&wire).unwrap();
    assert!(predicate.test(&read_object("object:item")).unwrap());
    assert!(!predicate.test(&object(&item("pear", 1))).unwrap());
}

#[test]
fn an_unregistered_type_is_refused_as_java_refuses_it() {
    let s = schema();
    for (bytes, error) in [("unknown-type:user", "error:user"), ("unknown-type:user-name", "error:user-name")] {
        let unknown = UserValue::new(vector(bytes));
        let refused = s.read_bi_function(&unknown).err().unwrap();
        assert_eq!(refused, Error::UnknownType(column(error)));
        assert_eq!(refused.to_string(), column(error));
    }
    // a registered type in the wrong role, and no function at all
    let wire = UserValue::of(&item("a", 1)).unwrap();
    assert!(s.read_bi_function(&wire).is_err());
    assert!(s.read_function(&wire).is_err() && s.read_consumer(&wire).is_err() && s.read_predicate(&wire).is_err());
}

#[test]
fn a_type_keeps_every_role_it_is_registered_in() {
    let mut s = Schema::default();
    s.function::<Upper>().unwrap();
    s.consumer::<Upper>().unwrap();
    let wire = UserValue::of(&Upper("a".into())).unwrap();
    assert!(s.read_function(&wire).is_ok() && s.read_consumer(&wire).is_ok());
}

struct Upper(String);

impl Message for Upper {
    const TYPE: TypeRef<'static> = TypeRef::Name(std::borrow::Cow::Borrowed("app.Upper"));

    fn encode(&self, w: &mut TagWriter) -> protostream::Result<()> {
        w.write_string(1, &self.0);
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> protostream::Result<Self> {
        read_one_string(r).map(Upper)
    }
}

impl Function for Upper {
    fn apply(&self, value: &CacheObject) -> infinispan::marshall::Result<CacheObject> {
        Ok(CacheObject::string(&format!("{}{}", self.0, value.as_str().unwrap_or_default()).to_uppercase()))
    }
}

impl Consumer for Upper {
    fn accept(&self, _value: &CacheObject) -> infinispan::marshall::Result<()> {
        Ok(())
    }
}

#[test]
fn functions_and_consumers_are_registered_by_type() {
    let mut s = Schema::default();
    s.function::<Upper>().unwrap();
    let wire = UserValue::of(&Upper("a".into())).unwrap();
    assert_eq!(s.read_function(&wire).unwrap().apply(&CacheObject::string("b")).unwrap(), CacheObject::string("AB"));
    let mut consumers = Schema::default();
    consumers.consumer::<Upper>().unwrap();
    consumers.read_consumer(&wire).unwrap().accept(&CacheObject::Null).unwrap();
}

#[test]
fn persistence_types_match_java() {
    fn check<M: Message + PartialEq + std::fmt::Debug>(name: &str, mine: M) {
        let java = vector(name);
        assert_eq!(hex(&mine.to_value().unwrap().to_bytes()), hex(&java), "{name}");
        let Value::Message { ty, body } = Value::from_bytes(&java).unwrap() else { panic!("{name}") };
        assert_eq!(ty, M::TYPE, "{name}");
        assert_eq!(M::from_bytes(&body).unwrap(), mine, "{name}");
    }
    let numeric = |v| Some(EntryVersion::Numeric(NumericVersion(v)));
    let clustered = |topology_id, version| Some(EntryVersion::Clustered(SimpleClusteredVersion { topology_id, version }));

    check("persistence:wrapped-byte-array", WrappedByteArray(vec![1, 2, 3]));
    check("persistence:wrapped-byte-array-empty", WrappedByteArray::default());
    check("persistence:byte-string", ByteString(b"my-cache".to_vec()));
    check("persistence:user-object", MarshallableUserObject(UserValue::of(&item("apple", 3)).unwrap().bytes().to_vec()));
    check("persistence:numeric-version", NumericVersion(7));
    check("persistence:numeric-version-negative", NumericVersion(-1));
    check("persistence:clustered-version", SimpleClusteredVersion { topology_id: 3, version: 9 });
    check("persistence:private-metadata-empty", PrivateMetadata::default());
    check("persistence:private-metadata-numeric", PrivateMetadata { version: numeric(5) });
    check("persistence:private-metadata-clustered", PrivateMetadata { version: clustered(3, 9) });

    for (name, expiry, version) in [
        ("persistence:metadata", Expiry::Immortal, None),
        ("persistence:metadata-versioned", Expiry::Immortal, numeric(5)),
        ("persistence:metadata-lifespan", Expiry::Lifespan(10_000), clustered(1, 2)),
        ("persistence:metadata-max-idle", Expiry::MaxIdle(20_000), None),
        ("persistence:metadata-expirable", Expiry::Expirable { lifespan: 10_000, max_idle: 20_000 }, numeric(5)),
    ] {
        let mine = PersistedMetadata { expiry, version };
        assert_eq!(hex(&mine.to_value().unwrap().to_bytes()), column(name), "{name}");
        let java = vector(name);
        assert_eq!(PersistedMetadata::from_value(&Value::from_bytes(&java).unwrap()).unwrap(), mine, "{name}");
    }
}

/// `Append` and `Key` from a network peer: truncated, altered and deeply nested bytes are errors.
#[test]
fn hostile_user_objects_are_errors() {
    let s = schema();
    for name in ["object:item", "object:key", "object:append", "put:user-key", "compute:new"] {
        let frame = vector(name);
        let read = |b: &[u8]| {
            if let Ok(CacheObject::User(u)) = ObjectInput::new(b).read_cache_object() {
                let _ = (u.message::<Item>(), s.read_bi_function(&u), s.java_hash_code(&u));
            }
            if let Ok(command) = CacheRpcCommand::from_bytes(b)
                && let CacheRpcPayload::Single(WriteCommand::Compute(c)) = command.payload
            {
                let _ = c.function.function.apply(&s, &c.key, None);
            }
        };
        for n in 0..frame.len() {
            read(&frame[..n]);
        }
        let mut f = frame.clone();
        for i in 0..f.len() {
            let was = f[i];
            for v in [0x00, 0x7f, 0x80, 0xff, was.wrapping_add(1), was.wrapping_sub(1)] {
                f[i] = v;
                read(&f);
            }
            f[i] = was;
        }
    }
    // a length past the end, and groups nested far beyond the limit
    assert!(s.read_bi_function(&UserValue::new(vec![0x98, 0x01, 0x01, 0x8a, 0x01, 0xff, 0x7f])).is_err());
    assert!(s.read_bi_function(&UserValue::new(vec![0x0b; 1 << 20])).is_err());
    let mut nested = TagWriter::new();
    nested.write_uint32(19, 100003);
    nested.write_bytes(17, &vec![0x0b; 1 << 20]);
    assert!(s.read_bi_function(&UserValue::new(nested.into_bytes())).is_err());
}

#[tokio::test]
async fn compute_ships_the_function_to_every_owner_and_message_keys_have_a_segment() {
    let schema = Arc::new(schema());
    let cluster = ReplCluster::start_with(2, &[CACHE], |cfg| cfg.with_schema(Arc::clone(&schema))).await;
    let key = object(&Key("user-1".into()));
    for id in ["user-1", "user-2", "k", "a-longer-key"] {
        let segment = cluster.cache(0, CACHE).engine().segment_of(&object(&Key(id.into()))).unwrap();
        assert_eq!(segment.to_string(), column(&format!("segment:{id}")), "{id}");
    }

    let append = || UserValue::of(&Append("-pie".into())).unwrap();
    for (node, expected) in [(0, item("-pie", 1)), (1, item("-pie-pie", 2))] {
        let new = cluster.cache(node, CACHE).compute(&key, append()).await.unwrap();
        assert_eq!(new, Some(object(&expected)));
        for n in 0..2 {
            assert_eq!(cluster.cache(n, CACHE).engine().local_get(&key), Some(object(&expected)), "node {n}");
        }
    }

    // a conditional write compares a comparable message with its class's equals, across the wire
    let old = object(&item("-pie-pie", 2));
    assert!(cluster.cache(1, CACHE).replace_if(&key, &old, &object(&item("tart", 3))).await.unwrap());

    let removed = cluster.cache(0, CACHE).compute(&key, UserValue::of(&Append(String::new())).unwrap()).await.unwrap();
    assert_eq!(removed, None);
    assert_eq!(cluster.cache(1, CACHE).engine().local_get(&key), None);

    let unregistered = UserValue::of(&Upper("a".into())).unwrap();
    let refused = cluster.cache(0, CACHE).compute(&key, unregistered).await.unwrap_err();
    assert_eq!(refused.to_string(), "No marshaller registered for Protobuf type app.Upper");
}

#[test]
fn private_metadata_of_commands_state_and_values_is_read_and_written_as_java_writes_it() {
    for kind in ["numeric", "clustered"] {
        for command in ["put", "compute", "replace", "remove", "state"] {
            let bytes = vector(&format!("private:{command}-{kind}"));
            let decoded = CacheRpcCommand::from_bytes(&bytes).unwrap_or_else(|e| panic!("{command}-{kind}: {e}"));
            assert_eq!(hex(&decoded.to_bytes()), hex(&bytes), "{command}-{kind}");
        }
        let bytes = vector(&format!("private:value-{kind}"));
        let mut out = ObjectOutput::new();
        out.write_internal_cache_value(&ObjectInput::new(&bytes).read_internal_cache_value().unwrap());
        assert_eq!(hex(&out.into_bytes()), hex(&bytes), "value-{kind}");
    }
}

/// A node refuses a request whose value its schema cannot read before it runs the command, with the exception
/// Java's `processRequest` answers with.
#[tokio::test]
async fn a_request_with_an_unregistered_value_is_answered_as_java_answers_it() {
    // one schema that lacks the id of the value, one that lacks the name
    let mut without_item = Schema::default();
    without_item.function::<Upper>().unwrap();
    for (name, schema) in [("value-by-id", without_item), ("value-by-name", schema())] {
        let schema = Arc::new(schema);
        let cluster = ReplCluster::start_with(1, &[CACHE], |cfg| cfg.with_schema(Arc::clone(&schema))).await;
        let engine = cluster.cache(0, CACHE).engine().clone();
        let value = ObjectInput::new(&vector(&format!("refused-request:{name}"))).read_cache_object().unwrap();
        let mut put = CacheRpcCommand::from_bytes(&vector("put:item")).unwrap();
        let CacheRpcPayload::Single(WriteCommand::Put(command)) = &mut put.payload else { panic!("not a put") };
        command.value = value;
        command.topology_id = engine.topology_id().unwrap();
        let answer = engine.handle_rpc(&put.to_bytes()).await.unwrap().expect("an answer");
        assert_eq!(hex(&answer), hex(&vector(&format!("refused-response:{name}"))), "{name}");
        assert_eq!(cluster.cache(0, CACHE).engine().local_get(&CacheObject::string("k1")), None, "{name}");
    }
}
