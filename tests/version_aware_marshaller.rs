//! Upstream `VersionAwareMarshallerTest`: what its scenarios marshal, round-tripped through this crate's
//! marshalling, and decoded from the real marshaller's bytes (tests/vectors/marshaller_values.hex) where
//! those add a check the round trip does not.

mod common;

use common::*;
use infinispan::commands::metadata::Metadata;
use infinispan::commands::object::{CacheObject, InternalCacheValue};
use infinispan::commands::rpc::{CacheRpcCommand, CacheRpcPayload, ClusteredGet, StateTransferSegments};
use infinispan::commands::write::*;
use infinispan::marshall::global::{read_nullable, write_nullable, ArrayComponent, Value};
use infinispan::marshall::primitives::{ByteReader, ByteWriter, PrimitiveValue};
use infinispan::statetransfer::chunk::InternalCacheEntry;
use infinispan::statetransfer::int_set::IntSet;
use infinispan::topology::messages::{ExceptionKind, Response, ResponseValue, TIMEOUT_EXCEPTION};
use infinispan::topology::wire::{ObjectInput, ObjectOutput};

fn vector(name: &str) -> Vec<u8> {
    let line = vector_lines("marshaller_values.hex").into_iter().find(|l| l[0] == name).unwrap_or_else(|| panic!("no vector {name}"));
    unhex(&line[1])
}

fn encode(v: &Value) -> Vec<u8> {
    let mut w = ByteWriter::new();
    write_nullable(&mut w, v);
    w.into_bytes()
}

fn decode(bytes: &[u8]) -> Value {
    let mut r = ByteReader::new(bytes);
    let v = read_nullable(&mut r).unwrap();
    assert_eq!(r.remaining(), 0);
    v
}

fn string(s: &str) -> Value {
    Value::Primitive(PrimitiveValue::Str(s.into()))
}

fn response_round_trip(r: &Response) -> Vec<u8> {
    let mut o = ObjectOutput::new();
    o.write_response(r);
    let bytes = o.into_bytes();
    assert_eq!(&ObjectInput::new(&bytes).read_response().unwrap(), r);
    bytes
}

#[test]
fn jgroups_address_marshalling() {
    let address = member(1);
    let mut o = ObjectOutput::new();
    o.write_address(&address);
    let bytes = o.into_bytes();
    assert_eq!(ObjectInput::new(&bytes).read_address().unwrap(), address);
}

#[test]
fn immutable_response_marshalling() {
    response_round_trip(&Response::Unsuccessful(None));
    response_round_trip(&Response::Unsure);
}

#[test]
fn replicable_commands_marshalling() {
    let key = CacheObject::string("key");
    let id = CommandInvocationId::generate(member(0));
    let commands = [
        WriteCommand::Put(PutKeyValue { internal_metadata: None,
            key: CacheObject::string("k"),
            value: CacheObject::string("v"),
            segment: 0,
            metadata: Some(Metadata::DEFAULT),
            value_matcher: ValueMatcher::MatchAlways,
            invocation_id: id.clone(),
            flags: 0,
            put_if_absent: false,
            return_entry: false,
            topology_id: 0,
        }),
        WriteCommand::Remove(Remove { internal_metadata: None,
            key: key.clone(),
            value: CacheObject::Null,
            return_entry: false,
            segment: 0,
            metadata: None,
            flags: 0,
            value_matcher: ValueMatcher::MatchAlways,
            invocation_id: id.clone(),
            topology_id: 0,
        }),
        WriteCommand::Replace(Replace { internal_metadata: None,
            key: key.clone(),
            old_value: CacheObject::string("oldvalue"),
            new_value: CacheObject::string("newvalue"),
            return_entry: false,
            segment: 0,
            metadata: Some(Metadata::DEFAULT),
            value_matcher: ValueMatcher::MatchExpected,
            flags: 0,
            invocation_id: id,
            topology_id: 0,
        }),
        WriteCommand::Clear(Clear { flags: 0, topology_id: 0 }),
    ];
    let mut payloads: Vec<CacheRpcPayload> = commands.into_iter().map(CacheRpcPayload::Single).collect();
    payloads.push(CacheRpcPayload::ClusteredGet(ClusteredGet { key, segment: Some(0), flags: 0, is_write: false, topology_id: 0 }));
    for payload in payloads {
        let command = CacheRpcCommand { cache_name: "___defaultcache".into(), payload };
        assert_eq!(CacheRpcCommand::from_bytes(&command.to_bytes()).unwrap(), command);
    }
}

#[test]
fn state_transfer_control_command() {
    let command = CacheRpcCommand {
        cache_name: "cache".into(),
        payload: CacheRpcPayload::StateStart(StateTransferSegments { topology_id: 99, segments: IntSet::new() }),
    };
    assert_eq!(CacheRpcCommand::from_bytes(&command.to_bytes()).unwrap(), command);
}

#[test]
fn internal_cache_entry_marshalling() {
    let now = 1_700_000_000_000;
    for (created, lifespan, last_used, max_idle) in
        [(-1, -1, -1, -1), (now, 1000, -1, -1), (-1, -1, now, 2000), (now, 1000, now, 2000)]
    {
        let entry = InternalCacheEntry { internal_metadata: None,
            key: CacheObject::string("key"),
            value: CacheObject::string("value"),
            metadata: None,
            created,
            last_used,
            lifespan,
            max_idle,
        };
        let mut o = ObjectOutput::new();
        o.write_internal_cache_entry(&entry);
        let bytes = o.into_bytes();
        assert_eq!(ObjectInput::new(&bytes).read_internal_cache_entry().unwrap(), entry);
    }
}

#[test]
fn internal_cache_value_marshalling() {
    for mortal in [None, Some((1_700_000_000_123, 10_000))] {
        for transient in [None, Some((1_700_000_000_456, 20_000))] {
            let value = InternalCacheValue { internal_metadata: None, value: CacheObject::string("v"), mortal, transient, metadata: None };
            response_round_trip(&Response::Successful(Some(Box::new(ResponseValue::InternalCacheValue(value)))));
        }
    }
}

#[test]
fn transient_internal_cache_values_match_java() {
    for (name, mortal) in [("resp:icv-transient", None), ("resp:icv-transient-mortal", Some((1_700_000_000_123, 10_000)))] {
        let value = InternalCacheValue { internal_metadata: None, value: CacheObject::string("v"), mortal, transient: Some((1_700_000_000_456, 20_000)), metadata: None };
        let bytes = response_round_trip(&Response::Successful(Some(Box::new(ResponseValue::InternalCacheValue(value)))));
        assert_eq!(hex(&bytes), hex(&vector(name)), "{name}");
    }
}

#[test]
fn long_put_key_value_command() {
    let mut value = String::from("SESSION_173");
    value.push_str(&"0123456789abcdef".repeat(64));
    let command = CacheRpcCommand::single(
        "___defaultcache",
        WriteCommand::Put(PutKeyValue { internal_metadata: None,
            key: CacheObject::string("SESSION"),
            value: CacheObject::string(&value),
            segment: 0,
            metadata: Some(Metadata::DEFAULT),
            value_matcher: ValueMatcher::MatchAlways,
            invocation_id: CommandInvocationId::generate(member(0)),
            flags: 0,
            put_if_absent: false,
            return_entry: false,
            topology_id: 0,
        }),
    );
    assert_eq!(CacheRpcCommand::from_bytes(&command.to_bytes()).unwrap(), command);
}

#[test]
fn exception_response() {
    response_round_trip(&Response::exception(ExceptionKind::Generic(TIMEOUT_EXCEPTION.into()), None));
}

#[test]
fn string_from_java_bytes() {
    assert_eq!(decode(&vector("value:string")), string("23"));
    assert_eq!(hex(&encode(&string("23"))), hex(&vector("value:string")));
}

#[test]
fn byte_array() {
    let bytes = Value::Primitive(PrimitiveValue::ByteArray(vec![1, 2, 3]));
    assert_eq!(decode(&vector("value:bytes")), bytes);
    assert_eq!(hex(&encode(&bytes)), hex(&vector("value:bytes")));
}

#[test]
fn arrays_match_java() {
    let foo = || Some(string("foo"));
    let double = |d| Some(Value::Primitive(PrimitiveValue::DoubleObj(d)));
    use ArrayComponent::{Object, String};
    for (name, component, elements) in [
        ("array:object-empty", Object, vec![]),
        ("array:string-null-foo", String, vec![None, foo()]),
        ("array:string-foo-bar", String, vec![foo(), Some(string("bar"))]),
        ("array:object-doubles", Object, vec![double(1.2), double(3.4)]),
        ("array:string-nulls", String, vec![None, None, None]),
        ("array:string-a", String, vec![Some(string("a")); 3]),
    ] {
        let array = Value::Array(component, elements);
        assert_eq!(decode(&vector(name)), array, "{name}");
        assert_eq!(hex(&encode(&array)), hex(&vector(name)), "{name}");
    }
}

#[test]
fn long_arrays() {
    for length in [0xff, 0x100, 0x101, 0x102, 0x100ff, 0x10100, 0x10101, 0x10102] {
        for element in [None, Some(string("a"))] {
            let array = Value::Array(ArrayComponent::String, vec![element; length]);
            assert_eq!(decode(&encode(&array)), array, "length {length:#x}");
        }
    }
}
