//! The commands of the triangle write path against `tests/vectors/dist_triangle.hex`, which the real 15.0.19.Final
//! `GlobalMarshaller` wrote (`upstream-tools/distribution-vectors`): each is read, its fields checked, and written
//! back to the same bytes.

use infinispan::commands::object::CacheObject;
use infinispan::commands::rpc::{CacheRpcCommand, CacheRpcPayload};
use infinispan::commands::triangle::{Ack, AckResult, BackupOperation, BackupWrite};
use infinispan::commands::write::WriteCommand;
use infinispan::topology::messages::{ExceptionKind, Response, ResponseValue};
use infinispan::topology::wire::{ObjectInput, ObjectOutput};

#[allow(dead_code)]
mod common_dist;
use common_dist::vector_lines;

fn hex(s: &str) -> Vec<u8> {
    (0..s.len()).step_by(2).map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap()).collect()
}

fn read(name: &str) -> CacheRpcCommand {
    let line = vector_lines("dist_triangle.hex").into_iter().find(|l| l[0] == name).unwrap_or_else(|| panic!("no vector {name}"));
    let bytes = hex(&line[1]);
    assert!(CacheRpcCommand::is_cache_rpc(&bytes), "{name}");
    assert_eq!(CacheRpcCommand::peek_cache_name(&bytes).unwrap(), "dist", "{name}");
    let command = CacheRpcCommand::from_bytes(&bytes).unwrap_or_else(|e| panic!("{name}: {e}"));
    assert_eq!(command.to_bytes(), bytes, "{name}");
    command
}

fn backup(name: &str) -> BackupWrite {
    let CacheRpcPayload::BackupWrite(b) = read(name).payload else { panic!("{name}") };
    assert_eq!((b.invocation_id.id, b.topology_id, b.segment, b.sequence), (42, 7, 3, 5), "{name}");
    b
}

fn ack(name: &str) -> Ack {
    let CacheRpcPayload::Ack(a) = read(name).payload else { panic!("{name}") };
    assert_eq!((a.id, a.topology_id), (42, 7), "{name}");
    a
}

#[test]
fn backup_writes_of_every_single_key_operation() {
    let k = CacheObject::string("k");
    let v = CacheObject::string("v");
    for name in ["put", "put:lifespan"] {
        assert!(matches!(backup(name).operation, BackupOperation::Write { ref key, ref value, .. } if *key == k && *value == v), "{name}");
    }
    assert!(matches!(backup("remove").operation, BackupOperation::Remove { ref key, .. } if *key == k));
    assert!(matches!(backup("remove_expired").operation, BackupOperation::RemoveExpired { ref value, .. } if *value == v));
    assert!(matches!(backup("replace").operation, BackupOperation::Replace { ref value, .. } if *value == CacheObject::string("new")));
    assert!(matches!(backup("compute").operation, BackupOperation::Compute { if_present: false, .. }));
    assert!(matches!(backup("compute_if_present").operation, BackupOperation::Compute { if_present: true, .. }));
    assert!(matches!(backup("noop").operation, BackupOperation::Noop));
}

#[test]
fn acks() {
    assert_eq!(ack("ack").result, AckResult::Applied { segment: 3 });
    for (name, kind) in [
        ("exception_ack:outdated", ExceptionKind::OutdatedTopology { retry_same_topology: false }),
        ("exception_ack:cache", ExceptionKind::CacheException),
    ] {
        assert!(matches!(ack(name).result, AckResult::Failed(ref t) if t.kind == kind), "{name}");
    }
    assert!(matches!(ack("exception_ack:timeout").result, AckResult::Failed(ref t) if t.message.as_deref() == Some("slow")));
}

#[test]
fn put_map_commands_and_their_answer() {
    let entries = |map: &[(CacheObject, CacheObject)]| {
        let mut keys: Vec<&str> = map.iter().filter_map(|(k, _)| k.as_str()).collect();
        keys.sort_unstable();
        assert_eq!(keys, ["k", "k2"]);
    };
    for (name, forwarded) in [("put_map", false), ("put_map:forwarded", true)] {
        let CacheRpcPayload::Single(WriteCommand::PutMap(c)) = read(name).payload else { panic!("{name}") };
        entries(&c.entries);
        assert_eq!((c.invocation_id.id, c.topology_id, c.forwarded), (42, 7, forwarded), "{name}");
    }
    let BackupOperation::PutMap { entries: written, internal_metadata, .. } = backup("put_map_backup").operation else { panic!("put_map_backup") };
    entries(&written);
    assert_eq!(internal_metadata.len(), 2);

    let line = vector_lines("dist_triangle.hex").into_iter().find(|l| l[0] == "put_map:response").unwrap();
    let bytes = hex(&line[1]);
    let response = ObjectInput::new(&bytes).read_response().unwrap();
    let Response::Successful(Some(ref value)) = response else { panic!("{response:?}") };
    let ResponseValue::Map(ref previous) = **value else { panic!("{response:?}") };
    assert!(previous.contains(&(CacheObject::string("k"), CacheObject::string("old"))));
    assert!(previous.contains(&(CacheObject::string("k2"), CacheObject::Null)));
    let mut written = ObjectOutput::new();
    written.write_response(&response);
    assert_eq!(written.into_bytes(), bytes);
}
