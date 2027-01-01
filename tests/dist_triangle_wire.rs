//! The commands of the triangle write path against `tests/vectors/dist_triangle.hex`, which the real 15.0.19.Final
//! `GlobalMarshaller` wrote (`upstream-tools/distribution-vectors`): each is read, its fields checked, and written
//! back to the same bytes.

use infinispan::commands::object::CacheObject;
use infinispan::commands::rpc::{CacheRpcCommand, CacheRpcPayload};
use infinispan::commands::triangle::{Ack, AckResult, BackupOperation, BackupWrite};
use infinispan::topology::messages::ExceptionKind;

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
