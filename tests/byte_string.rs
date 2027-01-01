//! Upstream `ByteStringTest`: the cache name of a command, which is a `ByteString` (a length byte and
//! UTF-8), survives the round trip.

use infinispan::commands::rpc::{CacheRpcCommand, CacheRpcPayload, StateTransferSegments};
use infinispan::statetransfer::int_set::IntSet;

fn round_trip(name: &str) {
    let command = CacheRpcCommand {
        cache_name: name.into(),
        payload: CacheRpcPayload::StateStart(StateTransferSegments { topology_id: 1, segments: IntSet::new() }),
    };
    assert_eq!(CacheRpcCommand::from_bytes(&command.to_bytes()).unwrap().cache_name, name);
}

#[test]
fn empty_string() {
    round_trip("");
}

#[test]
fn short_string() {
    round_trip("abc");
}

#[test]
fn large_string() {
    round_trip(&"a".repeat(128));
}
