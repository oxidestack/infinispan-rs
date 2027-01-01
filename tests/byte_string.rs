//! Upstream `ByteStringTest`: the cache name of a command, which is a `ByteString` (a length byte and
//! UTF-8), survives the round trip.

use infinispan::commands::rpc::{CacheRpcCommand, CacheRpcPayload, StateTransferSegments, check_cache_name};
use infinispan::cache::testing::ReplCluster;
use infinispan::cache::write_pipeline::CacheConfig;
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

/// `ByteStringTest.testTooLargeString`: the name is refused, not written with its length cut to a byte.
#[test]
fn too_large_string() {
    assert!(check_cache_name(&"a".repeat(255)).is_ok());
    assert!(check_cache_name(&"a".repeat(256)).is_err());
    assert!(check_cache_name(&"é".repeat(128)).is_err(), "the limit is in UTF-8 bytes");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cache_of_a_too_large_name_does_not_start() {
    let cluster = ReplCluster::start(1, &[]).await;
    let name = "a".repeat(256);
    let error = cluster.start_cache_with(0, &name, CacheConfig::new(&name)).await.err().expect("refused");
    assert!(error.to_string().contains("less than 256 bytes"), "{error}");
}

#[test]
#[should_panic(expected = "ByteString must be less than 256 bytes")]
fn a_command_of_a_too_large_cache_name_is_never_written() {
    round_trip(&"a".repeat(256));
}
