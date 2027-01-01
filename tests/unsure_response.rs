//! `UnsureResponse`: a node asked for a key of a segment it does not read (a rebalance moved it) says so, and the
//! reader asks again rather than take the key as absent.

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::member;
use infinispan::cache::write_pipeline::{CacheConfig, CacheEngine, CacheError, CacheTransport, RpcResult, TopologySource};
use infinispan::ch::address::Address;
use infinispan::ch::replicated_consistent_hash::ReplicatedConsistentHash;
use infinispan::commands::object::{CacheObject, InternalCacheValue};
use infinispan::commands::rpc::{CacheRpcCommand, CacheRpcPayload, ClusteredGet};
use infinispan::topology::cache_topology::{CacheTopology, ConsistentHash, Phase};
use infinispan::topology::messages::{ExceptionKind, Response, ResponseValue};
use infinispan::topology::support::BoxFuture;
use infinispan::topology::transport::RemoteError;
use infinispan::topology::wire::ObjectInput;

/// Node 0 of a view of two, answering every call with the next of `answers`.
struct Scripted(Mutex<Vec<RpcResult>>);

impl CacheTransport for Scripted {
    fn address(&self) -> Address {
        member(0)
    }
    fn view_id(&self) -> i32 {
        1
    }
    fn members(&self) -> Vec<Address> {
        vec![member(0), member(1)]
    }
    fn invoke(&self, _: &Address, _: Vec<u8>, _: Duration) -> BoxFuture<'static, RpcResult> {
        let next = self.0.lock().unwrap().remove(0);
        Box::pin(async move { next })
    }
    fn send(&self, _target: &Address, _request: Vec<u8>) {}

    fn invoke_on_all(&self, _: Vec<u8>, _: Duration) -> BoxFuture<'static, Vec<(Address, RpcResult)>> {
        Box::pin(async { Vec::new() })
    }
}

/// An engine on node 0 under a topology whose every segment only node 1 reads.
fn not_an_owner(answers: Vec<RpcResult>) -> Arc<CacheEngine> {
    let ch = ConsistentHash::Replicated(ReplicatedConsistentHash::new(vec![member(1)], None, vec![], vec![0; 256]));
    let topology = CacheTopology::new(2, 1, false, Some(ch), None, None, Phase::NoRebalance, vec![member(1)], None).unwrap();
    let source: TopologySource = Arc::new(move || Some(topology.clone()));
    CacheEngine::new(CacheConfig::new("c"), Arc::new(Scripted(Mutex::new(answers))), source)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_clustered_get_of_a_segment_not_read_here_is_answered_unsure() {
    let engine = not_an_owner(vec![]);
    let command = CacheRpcCommand {
        cache_name: "c".into(),
        payload: CacheRpcPayload::ClusteredGet(ClusteredGet { key: CacheObject::string("k"), segment: Some(3), flags: 0, is_write: false, topology_id: 2 }),
    };
    let answer = engine.handle_rpc(&command.to_bytes()).await.unwrap().expect("an answer");
    assert_eq!(ObjectInput::new(&answer).read_response().unwrap(), Response::Unsure);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_read_asks_again_after_an_unsure_answer() {
    let value = InternalCacheValue { internal_metadata: None, value: CacheObject::string("v"), mortal: None, transient: None, metadata: None };
    let found = Response::Successful(Some(Box::new(ResponseValue::InternalCacheValue(value))));
    let engine = not_an_owner(vec![Ok(Some(Response::Unsure)), Err(RemoteError::Suspect("left".into())), Ok(Some(found))]);
    assert_eq!(engine.get(&CacheObject::string("k")).await.unwrap(), Some(CacheObject::string("v")));
}

/// `RemoteGetSingleKeyCollector` throws on an exceptional answer: the read fails, it does not find the key absent.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_an_owner_answers_with_an_exception_fails() {
    let engine = not_an_owner(vec![Ok(Some(Response::exception(ExceptionKind::CacheException, Some("boom".into()))))]);
    let error = engine.get(&CacheObject::string("k")).await.unwrap_err();
    let CacheError::Remote(message) = error else { panic!("{error:?}") };
    assert!(message.starts_with("ISPN000217: Received exception from ") && message.ends_with(": boom"), "{message}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_read_the_transport_fails_returns_that_error() {
    let engine = not_an_owner(vec![Err(RemoteError::Other("no route".into()))]);
    assert_eq!(engine.get(&CacheObject::string("k")).await, Err(CacheError::Remote("no route".into())));
    let engine = not_an_owner(vec![Err(RemoteError::Timeout)]);
    assert!(matches!(engine.get(&CacheObject::string("k")).await, Err(CacheError::Timeout(_))));
}
