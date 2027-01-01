//! `UnsureResponse`: a node asked for a key of a segment it does not read (a rebalance moved it) says so, and the
//! reader asks again rather than take the key as absent.

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::member;
use infinispan::cache::write_pipeline::{CacheConfig, CacheEngine, CacheTransport, RpcResult, TopologySource};
use infinispan::ch::address::Address;
use infinispan::ch::replicated_consistent_hash::ReplicatedConsistentHash;
use infinispan::commands::object::{CacheObject, InternalCacheValue};
use infinispan::commands::rpc::{CacheRpcCommand, CacheRpcPayload, ClusteredGet};
use infinispan::topology::cache_topology::{CacheTopology, ConsistentHash, Phase};
use infinispan::topology::messages::{Response, ResponseValue};
use infinispan::topology::support::BoxFuture;
use infinispan::topology::wire::ObjectInput;

/// Node 0 of a view of two, answering every call with the next of `answers`.
struct Scripted(Mutex<Vec<Response>>);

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
        Box::pin(async move { Ok(Some(next)) })
    }
    fn invoke_on_all(&self, _: Vec<u8>, _: Duration) -> BoxFuture<'static, Vec<(Address, RpcResult)>> {
        Box::pin(async { Vec::new() })
    }
}

/// An engine on node 0 under a topology whose every segment only node 1 reads.
fn not_an_owner(answers: Vec<Response>) -> Arc<CacheEngine> {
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
    let value = InternalCacheValue { value: CacheObject::string("v"), mortal: None, transient: None, metadata: None };
    let engine = not_an_owner(vec![Response::Unsure, Response::Successful(Some(Box::new(ResponseValue::InternalCacheValue(value))))]);
    assert_eq!(engine.get(&CacheObject::string("k")).await.unwrap(), Some(CacheObject::string("v")));
}
