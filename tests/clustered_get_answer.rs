//! What a node answers a `ClusteredGetCommand` with: the `InternalCacheValue` of the entry it holds, with the
//! timestamps and durations upstream's `InternalEntryFactoryImpl.createValue` gives it.

use infinispan::cache::container::wall_clock_ms;
use infinispan::cache::testing::ReplCluster;
use infinispan::commands::metadata::{Expiry, Metadata, NumericVersion};
use infinispan::commands::object::{CacheObject, InternalCacheValue};
use infinispan::commands::rpc::{CacheRpcCommand, CacheRpcPayload, ClusteredGet};
use infinispan::topology::messages::{Response, ResponseValue};
use infinispan::topology::wire::ObjectInput;

#[tokio::test(flavor = "multi_thread")]
async fn a_clustered_get_answer_keeps_the_entrys_times() {
    let cluster = ReplCluster::start(1, &["c"]).await;
    let engine = cluster.cache(0, "c").engine().clone();
    let (created, used) = (wall_clock_ms() - 10, wall_clock_ms() - 5);
    for (key, lifespan, max_idle, mortal, transient) in [
        ("immortal", -1, -1, None, None),
        ("mortal", 60_000, -1, Some((created, 60_000)), None),
        ("transient", -1, 70_000, None, Some((used, 70_000))),
        ("both", 60_000, 70_000, Some((created, 60_000)), Some((used, 70_000))),
    ] {
    for version in [None, Some(NumericVersion(7))] {
        let key = CacheObject::string(key);
        let metadata = Metadata { expiry: Expiry::Expirable { lifespan, max_idle }, version };
        engine.container.put_with_times(key.clone(), CacheObject::string("v"), Some(metadata), 0, created, used);
        let command = CacheRpcCommand {
            cache_name: "c".into(),
            payload: CacheRpcPayload::ClusteredGet(ClusteredGet { key: key.clone(), segment: Some(0), flags: 0, is_write: false, topology_id: engine.topology_id().unwrap() }),
        };
        let answer = engine.handle_rpc(&command.to_bytes()).await.unwrap().expect("an answer");
        let Response::Successful(Some(value)) = ObjectInput::new(&answer).read_response().unwrap() else { panic!("no value for {key:?}") };
        let ResponseValue::InternalCacheValue(InternalCacheValue { mortal: m, transient: t, metadata: kept, .. }) = *value else { panic!("not a cache value") };
        assert_eq!((m, t, kept), (mortal, transient, version.map(|_| metadata)), "{key:?}");
    }
    }
}
