//! Upstream `MarshallExternalizersTest` and `ConcurrentMarshallerTest`: user values and byte arrays travel
//! through the marshaller between the nodes of a replicated cache. The user value here is a Java
//! serialization stream, which the cache carries without reading it.

use infinispan::cache::testing::ReplCluster;
use infinispan::cache::versioned::VersionedWrapper;
use infinispan::commands::object::CacheObject;
use infinispan::marshall::primitives::PrimitiveValue;

const CACHE: &str = "marshall";

fn user_value(s: &str) -> CacheObject {
    CacheObject::User(VersionedWrapper::encode_object(&CacheObject::string(s), 1).unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn replicate_a_user_value() {
    let c = ReplCluster::start(2, &[CACHE]).await;
    let (key, value) = (CacheObject::string("key"), user_value("k1"));
    c.cache(0, CACHE).put(&key, &value).await.unwrap();
    assert_eq!(c.cache(1, CACHE).get(&key).await.unwrap(), Some(value));
}

#[tokio::test(flavor = "multi_thread")]
async fn replicate_a_user_value_to_a_new_joining_node() {
    let c = ReplCluster::start(2, &[CACHE]).await;
    let joiner = c.add_node_and_join(&[CACHE], |cfg| cfg).await;
    c.wait_for_engines(std::time::Duration::from_secs(20)).await;
    let (key, value) = (CacheObject::string("key"), user_value("k2"));
    c.cache(0, CACHE).put(&key, &value).await.unwrap();
    assert_eq!(c.cache(joiner, CACHE).get(&key).await.unwrap(), Some(value));
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_writers() {
    let c = ReplCluster::start(2, &[CACHE]).await;
    let bytes = |s: String| CacheObject::Primitive(PrimitiveValue::ByteArray(s.into_bytes()));
    let writers: Vec<_> = (0..10)
        .map(|writer| {
            let cache = c.cache(0, CACHE);
            tokio::spawn(async move {
                for i in 0..10 {
                    cache.put(&bytes(format!("key-{writer}-{i}")), &bytes(format!("value-{writer}-{i}"))).await.unwrap();
                }
            })
        })
        .collect();
    for writer in writers {
        writer.await.unwrap();
    }
    for writer in 0..10 {
        for i in 0..10 {
            let got = c.cache(1, CACHE).get(&bytes(format!("key-{writer}-{i}"))).await.unwrap();
            assert_eq!(got, Some(bytes(format!("value-{writer}-{i}"))));
        }
    }
}
