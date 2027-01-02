//! `distribution/TriangleExceptionDuringMarshallingTest`, adapted. A value is marshalled before a command exists
//! ([`UserValue::of`]), so nothing fails while a command is written. What can fail later is a member that cannot read
//! the value: here one whose schema lacks the type. Either way the segment's order must have no gap.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use infinispan::cache::testing::ReplCluster;
use infinispan::commands::object::{CacheObject, UserValue};
use infinispan::marshall::schema::Schema;
use infinispan::protostream::{self, Message, TagReader, TagWriter, TypeRef};

mod common_dist_cache;
use common_dist_cache::*;

/// A value that marshals, if `0`.
struct Value(bool);

impl Message for Value {
    const TYPE: TypeRef<'static> = TypeRef::Id(100_002);
    fn encode(&self, w: &mut TagWriter) -> protostream::Result<()> {
        if !self.0 {
            return Err(protostream::Error::Invalid("this value cannot be marshalled"));
        }
        w.write_string(1, "v");
        Ok(())
    }
    fn decode(r: &mut TagReader<'_>) -> protostream::Result<Self> {
        loop {
            match r.read_tag()? {
                0 => return Ok(Value(true)),
                tag => _ = r.skip_field(tag)?,
            }
        }
    }
}

/// Another type, so that a schema is not empty: an empty one refuses nothing.
struct Other;

impl Message for Other {
    const TYPE: TypeRef<'static> = TypeRef::Id(100_003);
    fn encode(&self, _w: &mut TagWriter) -> protostream::Result<()> {
        Ok(())
    }
    fn decode(_r: &mut TagReader<'_>) -> protostream::Result<Self> {
        Ok(Other)
    }
}

/// The node that cannot read [`Value`].
const DEAF: usize = 1;

/// Three members, two owners of each segment; member [`DEAF`] has a schema without [`Value`].
async fn cluster() -> ReplCluster {
    let mut schema = Schema::default();
    schema.message::<Other>().unwrap();
    let (schema, started) = (Arc::new(schema), AtomicUsize::new(0));
    ReplCluster::start_with(3, &[CACHE], move |c| {
        let c = c.distributed(2);
        if started.fetch_add(1, Ordering::SeqCst) == DEAF { c.with_schema(schema.clone()) } else { c }
    })
    .await
}

/// Two keys of one segment that member 0 is the primary owner of and member [`DEAF`] the backup.
fn keys_of_one_segment(c: &ReplCluster) -> (CacheObject, CacheObject) {
    let engine = c.cache(0, CACHE).engine().clone();
    let (a, b) = (c.address(0), c.address(DEAF));
    let mut keys = (0..).map(|i| s(&format!("key{i}"))).filter(|k| engine.owners_of(k).unwrap().1 == [a.clone(), b.clone()]);
    let first = keys.next().unwrap();
    let segment = engine.segment_of(&first).unwrap();
    let second = (0..).map(|i| s(&format!("other{i}"))).find(|k| engine.segment_of(k).unwrap() == segment).unwrap();
    (first, second)
}

/// `assertCleanFailure`: no lock is held, and a write of a good value to the same segment reaches every owner from
/// every member, which it cannot while an earlier number of the segment is missing.
async fn assert_clean_failure(c: &ReplCluster, failed: &CacheObject, same_segment: &CacheObject) {
    for node in 0..3 {
        eventually("no lock is held", || !c.cache(node, CACHE).engine().is_locked(failed)).await;
    }
    for origin in 0..3 {
        let (cache, value) = (c.cache(origin, CACHE), s(&format!("good{origin}")));
        tokio::time::timeout(Duration::from_secs(5), cache.put(same_segment, &value)).await.expect("the segment's order has a gap").unwrap();
        assert_eq!(c.cache(DEAF, CACHE).engine().local_get(same_segment), Some(value));
        tokio::time::timeout(Duration::from_secs(5), cache.remove(same_segment)).await.expect("the segment's order has a gap").unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_exception_during_marshalling_on_originator() {
    let c = cluster().await;
    let (key, other) = keys_of_one_segment(&c);
    assert!(UserValue::of(&Value(false)).is_err(), "there is no value to write");
    assert_clean_failure(&c, &key, &other).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_exception_during_marshalling_on_remote() {
    let c = cluster().await;
    let (key, other) = keys_of_one_segment(&c);
    let value = CacheObject::User(UserValue::of(&Value(true)).unwrap());
    for origin in 0..3 {
        let write = c.cache(origin, CACHE);
        let error = tokio::time::timeout(Duration::from_secs(5), write.put(&key, &value)).await.expect("no wait for the ack timeout").expect_err("a backup cannot read it");
        assert!(error.to_string().contains("Unknown type id : 100002"), "originator {origin}: {error}");
        assert_eq!(c.cache(DEAF, CACHE).engine().local_get(&key), None);
        assert_clean_failure(&c, &key, &other).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_exception_during_marshalling_on_remote_multi_key() {
    let c = cluster().await;
    let (key, other) = keys_of_one_segment(&c);
    let value = CacheObject::User(UserValue::of(&Value(true)).unwrap());
    for origin in 0..3 {
        let write = c.cache(origin, CACHE);
        let entries = [(key.clone(), value.clone())];
        let error = tokio::time::timeout(Duration::from_secs(5), write.put_all(&entries)).await.expect("no wait for the ack timeout").expect_err("a backup cannot read it");
        assert!(error.to_string().contains("Unknown type id : 100002"), "originator {origin}: {error}");
        assert_eq!(c.cache(DEAF, CACHE).engine().local_get(&key), None);
        assert_clean_failure(&c, &key, &other).await;
    }
}
