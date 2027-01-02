//! `Flag.FAIL_SILENTLY`: a write that fails returns nothing instead of the error. Infinispan 15.0.19 drops the exception
//! on the originator (`InvocationContextInterceptor.rethrowException`); the flag never leaves it. Keycloak removes
//! session entries with it, next to `ZERO_LOCK_ACQUISITION_TIMEOUT`, so a key another write holds is left alone.

use std::sync::Arc;
use std::time::Duration;

use infinispan::cache::encoder_cache::Cache;
use infinispan::cache::testing::ReplCluster;
use infinispan::cache::write_pipeline::{CacheConfig, CacheEngine, CacheError, CacheTransport, RpcResult};
use infinispan::ch::address::Address;
use infinispan::commands::write::flags;
use infinispan::topology::support::BoxFuture;

mod common_dist_cache;
use common_dist_cache::*;

const SILENTLY: i64 = flags::FAIL_SILENTLY | flags::ZERO_LOCK_ACQUISITION_TIMEOUT;

/// The key's primary owner holds its lock; every node then writes the key.
async fn writes_of_a_locked_key(owners: Option<i32>) {
    let configure = move |c: CacheConfig| match owners {
        Some(n) => c.distributed(n),
        None => c,
    };
    let c = ReplCluster::start_with(3, &[CACHE], configure).await;
    let key = s("k");
    c.cache(0, CACHE).put(&key, &s("v")).await.unwrap();
    let primary = c.index_of(&c.cache(0, CACHE).engine().owners_of(&key).unwrap().0);
    let lock = c.cache(primary, CACHE).engine().lock_key(&key, Duration::from_secs(1)).await.unwrap();

    for node in 0..3 {
        let cache = c.cache(node, CACHE);
        let silently = cache.with_flags(SILENTLY);
        assert_eq!(silently.remove(&key).await, Ok(None), "node {node}");
        assert_eq!(silently.remove_if(&key, &s("v")).await, Ok(false), "node {node}");
        assert_eq!(silently.put(&key, &s("w")).await, Ok(None), "node {node}");
        assert_eq!(silently.replace(&key, &s("w")).await, Ok(None), "node {node}");
        assert_eq!(silently.put_all(&[(key.clone(), s("w"))]).await, Ok(()), "node {node}");
        // without the flag the caller hears of it
        let loud = cache.with_flags(flags::ZERO_LOCK_ACQUISITION_TIMEOUT);
        assert!(matches!(loud.remove(&key).await, Err(CacheError::Timeout(_))), "node {node}");
    }

    drop(lock);
    for node in 0..3 {
        assert_eq!(c.cache(node, CACHE).get(&key).await, Ok(Some(s("v"))), "node {node} wrote nothing");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_write_of_a_locked_key_fails_silently_in_a_repl_sync_cache() {
    writes_of_a_locked_key(None).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_write_of_a_locked_key_fails_silently_in_a_dist_sync_cache() {
    writes_of_a_locked_key(Some(2)).await;
}

/// A cluster of one member whose cache has no topology.
struct Alone(Address);

impl CacheTransport for Alone {
    fn address(&self) -> Address {
        self.0.clone()
    }

    fn view_id(&self) -> i32 {
        0
    }

    fn members(&self) -> Vec<Address> {
        vec![self.0.clone()]
    }

    fn invoke(&self, _target: &Address, _request: Vec<u8>, _timeout: Duration) -> BoxFuture<'static, RpcResult> {
        unreachable!("nobody to ask")
    }

    fn send(&self, _target: &Address, _request: Vec<u8>) {
        unreachable!("nobody to tell")
    }

    fn invoke_on_all(&self, _request: Vec<u8>, _timeout: Duration) -> BoxFuture<'static, Vec<(Address, RpcResult)>> {
        unreachable!("nobody to ask")
    }
}

/// `InvocationContextInterceptor.visitCommand` refuses a command of a cache that does not run before the handler that
/// drops exceptions is in place, so the flag does not hide it.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_to_a_cache_that_does_not_run_fails_aloud() {
    for config in [CacheConfig::new(CACHE), CacheConfig::new(CACHE).distributed(2)] {
        let me = ReplCluster::start(1, &[CACHE]).await.address(0);
        let cache = Cache::new(CacheEngine::new(config, Arc::new(Alone(me)), Arc::new(|| None))).with_flags(SILENTLY);
        assert_eq!(cache.put(&s("k"), &s("v")).await, Err(CacheError::NotRunning));
        assert_eq!(cache.remove_if(&s("k"), &s("v")).await, Err(CacheError::NotRunning));
        assert_eq!(cache.put_all(&[(s("k"), s("v"))]).await, Err(CacheError::NotRunning));
    }
}
