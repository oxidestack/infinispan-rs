//! `Flag.FAIL_SILENTLY`: a write that fails returns nothing instead of the error
//! (`InvocationContextInterceptor.rethrowException`). `REPL_SYNC`.

mod common;

use std::sync::Arc;

use common::repl::{key_with_primary, s};
use infinispan::cache::testing::ReplCluster;
use infinispan::cache::write_pipeline::{AfterApplyHook, CacheError};
use infinispan::ch::address::Address;
use infinispan::commands::write::{WriteCommand, flags};
use infinispan::topology::support::BoxFuture;
use tokio::sync::Notify;

const CACHE: &str = "silent";

/// Holds the first write of node `node` after it was applied, while it still has the key's lock.
#[derive(Default)]
struct HoldFirstWrite {
    arrived: Notify,
    proceed: Notify,
    node: Option<Address>,
    held: std::sync::atomic::AtomicBool,
}

impl AfterApplyHook for HoldFirstWrite {
    fn after_apply(self: Arc<Self>, local: &Address, _command: &WriteCommand, _origin_local: bool) -> BoxFuture<'static, ()> {
        let first = self.node.as_ref() == Some(local) && !self.held.swap(true, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async move {
            if first {
                self.arrived.notify_one();
                self.proceed.notified().await;
            }
        })
    }
}

#[tokio::test]
async fn a_write_that_cannot_lock_fails_silently_when_asked_to() {
    let c = Arc::new(ReplCluster::start(2, &[CACHE]).await);
    let key = key_with_primary(&c, CACHE, 0);
    c.cache(0, CACHE).put(&key, &s("v")).await.unwrap();
    let hook = Arc::new(HoldFirstWrite { node: Some(c.address(0)), ..Default::default() });
    c.cache(0, CACHE).engine().set_after_apply_hook(Some(hook.clone()));
    let holder = {
        let (c, key) = (c.clone(), key.clone());
        tokio::spawn(async move { c.cache(0, CACHE).put(&key, &s("w")).await })
    };
    hook.arrived.notified().await;

    // on the primary and on the other member, which forwards the write to it
    for node in [0, 1] {
        let loud = c.cache(node, CACHE).with_flags(flags::ZERO_LOCK_ACQUISITION_TIMEOUT);
        let failed = loud.put(&key, &s("x")).await;
        assert!(matches!(failed, Err(CacheError::Timeout(_) | CacheError::Remote(_))), "node {node}: {failed:?}");

        let silent = c.cache(node, CACHE).with_flags(flags::ZERO_LOCK_ACQUISITION_TIMEOUT | flags::FAIL_SILENTLY);
        assert_eq!(silent.put(&key, &s("x")).await.unwrap(), None, "node {node}");
        assert_eq!(silent.remove(&key).await.unwrap(), None, "node {node}");
        assert!(!silent.remove_if(&key, &s("v")).await.unwrap(), "node {node}");
        assert!(!silent.replace_if(&key, &s("v"), &s("x")).await.unwrap(), "node {node}");
    }

    hook.proceed.notify_one();
    holder.await.unwrap().unwrap();
    for node in [0, 1] {
        assert_eq!(c.cache(node, CACHE).engine().local_get(&key), Some(s("w")), "node {node}");
    }
}
