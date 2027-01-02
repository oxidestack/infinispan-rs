//! `distribution/{RemoteGetFailureTest,CacheStoppedDuringReadTest}` on the in-memory cluster: a read asks the owners one
//! after another, the next one as soon as the one before is slow.
//! `RemoteGetFailureTest#testOneOwnerSuspectedNoFilter` calls `RpcManager.invokeCommand` with a collector of its own,
//! which this crate does not have.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use infinispan::cache::testing::{Intercepted, ReplCluster, RpcInterceptor};
use infinispan::cache::write_pipeline::{CacheConfig, CacheError};
use infinispan::ch::address::Address;
use infinispan::commands::object::CacheObject;
use infinispan::commands::rpc::{CacheRpcCommand, CacheRpcPayload};
use infinispan::topology::messages::{ExceptionKind, Response};
use infinispan::topology::support::BoxFuture;
use tokio::sync::watch;
use tokio::task::JoinHandle;

mod common_dist_cache;
use common_dist_cache::*;

const REMOTE_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Clone)]
enum Owner {
    /// `FailingInterceptor`.
    Fails,
    /// `DelayingInterceptor`, until the sender is set.
    Waits(Arc<watch::Sender<bool>>),
}

/// What each owner does with a read, and the owners asked, in order.
#[derive(Default)]
struct Owners {
    behaviour: Mutex<HashMap<Address, Owner>>,
    asked: Mutex<Vec<Address>>,
}

impl RpcInterceptor for Owners {
    fn intercept(&self, _from: &Address, to: &Address, command: &CacheRpcCommand) -> BoxFuture<'static, Intercepted> {
        if !matches!(command.payload, CacheRpcPayload::ClusteredGet(_)) {
            return Box::pin(async { Intercepted::Deliver });
        }
        self.asked.lock().unwrap().push(to.clone());
        let owner = self.behaviour.lock().unwrap().get(to).cloned();
        Box::pin(async move {
            match owner {
                Some(Owner::Fails) => Intercepted::Answer(Some(Response::exception(ExceptionKind::CacheException, Some("Injected".into())))),
                Some(Owner::Waits(released)) => {
                    _ = released.subscribe().wait_for(|v| *v).await;
                    Intercepted::Deliver
                }
                None => Intercepted::Deliver,
            }
        })
    }
}

struct Fixture {
    c: Arc<ReplCluster>,
    owners: Arc<Owners>,
    key: CacheObject,
}

impl Fixture {
    /// Node 0 does not own the key; node 1 is its primary owner and node 2 its backup.
    async fn new() -> Self {
        let c = Arc::new(ReplCluster::start_with(3, &[CACHE], |c| CacheConfig { remote_timeout: REMOTE_TIMEOUT, ..c }.distributed(2)).await);
        let engine = c.cache(0, CACHE).engine().clone();
        let owned_by = [c.address(1), c.address(2)];
        let key = (0..).map(|i| s(&format!("k{i}"))).find(|k| engine.owners_of(k).unwrap() == (owned_by[0].clone(), owned_by.to_vec())).unwrap();
        c.cache(0, CACHE).put(&key, &s("value")).await.unwrap();
        for node in [1, 2] {
            assert_eq!(c.cache(node, CACHE).get(&key).await.unwrap(), Some(s("value")));
        }
        let owners = Arc::new(Owners::default());
        c.set_interceptor(Some(owners.clone()));
        Self { c, owners, key }
    }

    fn set(&self, node: usize, owner: Owner) {
        self.owners.behaviour.lock().unwrap().insert(self.c.address(node), owner);
    }

    fn delay(&self, node: usize) -> Arc<watch::Sender<bool>> {
        let released = Arc::new(watch::channel(false).0);
        self.set(node, Owner::Waits(released.clone()));
        released
    }

    fn read(&self) -> JoinHandle<(Result<Option<CacheObject>, CacheError>, Duration)> {
        let (cache, key, start) = (self.c.cache(0, CACHE), self.key.clone(), Instant::now());
        tokio::spawn(async move { (cache.get(&key).await, start.elapsed()) })
    }

    fn asked(&self) -> Vec<usize> {
        self.owners.asked.lock().unwrap().iter().map(|a| self.c.index_of(a)).collect()
    }

    async fn both_asked(&self) {
        eventually("both owners are asked", || self.asked() == [1, 2]).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_delayed() {
    let f = Fixture::new().await;
    let _held = f.delay(1);
    let (value, took) = f.read().await.unwrap();
    assert_eq!(value.unwrap(), Some(s("value")));
    // `StaggeredRequest`: the second owner is asked after a tenth of the timeout, divided by the owners
    assert!(took >= REMOTE_TIMEOUT / 20 && took < REMOTE_TIMEOUT, "{took:?}");
    assert_eq!(f.asked(), [1, 2]);
}

/// An owner that answers in time is the only one asked.
#[tokio::test(flavor = "multi_thread")]
async fn a_prompt_owner_is_the_only_one_asked() {
    let f = Fixture::new().await;
    assert_eq!(f.read().await.unwrap().0.unwrap(), Some(s("value")));
    tokio::time::sleep(REMOTE_TIMEOUT / 10).await;
    assert_eq!(f.asked(), [1]);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_exception_from_both_owners() {
    let f = Fixture::new().await;
    f.set(1, Owner::Fails);
    f.set(2, Owner::Fails);
    let error = f.read().await.unwrap().0.unwrap_err();
    assert!(error.to_string().contains("Injected"), "{error}");
}

/// Upstream asks for the exception of one owner and the delay of the other, whichever is first: here both ways round.
#[tokio::test(flavor = "multi_thread")]
async fn test_exception_from_one_owner_other_timeout() {
    for (fails, waits) in [(1, 2), (2, 1)] {
        let f = Fixture::new().await;
        f.set(fails, Owner::Fails);
        let _held = f.delay(waits);
        let (result, took) = f.read().await.unwrap();
        let error = result.unwrap_err();
        assert!(error.to_string().contains("Injected"), "{error}");
        assert!(took < REMOTE_TIMEOUT, "{took:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_both_owners_suspected() {
    let f = Fixture::new().await;
    let _held = (f.delay(1), f.delay(2));
    let read = f.read();
    f.both_asked().await;
    f.c.nodes.install_view(&[0], false);
    // every owner is lost: the read runs again in the topology without them
    assert_eq!(read.await.unwrap().0.unwrap(), None);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_one_owner_suspected() {
    let f = Fixture::new().await;
    let (first, _second) = (f.delay(1), f.delay(2));
    let read = f.read();
    f.both_asked().await;
    f.c.nodes.install_view(&[0, 1], false);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!read.is_finished(), "the owner that left fails the read");
    first.send_replace(true);
    assert_eq!(read.await.unwrap().0.unwrap(), Some(s("value")));
}

#[tokio::test(flavor = "multi_thread")]
async fn test_one_owner_suspected_other_timeout() {
    let f = Fixture::new().await;
    let _held = (f.delay(1), f.delay(2));
    let read = f.read();
    f.both_asked().await;
    f.c.nodes.install_view(&[0, 1], false);
    let (result, took) = read.await.unwrap();
    assert!(matches!(result, Err(CacheError::Timeout(_))), "{result:?}");
    assert!(took >= REMOTE_TIMEOUT, "{took:?}");
}

/// `CacheStoppedDuringReadTest#test`: the owner asked stops its cache before it answers.
#[tokio::test(flavor = "multi_thread")]
async fn test_cache_stopped_during_read() {
    let f = Fixture::new().await;
    let released = f.delay(1);
    let read = f.read();
    eventually("the owner is asked", || f.asked().first() == Some(&1)).await;
    f.c.stop_cache(1, CACHE).await;
    released.send_replace(true);
    assert_eq!(read.await.unwrap().0.unwrap(), Some(s("value")));
}
