//! A write forwarded to a primary owner that dies, over a real TCP stack. The primary is a process of its own, this
//! test binary run again, so that it can be stopped and killed. Java completes such a request with a
//! `CacheNotFoundResponse` once the view drops the member (`SingleTargetRequest.onNewView`) and
//! `StateTransferInterceptor` retries the write in the next topology.

use std::io::{BufRead, BufReader, Read};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use infinispan::cache::cluster_node::ClusterNode;
use infinispan::cache::encoder_cache::Cache;
use infinispan::cache::write_pipeline::CacheConfig;
use infinispan::commands::object::CacheObject;
use infinispan::topology::transport::TopologyTransport;
use jgroups::wire::address::Address as JAddress;

/// Set in the member process: the port of the member it joins.
const JOIN: &str = "DIST_PRIMARY_DEATH_JOIN";
const CLUSTER: &str = "primary-death";
const WAIT: Duration = Duration::from_secs(60);

fn stack_xml(initial_hosts: &str) -> String {
    format!(
        r#"<config>
            <TCP bind_addr="127.0.0.1" bind_port="0" port_range="0" sock_conn_timeout="300"/>
            <TCPPING initial_hosts="{initial_hosts}" port_range="0"/>
            <FD_ALL3 timeout="3s" interval="500ms"/>
            <VERIFY_SUSPECT2 timeout="500ms"/>
            <pbcast.NAKACK2/>
            <UNICAST3/>
            <pbcast.STABLE desired_avg_gossip="3s"/>
            <pbcast.GMS join_timeout="1s"/>
        </config>"#
    )
}

async fn member(initial_hosts: &str, owners: i32) -> (Arc<ClusterNode>, Cache) {
    let node = ClusterNode::start(&stack_xml(initial_hosts), CLUSTER, Duration::from_secs(30)).await.unwrap();
    let mut config = CacheConfig::new("dist").distributed(owners);
    config.remote_timeout = Duration::from_secs(20);
    let (cache, _) = node.start_cache(config).await.unwrap();
    (node, cache)
}

/// What the member process runs: it stays until its standard input closes. Without [`JOIN`] it does nothing.
#[tokio::test(flavor = "multi_thread")]
async fn member_process() {
    let Ok(join) = std::env::var(JOIN) else { return };
    let (port, owners) = join.split_once('/').unwrap();
    let (_node, _cache) = member(&format!("127.0.0.1[{port}]"), owners.parse().unwrap()).await;
    println!("\nJOINED");
    tokio::task::spawn_blocking(|| std::io::stdin().read_to_end(&mut Vec::new())).await.unwrap().unwrap();
}

/// The member process, killed when dropped.
struct Primary(Child);

impl Primary {
    fn spawn(port: u16, owners: i32) -> Primary {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "member_process", "--nocapture"])
            .env(JOIN, format!("{port}/{owners}"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let out = BufReader::new(child.stdout.take().unwrap());
        let primary = Primary(child);
        assert!(out.lines().any(|l| l.unwrap() == "JOINED"), "the member process never joined");
        primary
    }

    /// Stops the process where it is: what is sent to it from now on is never answered.
    fn freeze(&self) {
        assert!(Command::new("kill").args(["-STOP", &self.0.id().to_string()]).status().unwrap().success());
    }

    fn kill(&mut self) {
        self.0.kill().unwrap();
        self.0.wait().unwrap();
    }
}

impl Drop for Primary {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// A node of this process and a member process, both owning the cache, and a key whose primary is the member process.
async fn cluster(owners: i32) -> (Arc<ClusterNode>, Cache, Primary, CacheObject) {
    let (node, cache) = member("", owners).await;
    let port = match node.transport.transport().physical_address() {
        JAddress::IpAddress { port, .. } => port,
        other => panic!("expected an IpAddress, got {other:?}"),
    };
    let primary = tokio::task::spawn_blocking(move || Primary::spawn(port, owners)).await.unwrap();
    let me = node.transport.address();
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        // the rebalance is over once the other member is the primary of some key and both own every segment
        let key = (0..1000).map(|i| CacheObject::string(&format!("k{i}"))).find(|k| {
            cache.engine().owners_of(k).is_ok_and(|(primary, all)| primary != me && all.len() == owners as usize)
        });
        let stable = node.node.ltm.cache_topology("dist").is_some_and(|t| t.pending_ch.is_none() && t.members().len() == 2);
        if let Some(key) = key.filter(|_| stable) {
            return (node, cache, primary, key);
        }
        assert!(tokio::time::Instant::now() < deadline, "no rebalance");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_in_flight_to_a_primary_that_dies_is_retried() {
    let (node, cache, mut primary, key) = cluster(2).await;
    primary.freeze();
    let write = {
        let (cache, key) = (cache.clone(), key.clone());
        tokio::spawn(async move { cache.put(&key, &CacheObject::string("v")).await })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!write.is_finished());
    primary.kill();
    write.await.unwrap().expect("the write is retried on the new primary");
    assert_eq!(cache.get(&key).await.unwrap(), Some(CacheObject::string("v")));
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_to_a_primary_that_has_just_died_is_retried() {
    let (node, cache, mut primary, key) = cluster(2).await;
    primary.kill();
    cache.put(&key, &CacheObject::string("v")).await.expect("the write is retried on the new primary");
    assert_eq!(cache.get(&key).await.unwrap(), Some(CacheObject::string("v")));
    node.stop().await;
}

/// A stream's request in flight is answered by the view too, and the iteration asks the survivors again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_count_in_flight_to_a_member_that_dies_ends_with_what_the_survivors_hold() {
    let (node, cache, mut other, _) = cluster(1).await;
    for i in 0..100 {
        cache.put(&CacheObject::string(&format!("e{i}")), &CacheObject::string("v")).await.unwrap();
    }
    other.freeze();
    let count = {
        let cache = cache.clone();
        tokio::spawn(async move { cache.entry_stream().count().await })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!count.is_finished());
    other.kill();
    // one owner: what the dead member held is gone
    assert_eq!(count.await.unwrap().unwrap(), cache.size() as u64);
    node.stop().await;
}
