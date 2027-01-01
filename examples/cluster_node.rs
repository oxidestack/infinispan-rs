//! The Rust member of the mixed cluster: `cluster_node <stack file> <cluster> <name>`, a REPL_SYNC cache "repl" with
//! the schema of upstream-tools/topology-vectors' AppTypes. It speaks the lines of upstream-tools/cluster's
//! ClusterMember.java; upstream-tools/cluster/cluster.py drives both.

use std::io::BufRead;
use std::sync::Arc;
use std::time::Duration;

use infinispan::cache::cluster_node::ClusterNode;
use infinispan::cache::encoder_cache::Cache;
use infinispan::cache::write_pipeline::CacheConfig;
use infinispan::commands::object::{CacheObject, UserValue};
use infinispan::marshall::schema::{BiFunction, JavaHashCode, Schema};
use infinispan::protostream::{self, Message, TagReader, TagWriter, TypeRef};
use infinispan::topology::transport::TopologyTransport;

/// The messages of `AppTypes` that hold one string in field 1.
macro_rules! one_string_message {
    ($name:ident, $id:literal) => {
        #[derive(PartialEq)]
        struct $name(String);

        impl Message for $name {
            const TYPE: TypeRef<'static> = TypeRef::Id($id);

            fn encode(&self, w: &mut TagWriter) -> protostream::Result<()> {
                w.write_string(1, &self.0);
                Ok(())
            }

            fn decode(r: &mut TagReader<'_>) -> protostream::Result<Self> {
                let mut value = String::new();
                loop {
                    match r.read_tag()? {
                        0 => return Ok($name(value)),
                        10 => value = r.read_string()?.into_owned(),
                        tag => {
                            r.skip_field(tag)?;
                        }
                    }
                }
            }
        }
    };
}

one_string_message!(Key, 100002);
one_string_message!(Append, 100003);

#[derive(PartialEq)]
struct Item {
    name: String,
    version: i64,
}

impl Message for Item {
    const TYPE: TypeRef<'static> = TypeRef::Id(100001);

    fn encode(&self, w: &mut TagWriter) -> protostream::Result<()> {
        w.write_string(1, &self.name);
        w.write_int64(2, self.version);
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> protostream::Result<Self> {
        let mut item = Item { name: String::new(), version: 0 };
        loop {
            match r.read_tag()? {
                0 => return Ok(item),
                10 => item.name = r.read_string()?.into_owned(),
                16 => item.version = r.read_int64()?,
                tag => {
                    r.skip_field(tag)?;
                }
            }
        }
    }
}

impl JavaHashCode for Key {
    fn java_hash_code(&self) -> i32 {
        self.0.encode_utf16().fold(0i32, |h, c| h.wrapping_mul(31).wrapping_add(c as i32))
    }
}

impl BiFunction for Append {
    fn apply(&self, _key: &CacheObject, value: Option<&CacheObject>) -> infinispan::marshall::Result<Option<CacheObject>> {
        if self.0.is_empty() {
            return Ok(None);
        }
        let next = match value {
            Some(CacheObject::User(u)) => {
                let item: Item = u.message()?;
                Item { name: item.name + &self.0, version: item.version + 1 }
            }
            _ => Item { name: self.0.clone(), version: 1 },
        };
        Ok(Some(object(&next)))
    }
}

fn object(m: &impl Message) -> CacheObject {
    CacheObject::User(UserValue::of(m).expect("a message of the schema"))
}

/// A key written as `@id` is the registered message Key, any other a string.
fn key(k: &str) -> CacheObject {
    match k.strip_prefix('@') {
        Some(id) => object(&Key(id.into())),
        None => CacheObject::string(k),
    }
}

fn item(name: String) -> CacheObject {
    object(&Item { name, version: 1 })
}

fn name(value: Option<CacheObject>) -> String {
    match value {
        None => "null".into(),
        Some(CacheObject::User(u)) => u.message::<Item>().map_or_else(|e| format!("undecodable:{e}"), |i| i.name),
        Some(other) => format!("unexpected:{other:?}"),
    }
}

fn java_string_hash(s: &str) -> i32 {
    s.encode_utf16().fold(0i32, |h, c| h.wrapping_mul(31).wrapping_add(c as i32))
}

/// Every warning and error of the crates on stderr, where cluster.py keeps them.
struct Stderr;

impl log::Log for Stderr {
    fn enabled(&self, m: &log::Metadata) -> bool {
        m.level() <= log::max_level()
    }

    fn log(&self, r: &log::Record) {
        if self.enabled(r.metadata()) {
            eprintln!("log {} {} {}", r.level(), r.target(), r.args());
        }
    }

    fn flush(&self) {}
}

async fn answer(node: &ClusterNode, cache: &Cache, p: &[&str]) -> Result<String, Box<dyn std::error::Error>> {
    let local = |k: &str| cache.engine().local_get(&key(k));
    Ok(match *p {
        ["put", k, v] => format!("OK {}", name(cache.put(&key(k), &item(v.into())).await?)),
        ["remove", k] => format!("OK {}", name(cache.remove(&key(k)).await?)),
        ["compute", k, suffix] => {
            let f = UserValue::of(&Append(suffix.into()))?;
            format!("OK {}", name(cache.compute(&key(k), f).await?))
        }
        ["alien", prefix] => {
            // a type id no member has registered, under a key a Java member is the primary of, so it arrives there
            let alien = infinispan::protostream::wrapped::Value::Message { ty: TypeRef::Id(100009), body: Vec::new().into() };
            let t = node.node.ltm.cache_topology(cache.name()).ok_or("no topology")?;
            let ch = t.current_ch.as_ref().ok_or("no consistent hash")?.as_replicated();
            let me = node.transport.address();
            let mut remote = None;
            for i in 0..1000 {
                let k = CacheObject::string(&format!("{prefix}-{i}"));
                if ch.locate_owners_for_segment(cache.engine().segment_of(&k)? as usize).first() != Some(&me) {
                    remote = Some(k);
                    break;
                }
            }
            match cache.put(&remote.ok_or("no key of another primary")?, &CacheObject::User(UserValue::new(alien.to_bytes()))).await {
                Ok(_) => "OK accepted".into(),
                Err(e) => match e.to_string().split_once("Unknown type id : ") {
                    Some((_, id)) => format!("OK refused {}", id.chars().take_while(char::is_ascii_digit).collect::<String>()),
                    None => format!("ERROR {e}"),
                },
            }
        }
        ["get", k] => format!("VALUE {}", name(local(k))),
        ["fill", prefix, n] => {
            for i in 0..n.parse::<usize>()? {
                cache.put(&key(&format!("{prefix}{i}")), &item(format!("v{i}"))).await?;
            }
            "OK".into()
        }
        ["check", prefix, n] => {
            let bad = (0..n.parse::<usize>()?).filter(|i| name(local(&format!("{prefix}{i}"))) != format!("v{i}")).count();
            format!("BAD {bad}")
        }
        ["size"] => format!("SIZE {}", cache.size()),
        ["view"] => format!("VIEW {}", node.transport.members().len()),
        ["topology"] => {
            let t = node.node.ltm.cache_topology(cache.name()).ok_or("no topology")?;
            let ch = t.current_ch.as_ref().ok_or("no consistent hash")?.as_replicated();
            let table = ch.routing_table_as_string(|_| String::new());
            format!("TOPOLOGY {} {:?} {} {}", t.topology_id, t.phase, t.members().len(), java_string_hash(&table))
        }
        _ => format!("ERROR unknown command {p:?}"),
    })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    log::set_logger(&Stderr).map_err(|e| e.to_string())?;
    log::set_max_level(log::LevelFilter::Info);
    let args: Vec<String> = std::env::args().collect();
    let [_, stack, cluster, _name] = &args[..] else { return Err("cluster_node <stack file> <cluster> <name>".into()) };

    let node = ClusterNode::start(&std::fs::read_to_string(stack)?, cluster, Duration::from_secs(60)).await?;
    let mut schema = Schema::default();
    schema.comparable::<Item>()?;
    schema.key::<Key>()?;
    schema.bi_function::<Append>()?;
    let mut config = CacheConfig::new("repl").with_schema(Arc::new(schema));
    config.remote_timeout = Duration::from_secs(30);
    config.state_transfer_timeout = Duration::from_secs(60);
    let (cache, _) = node.start_cache(config).await.map_err(|e| e.0)?;
    println!("JOINED");

    let (tx, mut lines) = tokio::sync::mpsc::unbounded_channel();
    std::thread::spawn(move || {
        for line in std::io::stdin().lock().lines().map_while(Result::ok) {
            let _ = tx.send(line);
        }
    });
    while let Some(line) = lines.recv().await {
        let p: Vec<&str> = line.split(' ').collect();
        if p == ["leave"] {
            node.stop().await;
            println!("LEFT");
            return Ok(());
        }
        match answer(&node, &cache, &p).await {
            Ok(a) => println!("{a}"),
            Err(e) => println!("ERROR {e}"),
        }
    }
    Ok(())
}
