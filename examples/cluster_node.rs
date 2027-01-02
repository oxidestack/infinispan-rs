//! The Rust member of the mixed cluster: `cluster_node <stack file> <cluster> <name> [<owners> [<site> <rack>
//! <machine>]]`, a cache "repl", REPL_SYNC or, with a number of owners that is not 0, DIST_SYNC, with the schema of
//! upstream-tools/topology-vectors' AppTypes. It speaks the lines of upstream-tools/cluster's ClusterMember.java;
//! upstream-tools/cluster/cluster.py drives both.

use std::io::BufRead;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use infinispan::cache::cluster_node::ClusterNode;
use infinispan::cache::encoder_cache::Cache;
use infinispan::cache::stream::{CacheStream, StreamIterator};
use infinispan::cache::write_pipeline::CacheConfig;
use infinispan::commands::metadata::{Expiry, Metadata};
use infinispan::commands::object::{CacheObject, UserValue};
use infinispan::commands::write::flags;
use infinispan::commands::stream::StreamItem;
use infinispan::manager::{CacheManager, ClusterExecutionPolicy, ClusterExecutor};
use infinispan::marshall::primitives::PrimitiveValue;
use infinispan::marshall::schema::{BiFunction, CacheConsumer, EntryFunction, EntryPredicate, FlatMapper, JavaHashCode, ManagerFunction, Runnable, Schema};
use infinispan::topology::messages::{ExceptionKind, Throwable};
use infinispan::protostream::{self, Message, TagReader, TagWriter, TypeRef};
use infinispan::remoting::transport::TransportTopology;
use infinispan::topology::cache_topology::ConsistentHash;
use infinispan::topology::support::BoxFuture;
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
one_string_message!(EntryNamed, 100005);

/// An entry's key, or with `true` its item's name.
struct EntryPart(bool);

impl Message for EntryPart {
    const TYPE: TypeRef<'static> = TypeRef::Id(100006);

    fn encode(&self, w: &mut TagWriter) -> protostream::Result<()> {
        w.write_bool(1, self.0);
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> protostream::Result<Self> {
        let mut name = false;
        loop {
            match r.read_tag()? {
                0 => return Ok(EntryPart(name)),
                8 => name = r.read_bool()?,
                tag => {
                    r.skip_field(tag)?;
                }
            }
        }
    }
}

impl EntryPredicate for EntryNamed {
    fn test_entry(&self, _key: &CacheObject, value: &CacheObject) -> infinispan::marshall::Result<bool> {
        Ok(name(Some(value.clone())).starts_with(&self.0))
    }
}

impl EntryFunction for EntryPart {
    fn apply_entry(&self, key: &CacheObject, value: &CacheObject) -> infinispan::marshall::Result<CacheObject> {
        Ok(if self.0 { CacheObject::string(&name(Some(value.clone()))) } else { key.clone() })
    }
}

/// `AppTypes.Keep`, which keeps the value it computes on.
struct Keep;

/// `AppTypes.RemoveKey`, which removes the key a `forEach` gives it.
struct RemoveKey;

/// `AppTypes.Relifespan`, which gives the entry a `forEach` gives it this many milliseconds to live.
struct Relifespan(i64);

struct Letters;
struct GroupAndCount;

macro_rules! empty_message {
    ($name:ident, $id:literal) => {
        impl Message for $name {
            const TYPE: TypeRef<'static> = TypeRef::Id($id);

            fn encode(&self, _w: &mut TagWriter) -> protostream::Result<()> {
                Ok(())
            }

            fn decode(r: &mut TagReader<'_>) -> protostream::Result<Self> {
                loop {
                    match r.read_tag()? {
                        0 => return Ok($name),
                        tag => {
                            r.skip_field(tag)?;
                        }
                    }
                }
            }
        }
    };
}

empty_message!(Keep, 100020);
empty_message!(RemoveKey, 100021);
// `AppTypes.Letters`, a `flatMap`, and `AppTypes.GroupAndCount`, a collector's supplier.
empty_message!(Letters, 100023);
empty_message!(GroupAndCount, 100024);

impl FlatMapper for Letters {
    fn apply(&self, value: &CacheObject) -> infinispan::marshall::Result<Vec<CacheObject>> {
        Ok(value.as_str().unwrap_or_default().chars().map(|c| CacheObject::string(&c.to_string())).collect())
    }
}

impl Message for Relifespan {
    const TYPE: TypeRef<'static> = TypeRef::Id(100022);

    fn encode(&self, w: &mut TagWriter) -> protostream::Result<()> {
        w.write_int64(1, self.0);
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> protostream::Result<Self> {
        let mut millis = 0;
        loop {
            match r.read_tag()? {
                0 => return Ok(Relifespan(millis)),
                8 => millis = r.read_int64()?,
                tag => {
                    r.skip_field(tag)?;
                }
            }
        }
    }
}

impl BiFunction for Keep {
    fn apply(&self, _key: &CacheObject, value: Option<&CacheObject>) -> infinispan::marshall::Result<Option<CacheObject>> {
        Ok(value.cloned())
    }
}

/// `Flag.ZERO_LOCK_ACQUISITION_TIMEOUT, FAIL_SILENTLY, IGNORE_RETURN_VALUES`, as Keycloak's consumers write.
const SILENTLY: i64 = flags::ZERO_LOCK_ACQUISITION_TIMEOUT | flags::FAIL_SILENTLY | flags::IGNORE_RETURN_VALUES;

impl CacheConsumer for RemoveKey {
    fn accept<'a>(&'a self, cache: &'a Cache, item: &'a StreamItem) -> BoxFuture<'a, infinispan::marshall::Result<()>> {
        Box::pin(async move {
            if let StreamItem::Object(key) = item
                && let Err(e) = cache.with_flags(SILENTLY).remove(key).await
            {
                log::warn!("forEach remove: {e}");
            }
            Ok(())
        })
    }
}

impl CacheConsumer for Relifespan {
    fn accept<'a>(&'a self, cache: &'a Cache, item: &'a StreamItem) -> BoxFuture<'a, infinispan::marshall::Result<()>> {
        Box::pin(async move {
            if let StreamItem::Entry(e) = item {
                let metadata = Metadata { expiry: Expiry::Expirable { lifespan: self.0, max_idle: -1 }, version: None };
                let keep = UserValue::of(&Keep).map_err(|e| infinispan::marshall::error::Error::Malformed(e.to_string()))?;
                if let Err(e) = cache.with_flags(SILENTLY).compute_if_present_with_metadata(&e.key, keep, metadata).await {
                    log::warn!("forEach lifespan: {e}");
                }
            }
            Ok(())
        })
    }
}

/// A key or a mapped object as the member's line protocol writes it.
fn written(o: &CacheObject) -> String {
    match o {
        CacheObject::User(u) => u.message::<Key>().map_or_else(|e| format!("undecodable:{e}"), |k| format!("@{}", k.0)),
        other => other.as_str().map_or_else(|| format!("unexpected:{other:?}"), ToString::to_string),
    }
}

/// `stream ... <filter> <map>`: a filter on the values' prefix or `-`, and `key`, `name` or `-`.
fn stream(cache: &Cache, filter: &str, map: &str) -> Result<CacheStream, Box<dyn std::error::Error>> {
    let mut s = cache.entry_stream().distributed_batch_size(7);
    if filter != "-" {
        s = s.filter(UserValue::of(&EntryNamed(filter.into()))?);
    }
    if map != "-" {
        s = s.map(UserValue::of(&EntryPart(map == "name"))?);
    }
    Ok(s)
}

/// How many results an iteration gave, and the sum of their Java hash codes: an entry twice or not at all changes both.
#[derive(Default)]
struct Results {
    count: usize,
    hash: i32,
}

impl Results {
    /// Reads up to `n` results; false once the iterator ended.
    async fn read(&mut self, i: &mut StreamIterator, n: usize) -> Result<bool, Box<dyn std::error::Error>> {
        for _ in 0..n {
            let Some(item) = i.next().await? else { return Ok(false) };
            let result = match item {
                StreamItem::Entry(e) => format!("{}={}", written(&e.key), name(Some(e.value))),
                StreamItem::Object(o) => written(&o),
            };
            self.count += 1;
            self.hash = self.hash.wrapping_add(java_string_hash(&result));
        }
        Ok(true)
    }
}

/// An iteration `sopen` started and `sdrain` finishes.
type Held = Option<(StreamIterator, Results)>;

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

/// The node's name and what the cluster executor ran on it, in order.
struct Seen {
    name: String,
    ran: Mutex<Vec<String>>,
}

fn ran(manager: &CacheManager, what: &str) {
    if let Some(seen) = manager.component::<Seen>() {
        seen.ran.lock().unwrap().push(what.into());
    }
}

/// A message without fields, and the manager function it is.
macro_rules! empty_function {
    ($name:ident, $id:literal, |$manager:ident| $body:expr) => {
        struct $name;

        impl Message for $name {
            const TYPE: TypeRef<'static> = TypeRef::Id($id);

            fn encode(&self, _w: &mut TagWriter) -> protostream::Result<()> {
                Ok(())
            }

            fn decode(r: &mut TagReader<'_>) -> protostream::Result<Self> {
                loop {
                    match r.read_tag()? {
                        0 => return Ok($name),
                        tag => {
                            r.skip_field(tag)?;
                        }
                    }
                }
            }
        }

        impl ManagerFunction for $name {
            fn apply(&self, $manager: &CacheManager) -> Result<CacheObject, Throwable> {
                $body
            }
        }
    };
}

// Keycloak's `ReloadCertificateFunction`, whose type id it is
empty_function!(ReloadCertificate, 65615, |m| {
    ran(m, "reload");
    Ok(CacheObject::Null)
});
empty_function!(Report, 100011, |m| {
    let seen = m.component::<Seen>().expect("registered at the start");
    let ran = std::mem::take(&mut *seen.ran.lock().unwrap());
    Ok(CacheObject::string(&format!("{}={}", seen.name, ran.join(","))))
});
// a type no Java member has
empty_function!(Alien, 100014, |_m| Ok(CacheObject::Null));

one_string_message!(Record, 100010);
one_string_message!(Fail, 100012);

impl Runnable for Record {
    fn run(&self, manager: &CacheManager) -> Result<(), Throwable> {
        match self.0.as_str() {
            // keeps its blocking thread long enough for the next command to find the executor full
            "hold" => std::thread::sleep(Duration::from_secs(3)),
            text => ran(manager, text),
        }
        Ok(())
    }
}

impl ManagerFunction for Fail {
    fn apply(&self, _manager: &CacheManager) -> Result<CacheObject, Throwable> {
        Err(Throwable::new(ExceptionKind::Generic("java.lang.IllegalStateException".into()), Some(self.0.clone())))
    }
}

fn describe(answer: Result<CacheObject, Throwable>) -> String {
    match answer {
        Ok(CacheObject::Null) => "null".into(),
        Ok(CacheObject::Primitive(PrimitiveValue::Str(s))) => s,
        Ok(other) => format!("unexpected:{other:?}"),
        Err(t) => {
            let message = t.message.unwrap_or_default();
            if let Some((_, id)) = message.split_once("Unknown type id : ") {
                return format!("unknown:{}", id.chars().take_while(char::is_ascii_digit).collect::<String>());
            }
            let class = match &t.kind {
                ExceptionKind::Generic(class) => class.rsplit('.').next().unwrap_or_default().to_string(),
                other => format!("{other:?}"),
            };
            format!("{class}:{message}")
        }
    }
}

/// Submits `function` to every member and joins, sorted, what each answered or failed with.
async fn collect<F: Message + ManagerFunction + 'static>(executor: &ClusterExecutor, function: F) -> Result<String, Throwable> {
    let answers = Arc::new(Mutex::new(Vec::new()));
    let into = answers.clone();
    executor
        .submit_consumer(function, move |_, answer| {
            into.lock().unwrap().push(describe(answer));
            Ok(())
        })
        .await?;
    let mut answers = std::mem::take(&mut *answers.lock().unwrap());
    answers.sort();
    Ok(answers.join(";"))
}

fn thrown(t: Throwable) -> String {
    format!("{:?} {}", t.kind, t.message.unwrap_or_default())
}

/// Java's name of a `ClusterExecutionPolicy`.
fn parse_policy(name: &str) -> Result<ClusterExecutionPolicy, String> {
    use ClusterExecutionPolicy::*;
    Ok(match name {
        "SAME_MACHINE" => SameMachine,
        "DIFFERENT_MACHINE" => DifferentMachine,
        "SAME_RACK" => SameRack,
        "DIFFERENT_RACK" => DifferentRack,
        "SAME_SITE" => SameSite,
        "DIFFERENT_SITE" => DifferentSite,
        _ => return Err(format!("unknown policy {name}")),
    })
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

/// `<prefix>0`.. with the values `fill` writes.
fn batch(prefix: &str, n: usize) -> Vec<(CacheObject, CacheObject)> {
    (0..n).map(|i| (key(&format!("{prefix}{i}")), item(format!("v{i}")))).collect()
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

async fn answer(node: &ClusterNode, cache: &Cache, held: &mut Held, p: &[&str]) -> Result<String, Box<dyn std::error::Error>> {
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
            let ch = t.current_ch.as_ref().ok_or("no consistent hash")?;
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
        ["fillall", prefix, n] => {
            cache.put_all(&batch(prefix, n.parse()?)).await?;
            "OK".into()
        }
        ["refill", prefix, n] => {
            let entries = batch(prefix, n.parse()?);
            let previous = cache.get_and_put_all(&entries).await?;
            // the values are written again as they are, so each previous one is the one being written
            let same = previous.into_iter().filter(|(k, v)| entries.iter().any(|(key, value)| key == k && name(Some(v.clone())) == name(Some(value.clone())))).count();
            format!("OK {same}")
        }
        ["read", k] => format!("VALUE {}", name(cache.get(&key(k)).await?)),
        ["checkr", prefix, n] => {
            let mut bad = 0;
            for i in 0..n.parse::<usize>()? {
                bad += usize::from(name(cache.get(&key(&format!("{prefix}{i}"))).await?) != format!("v{i}"));
            }
            format!("BAD {bad}")
        }
        ["check", prefix, n] => {
            let bad = (0..n.parse::<usize>()?).filter(|i| name(local(&format!("{prefix}{i}"))) != format!("v{i}")).count();
            format!("BAD {bad}")
        }
        ["reload"] => format!("OK {}", collect(&node.executor(), ReloadCertificate).await.map_err(thrown)?),
        ["record", text] => {
            node.executor().submit(Record(text.into())).await.map_err(thrown)?;
            "OK".into()
        }
        ["seen"] => format!("OK {}", collect(&node.executor(), Report).await.map_err(thrown)?),
        ["fail", message] => format!("OK {}", collect(&node.executor(), Fail(message.into())).await.map_err(thrown)?),
        ["alienfn"] => format!("OK {}", collect(&node.executor(), Alien).await.map_err(thrown)?),
        ["pool", threads, queue] => {
            node.manager().set_blocking_pool(threads.parse::<NonZeroUsize>()?, queue.parse()?);
            "OK".into()
        }
        ["where", policy] => {
            let there = node.executor().filter_targets_by_policy(parse_policy(policy)?).map_err(thrown)?;
            let seen = collect(&there, Report).await.map_err(thrown)?;
            let names: Vec<&str> = seen.split(';').map(|s| s.split('=').next().unwrap_or_default()).collect();
            format!("OK {}", names.join(";"))
        }
        ["stream", "count", filter, map] => format!("OK {}", stream(cache, filter, map)?.count().await?),
        ["stream", "iterate", filter, map] => {
            let mut seen = Results::default();
            seen.read(&mut stream(cache, filter, map)?.iterator(), usize::MAX).await?;
            format!("OK {} {}", seen.count, seen.hash)
        }
        ["collect", filter] => {
            let s = stream(cache, filter, "name")?.flat_map(UserValue::of(&Letters)?);
            let groups = s.group_and_count(UserValue::of(&GroupAndCount)?).await?;
            let mut groups: Vec<_> = groups.iter().map(|(letter, n)| format!("{}={n}", letter.as_str().unwrap_or("?"))).collect();
            groups.sort();
            format!("OK {}", groups.join(","))
        }
        ["foreach", "remove", prefix] => {
            stream(cache, prefix, "key")?.for_each(UserValue::of(&RemoveKey)?).await?;
            "OK".into()
        }
        ["foreach", "lifespan", prefix, millis] => {
            stream(cache, prefix, "-")?.for_each(UserValue::of(&Relifespan(millis.parse()?))?).await?;
            "OK".into()
        }
        ["sopen", filter, map] => {
            let mut i = stream(cache, filter, map)?.iterator();
            let mut seen = Results::default();
            seen.read(&mut i, 50).await?;
            let count = seen.count;
            *held = Some((i, seen));
            format!("OK {count}")
        }
        ["sdrain"] => {
            let (mut i, mut seen) = held.take().ok_or("no stream is open")?;
            seen.read(&mut i, usize::MAX).await?;
            format!("OK {} {}", seen.count, seen.hash)
        }
        ["size"] => format!("SIZE {}", cache.size()),
        ["view"] => format!("VIEW {}", node.transport.members().len()),
        ["topology"] => {
            let t = node.node.ltm.cache_topology(cache.name()).ok_or("no topology")?;
            let table = match t.current_ch.as_ref().ok_or("no consistent hash")? {
                ConsistentHash::Replicated(ch) => ch.routing_table_as_string(|_| String::new()),
                ConsistentHash::Distributed(ch) => ch.routing_table_as_string(),
            };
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
    let [_, stack, cluster, name_of_node, options @ ..] = &args[..] else {
        return Err("cluster_node <stack file> <cluster> <name> [<owners> [<site> <rack> <machine>]]".into());
    };
    let owners: i32 = options.first().map_or(Ok(0), |n| n.parse())?;
    let topology = match options {
        [] | [_] => TransportTopology::default(),
        [_, site, rack, machine] => TransportTopology { site: Some(site.clone()), rack: Some(rack.clone()), machine: Some(machine.clone()) },
        _ => return Err("a node is at a site, rack and machine, or nowhere".into()),
    };

    let mut schema = Schema::default();
    schema.comparable::<Item>()?;
    schema.key::<Key>()?;
    schema.bi_function::<Append>()?;
    schema.manager_function::<ReloadCertificate>()?;
    schema.manager_function::<Report>()?;
    schema.manager_function::<Fail>()?;
    schema.runnable::<Record>()?;
    schema.entry_predicate::<EntryNamed>()?;
    schema.entry_function::<EntryPart>()?;
    schema.bi_function::<Keep>()?;
    schema.cache_consumer::<RemoveKey>()?;
    schema.cache_consumer::<Relifespan>()?;
    schema.flat_mapper::<Letters>()?;
    schema.group_and_count::<GroupAndCount>()?;
    let schema = Arc::new(schema);
    let stack = std::fs::read_to_string(stack)?;
    let node = ClusterNode::start_with_topology(&stack, cluster, Duration::from_secs(60), schema.clone(), &topology).await?;
    node.manager().register_component(Arc::new(Seen { name: name_of_node.clone(), ran: Mutex::default() }));
    let mut config = CacheConfig::new("repl").with_schema(schema);
    if owners > 0 {
        config = config.distributed(owners);
    }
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
    let mut held = None;
    while let Some(line) = lines.recv().await {
        let p: Vec<&str> = line.split(' ').collect();
        if p == ["leave"] {
            node.stop().await;
            println!("LEFT");
            return Ok(());
        }
        match answer(&node, &cache, &mut held, &p).await {
            Ok(a) => println!("{a}"),
            Err(e) => println!("ERROR {e}"),
        }
    }
    Ok(())
}
