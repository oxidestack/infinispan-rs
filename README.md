# infinispan-rs

<!-- languages:begin -->
**English** · [Русский](README.ru.md) · [中文](README.zh-CN.md) · [Español](README.es.md)
<!-- languages:end -->

An unofficial Rust port of the parts of [Infinispan](https://infinispan.org/) 15.0.19.Final that a clustered
`REPL_SYNC` cache reaches: the `GlobalMarshaller` byte envelope and Java Object Serialization codec, consistent hashing
(MurmurHash3, `SyncConsistentHashFactory`), cache topology and rebalance, state transfer, the write commands and their
wire form, cache listeners and expiration, all running over [jgroups](https://github.com/oxidestack/jgroups).
**This branch, `v15`, is in progress:** it pins the sources of Infinispan 15.0.19.Final and ProtoStream 5.0.14.Final,
and its code is still the port of 14.0.35.Final. A node built from it does not interoperate with Infinispan 15.0.19
nodes yet; for Infinispan 14.0.35, use the [`0.1.x` line](#version-lines). Infinispan is a trademark
of its owners; this project is not affiliated with or endorsed by the Infinispan project or Red Hat, and carries no
translated Infinispan source ([NOTICE](NOTICE)).

It was written for [mock-server](https://github.com/oxidestack/mock-server), a Rust MockServer that must answer
exactly as the Java original does, including when several instances share state through Infinispan.

## Version lines

| Crate version | Infinispan | ProtoStream | jgroups | Branch |
|---|---|---|---|---|
| `0.1.x` | 14.0.35.Final | 4.6.5.Final | `0.1.x` (JGroups 5.2) | `v14`; also `main` until `0.2.0` is released |
| `0.2.x` | 15.0.19.Final | 5.0.14.Final | `0.2.x` (JGroups 5.3) | `v15` |

The ported version is a fact about the code, not the crate's version, and the crate has its own SemVer. Infinispan 15
changed the wire form, so the two ports are two release lines: before 1.0, Cargo treats `0.1` and `0.2` as
incompatible, and an `infinispan-rs = "0.1"` requirement never picks up the 15 port. `main` stays on the 14.0.35 line,
where `0.1.x` releases are tagged, until the 15 port is ready to release; `v15` is then merged into `main` and `0.1.x`
continues on `v14`.

A `compute` ships its function in the wire form of one line or the other. `v14` runs the Java lambda MockServer's
Infinispan state store sends. `v15` runs no Java lambda: an application registers its functions by type id
(`marshall::schema::Schema`), on the Java side in a `SerializationContextInitializer`.

Each line builds against its own jgroups line, checked out next to this repository as `../jgroups-rs`: `v14` against
jgroups' `v5.2` branch, `v15` against its `v5.3`. Cargo refuses the other one, so to build both lines keep two
directories, each with its own `jgroups-rs`.

## Install

The `0.1.x` line is on crates.io; the package is `infinispan-rs` and the code names it `infinispan`:

```toml
[dependencies]
infinispan-rs = "0.1"
```

`0.2.0` is not published. To try this branch, build it from source with the sibling ports
[jgroups](https://github.com/oxidestack/jgroups), on its `v5.3` branch, and
[caffeine-rs](https://github.com/oxidestack/caffeine-rs) checked out next to it as `../jgroups-rs` and
`../caffeine-rs`. The crate needs Rust 1.88 or later and runs on [Tokio](https://tokio.rs).

## Example

Two nodes of an in-memory cluster (the same pipeline, every request and answer marshalled, no network) share a
replicated cache:

```rust
use infinispan::cache::testing::ReplCluster;
use infinispan::commands::object::CacheObject;

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let cluster = ReplCluster::start(2, &["demo"]).await;
    let key = CacheObject::string("greeting");
    let value = CacheObject::string("hello");

    cluster.cache(0, "demo").put(&key, &value).await.unwrap();
    assert_eq!(cluster.cache(1, "demo").get(&key).await.unwrap(), Some(value));
}
```

## Documentation

- The guides, in English, Russian, Chinese and Spanish: <https://oxidestack.github.io/infinispan-rs/>, with
  [upgrading](docs/guide/upgrading.md) between releases.
- The API documentation: on docs.rs once the crate is published; until then, `cargo doc --open`. The crate-level
  page says which Infinispan class each module ports.
- What changed in each release: [CHANGELOG.md](CHANGELOG.md).

## Build and test

```sh
git submodule update --init   # the pinned upstream sources (upstream/, upstream-protostream/), read by some tests
cargo test                    # unit tests, tests over vectors recorded from the real Infinispan
make lint                     # clippy, warnings are errors
make deny                     # licences, advisories and sources (cargo install cargo-deny --locked)
make public-check             # the publication gate
make site                     # the documentation site
```

The vectors in `tests/vectors/` are committed; regenerating them needs Docker (see
[tests/vectors/README.md](tests/vectors/README.md)), running the tests does not. [CONTRIBUTING.md](CONTRIBUTING.md)
says how to contribute; commits are signed off (DCO).

## Getting help

A question about how the crate works can go to [DeepWiki](https://deepwiki.com/oxidestack/infinispan-rs) first: it
answers from this repository's code and documentation, and where it disagrees with the documentation, the
documentation is right. Questions it does not settle go to
[Discussions](https://github.com/oxidestack/infinispan-rs/discussions), bugs to
[issues](https://github.com/oxidestack/infinispan-rs/issues).

## Licence

Code: Apache-2.0 ([LICENSE](LICENSE)). Documentation: CC-BY-4.0 ([LICENSE-docs](LICENSE-docs)). What the crate ports
is in [NOTICE](NOTICE).
