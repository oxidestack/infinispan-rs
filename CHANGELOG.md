# Changelog

<!-- markdownlint-configure-file { "MD013": false, "MD024": { "siblings_only": true } } -->

All notable changes to infinispan-rs, newest release first. The layout is
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/)'s, with sections for the crate's users: Action
required, Features, Bug fixes, Performance and Other changes. The versions follow
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Unreleased

The changes since the last release are the release notes of the commits after its tag; a release gathers them into
its section below.

The next release is `0.2.0`, the port of Infinispan 15.0.19.Final, developed on the `v15` branch. `0.1.x`, the port of
14.0.35.Final, continues on `v14`.

### Action required

- A checkout built by path needs jgroups' `v5.3` branch (`0.2.x`) as `../jgroups-rs`, and `0.1` and `0.2` nodes do not
  share a cluster: see [upgrading](docs/guide/upgrading.md).
- `compute` takes a function of the application's schema: register a `BiFunction` under a type id and pass its
  `UserValue`. The Java lambda of MockServer (`CacheLambda`, `marshall::lambda`) is gone from this line and stays on
  `v14`; `BiFunctionMapper.function` is a `UserValue`, and `CacheConfig` has a `schema` field.
- `ConsistentHash` has a `Distributed` variant, `as_replicated` returns an `Option`, `ConsistentHashFactoryKind` has
  `TopologyAwareSync` and `Default`, and `DefaultConsistentHash::locate_owners_for_segment` returns an `Owners` view.
- `CacheConfig` has the fields `mode`, `num_owners`, `capacity_factor` and `groups`, `CacheTransport` a required
  `send` method, and `CacheRpcPayload` the variants `BackupWrite` and `Ack`.
- `WriteCommand` has a `PutMap` variant, `BackupOperation` a `PutMap` one and `ResponseValue` a `Map` one.
- The write commands, `InternalCacheEntry` and `InternalCacheValue` have an `internal_metadata` field.

### Features

- The cluster executor (`manager::ClusterExecutor`, `ClusterNode::executor`): functions and runnables of the
  application's schema run on every member or on one, with fail-over, filters and a timeout, and Java 15.0.19 members
  run and submit them too. [What differs from Java](docs/behaviour-15.md#the-cluster-executor).
- An application registers its ProtoStream types and shipped operations by type id in a `marshall::schema::Schema`.
  Its bi-functions are sent by `compute` and run on every owner, its messages with a `hashCode` are usable as keys, and
  those with an `equals` compare in conditional writes. `protostream::persistence` has the `persistence.core.proto`
  types that go with an entry.
- A node with a schema answers a request whose key, value or function its schema cannot read with the exception Java
  answers, before it runs it.
- A cache can be distributed (`ClusterMode::DistSync`): each entry lives on `num_owners` members, next to Java 15.0.19
  members or alone, with `putAll`, streams over the whole cluster, groups, capacity factors, and owners on different
  sites, racks and machines. [What differs from Java](docs/behaviour-15.md#where-the-port-differs-from-java).
- The distributed consistent hash: `DefaultConsistentHash` and its wire form, the `SyncConsistentHashFactory`,
  `TopologyAwareSyncConsistentHashFactory` and `DefaultConsistentHashFactory` placements, and key segments with
  groups and `Grouper`s, checked against 15.0.19.Final. Cache topologies and join information carry it.

### Bug fixes

- A removed entry came back on a member that was receiving state when it was removed (a remove, a conditional remove,
  a compute that removes or an expiration), and a compute there ran on nothing instead of the value the others hold.
  A removal retried after a topology change now reaches every owner, [unlike in Java](docs/behaviour-15.md#where-the-port-differs-from-java).
- A write with `FAIL_SILENTLY` that failed returned the error; it now returns nothing, as in Java.
- A command, state chunk or cache value that carries a `PrivateMetadata` is read and written; before, it was refused.
- An exception response with a cause or suppressed exceptions, or of any exception class of
  `ThrowableExternalizer` but a write skew, is read and written; before, it was refused as malformed.
  `Response::Exception` now holds a `Throwable`.
- A cache name over 255 bytes is refused when the cache starts; before, its length was written cut to one byte.
- A `ClusteredGet` answer carries when the entry was created and last used, its max idle time and its metadata;
  before, a mortal value was answered as created at 0 and a transient one as never expiring, and a versioned value from a
  Java node was an unknown tag. `InternalCacheValue` gained `metadata`.
- `UnsureResponse` is read and written (`Response::Unsure`): a node asked for a key of a segment it does not read
  answers it instead of "no value", and the reader asks again.

### Other changes

- ProtoStream 5.0.14.Final's codec is ported as the `protostream` module: the tag reader and writer, unknown fields,
  `WrappedMessage` and the common Java types, checked against vectors recorded from the 5.0.14.Final jars.
- The upstream sources are pinned to Infinispan 15.0.19.Final and ProtoStream 5.0.14.Final. The recorded vectors
  are 15.0.19.Final's and the topology, cache and state-transfer commands are written as it writes them; the rest of
  the code is still that of 14.0.35.Final.

## [0.1.0] - 2026-11-19

The first release, published to crates.io from the commit tagged `v0.1.0`. It has no earlier version to upgrade from.
