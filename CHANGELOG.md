# Changelog

<!-- markdownlint-configure-file { "MD013": false, "MD024": { "siblings_only": true } } -->

All notable changes to infinispan-rs, newest release first. The layout is
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/)'s, with sections for the crate's users: Action
required, Features, Bug fixes, Performance and Other changes. The versions follow
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Unreleased

The changes since the last release are the release notes of the commits after its tag; a release gathers them into
its section below.

### Bug fixes

- A node could not join a cluster whose Java members have a site, rack or machine configured: it failed with
  `unknown address externalizer id: 0x1e`.
- A remote request whose caller timed out or stopped waiting was kept until an answer arrived, so a member that never
  answers made the node grow for as long as it lived. It is now forgotten, and a late answer is ignored. A request to
  a member that is not in the view, or leaves it, answers "cache not found" at once instead of waiting for the
  timeout, and closing a node fails its outstanding requests with `ISPN000472`, as in Java.
- A removed entry came back on a member that was receiving state when it was removed (a remove, a conditional remove
  or an expiration), and a `compute` there counted the version from nothing instead of from the value the others hold.
  A removal retried after a topology change now reaches every owner, [unlike in Java](docs/divergences.md).
- A write with `FAIL_SILENTLY` that failed returned the error; it now returns nothing, as in Java.
- A view member that is an `IpAddress` panicked the node that hashed it; it now hashes as in Java.
- A joiner's capacity factor that is not finite, or factors whose sum is not, left the segment placement running for
  ever, as in Java; it is now an error.
- The rebalance of a replicated cache's unbalanced hash with a member of zero capacity panicked (Java throws a
  `NullPointerException` there).
- A topology whose hashes differ in their number of segments panicked the state consumer.

## [0.1.0] - 2026-11-19

The first release, published to crates.io from the commit tagged `v0.1.0`. It has no earlier version to upgrade from.
