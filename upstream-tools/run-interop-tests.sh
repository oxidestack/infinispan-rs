#!/usr/bin/env bash
# Runs tests/topology_java_interop.rs: a Rust node and a REAL Infinispan 15.0.19.Final node
# (upstream-tools/topology-vectors/src/main/java/gen/InteropNode.java, and the JGroups release it depends on) form one
# cluster over TCP, in both join orders, replicate writes each way and transfer state to the joiner.
# Both run in one container (upstream-tools/interop.Dockerfile), so no host JDK is used. Needs Docker, the sibling
# checkouts jgroups-rs and caffeine-rs, and:
#
#   MOCKSERVER_SRC                the `mockserver` directory of a MockServer 8.0.0 checkout (mounted read-only)
#   INFINISPAN_RS_M2              the Maven repository to keep between runs (default ~/.m2/repository)
#   INFINISPAN_RS_INTEROP_CACHE   the container's cargo home and target directory (default target/interop-cache)
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MS="${MOCKSERVER_SRC:-$ROOT/../../upstream/mockserver/mockserver}"
M2="${INFINISPAN_RS_M2:-$HOME/.m2/repository}"
CACHE="${INFINISPAN_RS_INTEROP_CACHE:-$ROOT/target/interop-cache}"
IMAGE=infinispan-rs-interop
if [[ ! -d "$MS" ]]; then
  echo "FATAL: MockServer sources not found at $MS; set MOCKSERVER_SRC" >&2
  exit 1
fi
mkdir -p "$M2" "$CACHE/cargo" "$CACHE/target"

docker build -q -t "$IMAGE" - <"$ROOT/upstream-tools/interop.Dockerfile"
exec docker run --rm --init --name "infinispan-rs-interop-$$" --user "$(id -u):$(id -g)" \
  -e INFINISPAN_RS_IN_CONTAINER=1 -e HOME=/tmp -e MOCKSERVER_SRC=/mockserver -e MAVEN_ARGS="-Dmaven.repo.local=/m2" \
  -e CARGO_HOME=/cache/cargo -e CARGO_TARGET_DIR=/cache/target \
  -v "$ROOT:/w/infinispan-rs" -v "$(cd "$ROOT/../jgroups-rs" && pwd):/w/jgroups-rs:ro" \
  -v "$(cd "$ROOT/../caffeine-rs" && pwd):/w/caffeine-rs:ro" \
  -v "$(cd "$MS" && pwd):/mockserver:ro" -v "$M2:/m2" -v "$CACHE:/cache" -w /w/infinispan-rs \
  "$IMAGE" cargo test --locked --test topology_java_interop -- --test-threads=1 --nocapture "$@"
