#!/usr/bin/env bash
# Regenerates tests/vectors/dist_*.hex (consistent hashes, their wire form, join information and topologies, key segments,
# the commands of the triangle write path) by running the unmodified
# infinispan-core 15.0.19.Final jars in a JDK + Maven container. Needs Docker; no MockServer sources.
#
# Usage: upstream-tools/generate-distribution-vectors.sh [--check]
#   --check writes into a scratch directory and compares with tests/vectors/.
#   INFINISPAN_RS_M2          the Maven repository to keep between runs (default ~/.m2/repository)
#   INFINISPAN_RS_JAVA_IMAGE  the image (default: the one of upstream-tools/in-container.sh)
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$ROOT/upstream-tools/in-container.sh" # JAVA_IMAGE; its in_container also mounts MockServer sources
if [[ -z "${INFINISPAN_RS_IN_CONTAINER:-}" ]]; then
  m2="${INFINISPAN_RS_M2:-$HOME/.m2/repository}"
  mkdir -p "$m2"
  exec docker run --rm --init --name "infinispan-rs-dist-vectors-$$" --user "$(id -u):$(id -g)" \
    -e INFINISPAN_RS_IN_CONTAINER=1 -e HOME=/tmp -e MAVEN_CONFIG=/tmp/.m2 -v "$ROOT:/src" -v "$m2:/m2" -w /src \
    "$JAVA_IMAGE" \
    bash /src/upstream-tools/generate-distribution-vectors.sh "$@"
fi

WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
OUT="$ROOT/tests/vectors"
[[ "${1:-}" == "--check" ]] && OUT="$WORK/out"
mkdir -p "$OUT" "$WORK/cls"
mvn -q -Dmaven.repo.local=/m2 -f "$ROOT/upstream-tools/topology-vectors/pom.xml" \
  dependency:copy-dependencies -DoutputDirectory="$WORK/libs"
GEN="$ROOT/upstream-tools/topology-vectors/src/main/java/gen"
javac -encoding UTF-8 -cp "$WORK/libs/*" -d "$WORK/cls" \
  "$ROOT"/upstream-tools/distribution-vectors/src/gen/*.java "$GEN/Salt.java" "$GEN/Marshal.java"

status=0
for pair in DistChVectorGen:dist_ch DistWireVectorGen:dist_wire DistKeyVectorGen:dist_keys DistTopologyVectorGen:dist_topology TriangleVectorGen:dist_triangle; do
  file="${pair#*:}.hex"
  java -Djava.util.logging.config.file=/dev/null -cp "$WORK/cls:$WORK/libs/*" "gen.${pair%:*}" "$OUT/$file" >/dev/null
  if [[ "${1:-}" == "--check" ]]; then
    if cmp -s "$OUT/$file" "$ROOT/tests/vectors/$file"; then echo "PASS $file"; else echo "FAIL $file"; status=1; fi
  else
    echo "wrote: $file"
  fi
done
exit $status
