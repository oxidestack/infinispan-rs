#!/usr/bin/env bash
# Records tests/vectors/protostream_*.tsv from the unmodified ProtoStream 5.0.14.Final jars (Maven Central, checked
# by SHA-1) with gen/vectors/Record.java (and the test sources of the upstream-protostream submodule), in a JDK container of the host's own architecture.
#
# Usage: upstream-tools/protostream-vectors/record.sh [--check]
#   --check records into a scratch directory and compares with tests/vectors/, exit non-zero on any difference.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
IMAGE="${JDK_IMAGE:-eclipse-temurin:26-jdk}"
mkdir -p "$ROOT/target"
WORK="$(mktemp -d "$ROOT/target/protostream-vectors.XXXXXX")"
[[ -n "${KEEP:-}" ]] || trap 'rm -rf "$WORK"' EXIT
mkdir "$WORK/libs" "$WORK/out"

fetch() { # <group path> <artifact> <version> <sha1>
  local jar="$2-$3.jar"
  curl -fsSL -o "$WORK/libs/$jar" "https://repo1.maven.org/maven2/$1/$2/$3/$jar"
  local got
  got=$( (sha1sum "$WORK/libs/$jar" 2>/dev/null || shasum "$WORK/libs/$jar") | cut -d' ' -f1)
  [[ "$got" == "$4" ]] || { echo "$jar: SHA-1 $got, expected $4" >&2; exit 1; }
}

fetch org/infinispan/protostream protostream 5.0.14.Final 0406a171a0de43f6260d883398927d31dbedda59
fetch org/infinispan/protostream protostream-types 5.0.14.Final d281514b87d19a5a2dae7624e694ba5c9ca25ede
fetch org/infinispan/protostream protostream-processor 5.0.14.Final df4eb8db0d46a63be054c2d7acc92e4c0d6da7bd
fetch org/jboss/logging jboss-logging 3.6.1.Final 886afbb445b4016a37c8960a7aef6ebd769ce7e5

docker run --rm --name "infinispan-rs-protostream-vectors-$$" --user "$(id -u):$(id -g)" \
  -v "$HERE/gen:/gen:ro" -v "$ROOT/upstream-protostream:/upstream:ro" -v "$WORK:/work" "$IMAGE" sh -ec '
    core=/upstream/core/src/test it=/upstream/integrationtests/src/test
    models=$it/java/org/infinispan/protostream/integrationtests/processor/marshaller/model
    cp="$(ls /work/libs/*.jar | tr "\n" ":")"
    mkdir /work/classes /work/generated
    javac -proc:full -nowarn -cp "$cp" -sourcepath "$core/java:$it/java" -d /work/classes -s /work/generated \
      /gen/vectors/*.java "$models/FootballSchema.java" "$models/MapSchema.java"
    java -cp "/work/classes:$core/resources:$it/proto:$cp" vectors.Record /work/out
  '

if [[ "${1:-}" == "--check" ]]; then
  status=0
  for f in "$WORK"/out/*.tsv; do
    if cmp -s "$f" "$ROOT/tests/vectors/$(basename "$f")"; then echo "PASS $(basename "$f")"; else echo "FAIL $(basename "$f")"; status=1; fi
  done
  exit $status
fi
cp "$WORK"/out/*.tsv "$ROOT/tests/vectors/"
ls "$WORK"/out
