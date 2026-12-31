# Sourced by the generator scripts: runs the calling script again inside a JDK + Maven container, so no host JDK
# is used and every contributor records with the same toolchain. Needs Docker.
#
#   MOCKSERVER_SRC       the `mockserver` directory of a MockServer 8.0.0 checkout (mounted read-only)
#   INFINISPAN_RS_M2     the Maven repository to keep between runs (default ~/.m2/repository)
#   INFINISPAN_RS_JAVA_IMAGE  the image (default: Maven 3.9 on Temurin 21, pinned by digest)
JAVA_IMAGE="${INFINISPAN_RS_JAVA_IMAGE:-maven@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320}"

in_container() { # <script> <args...>
  [[ -n "${INFINISPAN_RS_IN_CONTAINER:-}" ]] && return 0
  local ms="${MOCKSERVER_SRC:-$ROOT/../../upstream/mockserver/mockserver}" # the layout of a consumer that has this crate under crates/
  local m2="${INFINISPAN_RS_M2:-$HOME/.m2/repository}"
  if [[ ! -d "$ms" ]]; then
    echo "FATAL: MockServer sources not found at $ms; set MOCKSERVER_SRC" >&2
    exit 1
  fi
  mkdir -p "$m2"
  exec docker run --rm --init --name "infinispan-rs-java-$$" --user "$(id -u):$(id -g)" \
    -e INFINISPAN_RS_IN_CONTAINER=1 -e HOME=/tmp -e MAVEN_CONFIG=/tmp/.m2 -e MOCKSERVER_SRC=/mockserver \
    -e MAVEN_ARGS="-Dmaven.repo.local=/m2" \
    -v "$ROOT:/src" -v "$(cd "$ms" && pwd):/mockserver:ro" -v "$m2:/m2" -w /src \
    "$JAVA_IMAGE" bash "/src/upstream-tools/$(basename "$1")" "${@:2}"
}
