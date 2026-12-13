#!/usr/bin/env bash
set -euo pipefail

fixtures=$(cd -- "$(dirname -- "$0")" && pwd -P)
repo=$(git -C "$fixtures" rev-parse --show-toplevel)
rust_base=bd440533032a879c0692882532da9222a8946b4f
scratch=$(mktemp -d "${TMPDIR:-/tmp}/fraktor-323-order.XXXXXXXX")
printf 'Sources and logs: %s\n' "$scratch"
mkdir -p "$scratch/rust" "$scratch/jvm/lib" "$scratch/jvm/classes"

git -C "$repo" archive "$rust_base" | tar -xf - -C "$scratch/rust"
(
  cd "$scratch/rust"
  git apply --whitespace=error "$fixtures/rust-baseline.patch"
  export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-2}"
  export CARGO_TARGET_DIR="$scratch/rust-target"
  cargo test --locked -p fraktor-actor --lib issue323_probe -- --nocapture --test-threads=1
) 2>&1 | tee "$scratch/rust.log"
grep -F 'test result: ok. 1 passed; 0 failed;' "$scratch/rust.log"

download() {
  local artifact=$1 sha256=$2 file="$scratch/jvm/lib/${1##*/}"
  curl --fail --silent --show-error --location "https://repo.maven.apache.org/maven2/$artifact" --output "$file"
  printf '%s  %s\n' "$sha256" "$file" | shasum -a 256 --check
}

download com/typesafe/config/1.4.9/config-1.4.9.jar \
  47d13e3196c84f2a8ccd014ae563738c3da5b7406b38e03505ec0601a2f4fc37
download org/apache/pekko/pekko-actor_3/2.0.0/pekko-actor_3-2.0.0.jar \
  51c1662c80c1318b3843e2687052725c1f13e3768787f8e4002c05cccdef960a
download org/scala-lang/scala-library/2.13.18/scala-library-2.13.18.jar \
  4e85d96ff7bc7dc627985523c3541b9917aaa08e956391380c42db21a2c4e5a0
download org/scala-lang/scala3-library_3/3.3.9/scala3-library_3-3.3.9.jar \
  b98930830a1b32eea10a21a2deb2f7d723265e3016e95c58147646d03e3cb4de

javac --release 17 -cp "$scratch/jvm/lib/*" -d "$scratch/jvm/classes" "$fixtures/MailboxOrderProbe.java"
java -cp "$scratch/jvm/classes:$scratch/jvm/lib/*" MailboxOrderProbe 2>&1 | tee "$scratch/pekko.log"
