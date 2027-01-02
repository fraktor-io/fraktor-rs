#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Builds both sides and measures them alternately:
# run.sh [--smoke] [--suite classic|typed|stream|tail|cold|all] <output directory>. The default suite is `classic`.
set -euo pipefail

options='^((--smoke|--suite (classic|typed|stream|tail|cold|all))( |$))*$'
if [[ $# -lt 1 || ${*: -1} == -* ]] || ! [[ "${*:1:$#-1}" =~ $options ]]; then
  echo "usage: run.sh [--smoke] [--suite classic|typed|stream|tail|cold|all] <output directory>" >&2
  exit 2
fi
: "${JAVA_HOME:?set JAVA_HOME to a JDK 25}"

unset CDPATH
mkdir -p "${*: -1}"
out=$(cd "${*: -1}" && pwd)
cd "$(dirname "${BASH_SOURCE[0]}")"
# `--server` runs sbt in this process, so that no server is left to disturb the measurement.
sbt --server --java-home "$JAVA_HOME" writeRuntimeClasspath
cargo build --release --locked --manifest-path driver/Cargo.toml
exec driver/target/release/fraktor-pekko-compare-driver "${@:1:$#-1}" --classpath target/runtime.classpath --out "$out"
