#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail

unset CDPATH
cd "$(dirname "${BASH_SOURCE[0]}")/.."
exec heavy-queue run --exclusive -- cargo bench --manifest-path benchmarks/actor-compare/Cargo.toml "$@"
