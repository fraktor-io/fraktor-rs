#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# The one entry to the Lean work of tools/lean (#1697).
#
#   build.sh lake <args>            lake in tools/lean, e.g. `build.sh lake build RoundUp` or `build.sh lake env lean <file>`
#   build.sh charon <args>          .aeneas/charon (or $AENEAS_DIR/charon) in the current directory
#   build.sh aeneas <args>          .aeneas/aeneas (or $AENEAS_DIR/aeneas) in the current directory
#   build.sh run <command> <args>   any other Lean command, e.g. `build.sh run python3 syn-check/mutants.py`
#   build.sh in-ticket              exits 0 inside a lean or exclusive heavy-queue ticket or on GitHub Actions, else 1
#
# Every entry goes through `heavy-queue run --kind lean --` (the machine-wide queue,
# j5ik2o/heavy-queue): one Lean run on the whole Mac at a time, while tickets of other kinds and
# plain tickets run beside it. Inside a lean ticket or an exclusive one (a measurement), or on
# GitHub Actions, the command runs as it is. LEAN_NUM_THREADS defaults to 4.
#
# There is no exception outside the queue, not even `lake env lean` on one file: after the Mac's
# kernel panic of 2026-12-07 12:44 JST, the project owner removed it. It comes back only when one run's
# count of open files is measured and shown to stay within a tenth of kern.maxfiles (491,520) even
# when runs overlap, and the project owner accepts that.
#
# HeavyQueueGuard.lean and lakefile.lean stop Lean that does not run inside a lean or exclusive ticket.
set -euo pipefail
unset CDPATH

lean_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
self="$lean_dir/scripts/build.sh"
export LEAN_NUM_THREADS="${LEAN_NUM_THREADS:-4}"

usage() {
  sed -n '3,9p' "$self" | sed 's/^# \{0,1\}//' >&2
  exit 2
}

# heavy-queue's lean or exclusive ticket for this process: heavy-queue sets HEAVY_QUEUE_HELD,
# writes "kind": "lean" into the ticket for `run --kind lean` and "exclusive": true for
# `run --exclusive`, and removes the ticket and its .started marker when the command ends.
in_ticket() {
  [ "${GITHUB_ACTIONS:-}" = true ] && return 0
  local ticket="${HEAVY_QUEUE_HELD:-}"
  [ -n "$ticket" ] && [ -f "$ticket" ] && [ -f "$ticket.started" ] || return 1
  grep -q '"kind": "lean"' "$ticket" || grep -q '"exclusive": true' "$ticket"
}

heavy_queue() {
  if command -v heavy-queue >/dev/null 2>&1; then
    command -v heavy-queue
  elif [ -x "$HOME/.local/bin/heavy-queue" ]; then
    echo "$HOME/.local/bin/heavy-queue"
  else
    echo "error: heavy-queue がありません。j5ik2o/heavy-queue から入れてください（#1697）" >&2
    exit 2
  fi
}

# Run "$@" inside a lean ticket: as it is when already inside a lean or exclusive one, else through
# heavy-queue. Inside a plain ticket or one of another kind heavy-queue refuses --kind lean (exit 2).
queued() {
  if in_ticket; then
    exec "$@"
  fi
  exec "$(heavy_queue)" run --kind lean -- "$@"
}

[ $# -ge 1 ] || usage
command="$1"
shift
case "$command" in
  lake)
    # The target-file checksum is read and written inside the ticket, so a run the queue refuses
    # leaves it as it was.
    in_ticket || queued "$self" lake "$@"
    cd "$lean_dir"
    # lakefile.lean declares its lean_libs from targets/*.json (#2426), but Lake reuses the
    # elaborated lakefile until lakefile.lean itself changes. When the target files change,
    # `lake -R env true` reloads the configuration of tools/lean itself, and the checksum is saved
    # only after it succeeds; the requested command then runs unchanged on the fresh configuration.
    targets_sum="$({ ls targets; cat targets/*.json; } 2>/dev/null | cksum)"
    if [ "$(cat .lake/targets.cksum 2>/dev/null)" != "$targets_sum" ]; then
      lake -R env true
      mkdir -p .lake
      printf '%s\n' "$targets_sum" > .lake/targets.cksum
    fi
    exec lake "$@"
    ;;
  charon | aeneas)
    queued "${AENEAS_DIR:-$lean_dir/.aeneas}/$command" "$@"
    ;;
  run)
    [ $# -ge 1 ] || usage
    queued "$@"
    ;;
  in-ticket)
    in_ticket
    ;;
  *)
    usage
    ;;
esac
