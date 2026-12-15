#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# The one entry to the Lean work of tools/lean (#1697, #632).
#
#   build.sh lake <args>            lake in tools/lean, e.g. `build.sh lake build RoundUp` or `build.sh lake env lean <file>`
#   build.sh charon <args>          .aeneas/charon (or $AENEAS_DIR/charon) in the current directory
#   build.sh aeneas <args>          .aeneas/aeneas (or $AENEAS_DIR/aeneas) in the current directory
#   build.sh run <command> <args>   any other Lean command, e.g. `build.sh run bash RestartHistory/extract.sh`
#   build.sh holds-lock             exits 0 when this process already holds the Lean lock or runs on GitHub Actions, else 1
#
# Every entry takes one lock for the whole machine first ($FRAKTOR_LEAN_LOCK_FILE, default
# $HOME/.cache/lean/lean.lock), so one Lean run (regeneration with Charon and Aeneas, or lake)
# runs at a time on the Mac: a second run waits for the first. Concurrent Lean runs took the Mac
# down on 2026-12-07. The kernel releases the lock when its holder exits, however it exits. A
# script started under the lock that calls build.sh again does not wait for itself
# (FRAKTOR_LEAN_LOCK_HELD). GitHub Actions takes no lock. LEAN_NUM_THREADS defaults to 4.
set -euo pipefail
unset CDPATH

lean_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
self="$lean_dir/scripts/build.sh"
lock_file="${FRAKTOR_LEAN_LOCK_FILE:-$HOME/.cache/lean/lean.lock}"
export LEAN_NUM_THREADS="${LEAN_NUM_THREADS:-4}"

usage() {
  sed -n '3,9p' "$self" | sed 's/^# \{0,1\}//' >&2
  exit 2
}

holds_lock() {
  [ "${GITHUB_ACTIONS:-}" = true ] || [ "${FRAKTOR_LEAN_LOCK_HELD:-}" = "$lock_file" ]
}

# Takes the lock on argv[1], runs argv[2:] as a child in a process group of its own, and holds the
# lock until the child ends. The child does not inherit the locked descriptor, so a process it
# leaves behind does not keep the lock. Ctrl-C, SIGTERM and SIGHUP go to the whole group, so
# Charon, Aeneas or lake under a wrapper script stop with it instead of outliving the lock. After
# such a signal the lock is held until the whole group has stopped, and a group still running
# after 30 seconds is killed. A run that ends on its own may leave idle processes behind.
take_lock='
import fcntl, os, signal, subprocess, sys, time
path, argv = sys.argv[1], sys.argv[2:]
fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o644)
try:
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
except BlockingIOError:
    print(f"build.sh: another Lean run holds {path}; waiting for it to finish", file=sys.stderr, flush=True)
    fcntl.flock(fd, fcntl.LOCK_EX)
child = subprocess.Popen(argv, preexec_fn=os.setpgrp)
cancelled = []
def forward(number, frame):
    cancelled.append(number)
    try:
        os.killpg(child.pid, number)
    except ProcessLookupError:
        pass
for passed in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
    signal.signal(passed, forward)
code = child.wait()
def group_running():
    try:
        os.killpg(child.pid, 0)
    except ProcessLookupError:
        return False
    return True
deadline = time.monotonic() + 30
while cancelled and group_running():
    if time.monotonic() > deadline:
        forward(signal.SIGKILL, None)
    time.sleep(0.1)
sys.exit(code if code >= 0 else 128 - code)
'

[ $# -ge 1 ] || usage
command="$1"
case "$command" in
  lake | charon | aeneas) ;;
  run) [ $# -ge 2 ] || usage ;;
  holds-lock) holds_lock && exit 0 || exit 1 ;;
  *) usage ;;
esac

if ! holds_lock; then
  mkdir -p "$(dirname "$lock_file")"
  FRAKTOR_LEAN_LOCK_HELD="$lock_file" exec python3 -c "$take_lock" "$lock_file" "$self" "$@"
fi

shift
case "$command" in
  lake)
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
    exec "${AENEAS_DIR:-$lean_dir/.aeneas}/$command" "$@"
    ;;
  run)
    exec "$@"
    ;;
esac
