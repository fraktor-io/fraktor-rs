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
# such a signal the lock is held until every live process of the group has stopped (zombies do
# not count), and the group is killed when it still runs $FRAKTOR_LEAN_CANCEL_SECONDS (default
# 30, a whole number checked before anything starts) after the first signal. When ps cannot list
# the processes, the group counts as running while any member of it exists. Nothing runs code
# 10 seconds after SIGKILL, so a group that still shows then (zombies, uninterruptible I/O) is
# reported and the lock released. A run that ends on its own may leave idle processes behind.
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
grace = int(os.environ.get("FRAKTOR_LEAN_CANCEL_SECONDS", "30"))
cancelled_at = []
def signal_group(number):
    try:
        os.killpg(child.pid, number)
    except (ProcessLookupError, PermissionError):
        pass
def forward(number, frame):
    if not cancelled_at:
        cancelled_at.append(time.monotonic())
    signal_group(number)
for passed in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
    signal.signal(passed, forward)
def group_exists():
    try:
        os.killpg(child.pid, 0)
    except (ProcessLookupError, PermissionError):
        return False
    return True
def group_running():
    try:
        listing = subprocess.run(["ps", "-A", "-o", "pgid=,stat="], capture_output=True, text=True)
    except OSError:
        return group_exists()
    if listing.returncode != 0:
        return group_exists()
    rows = (line.split() for line in listing.stdout.splitlines())
    return any(row[0] == str(child.pid) and not row[1].startswith("Z") for row in rows if len(row) == 2)
code = None
while True:
    if code is None:
        code = child.poll()
    if code is not None and not (cancelled_at and group_running()):
        break
    if cancelled_at and time.monotonic() > cancelled_at[0] + grace:
        signal_group(signal.SIGKILL)
    if cancelled_at and time.monotonic() > cancelled_at[0] + grace + 10:
        print(f"build.sh: process group {child.pid} still shows after SIGKILL (zombies or uninterruptible I/O); releasing {path}", file=sys.stderr, flush=True)
        if code is None:
            code = -signal.SIGKILL
        break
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

case "${FRAKTOR_LEAN_CANCEL_SECONDS:-30}" in
  '' | *[!0-9]*)
    echo "build.sh: FRAKTOR_LEAN_CANCEL_SECONDS must be a whole number of seconds, not '${FRAKTOR_LEAN_CANCEL_SECONDS}'" >&2
    exit 2
    ;;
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
