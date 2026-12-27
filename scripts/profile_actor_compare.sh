#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Profiles the `fraktor_classic_std` cases of benchmarks/actor-compare with Linux perf (#101).
#
# Usage: scripts/profile_actor_compare.sh <both|single_sender|ping_pong> <seconds, 5 to 60> <empty output directory>
#
# The benchmark code is unchanged, but it is built with frame pointers, so the time per operation can
# differ slightly from the table of bench-actor-compare.yml. Each scenario runs the binary four times:
#   1. measured by Criterion, without perf, for the time per operation;
#   2. counted by `perf stat`, for the CPU time and the context switches per operation;
#   3. sampled by the `cpu-clock` software event, for where threads spend CPU time;
#   4. recorded at every context switch, for where threads block and for how long.
# All events are software events, so a virtual machine without a hardware PMU can record them.
# perf needs kernel.perf_event_paranoid=-1 and kernel.kptr_restrict=0, or root.
#
# The report goes to stdout and, when it is set, to $GITHUB_STEP_SUMMARY, one scenario at a time.
set -euo pipefail

readonly SAMPLE_HZ=997
# The counting and the switch recording need no long run, and a switch-heavy one writes much data.
readonly SHORT_SECONDS=3
readonly TOP=40

die() {
  echo "error: $*" >&2
  exit 1
}

# publish <file>: shows a finished part of the report at once, so that a later failure cannot hide it.
publish() {
  cat "$1"
  if [[ -n ${GITHUB_STEP_SUMMARY:-} ]]; then
    cat "$1" >>"$GITHUB_STEP_SUMMARY"
  fi
}

[[ $# -eq 3 ]] || die "usage: $0 <both|single_sender|ping_pong> <seconds> <output directory>"
case $1 in
  both) scenarios=(single_sender ping_pong) ;;
  single_sender | ping_pong) scenarios=("$1") ;;
  *) die "unknown scenario '$1': expected both, single_sender or ping_pong" ;;
esac
if ! [[ $2 =~ ^[1-9][0-9]?$ ]] || (($2 < 5 || $2 > 60)); then
  die "seconds must be a whole number from 5 to 60, got '$2'"
fi
readonly SECONDS_PER_PROFILE=$2
mkdir -p "$3"
[[ -z $(ls -A "$3") ]] || die "the output directory '$3' is not empty"
OUT=$(cd "$3" && pwd)
readonly OUT
for tool in perf jq lscpu; do
  command -v "$tool" >/dev/null || die "$tool is not installed"
done

unset CDPATH
cd "$(dirname "${BASH_SOURCE[0]}")/.."
WORK=$(mktemp -d)
readonly WORK
trap 'rm -rf "$WORK"' EXIT

# `perf script` text -> folded stacks (`thread-tid;outermost;...;innermost <value>`). The suffixes
# are those of the common flame graph tools: `_[k]` kernel, `_[i]` inlined. With `offcpu=1` the value
# is the nanoseconds from a context switch until the thread runs again, and the file `counts` gets the
# number of these switches; otherwise it is one sample.
readonly FOLD='
  function emit(id, value) { total[id] += value; count[id]++ }
  function close_sample() {
    if (!open) return
    open = 0
    if (offcpu) { waiting[tid] = thread stack; since[tid] = time } else emit(thread stack, 1)
  }
  /^\t/ {
    if (!open) next
    line = $0
    sub(/^[ \t]+/, "", line)
    address = line
    sub(/ .*/, "", address)
    sub(/^[0-9a-f]+ /, "", line)
    suffix = (length(address) == 16 && address ~ /^ffff/) ? "_[k]" : ""
    if (sub(/ \(inlined\)$/, "", line)) suffix = "_[i]"
    else if (line ~ /^\[unknown\] \(/) { sub(/^\[unknown\] \((.*\/)?/, "", line); sub(/\)$/, "", line); line = "[unknown in " line "]" }
    else sub(/ \([^()]*\)$/, "", line)
    gsub(/;/, ":", line)
    stack = ";" line suffix stack
    next
  }
  NF == 0 { close_sample(); next }
  match($0, /[0-9]+ +[0-9]+\.[0-9]+: /) {
    close_sample()
    comm = substr($0, 1, RSTART - 1)
    split(substr($0, RSTART, RLENGTH), field, / +/)
    gsub(/^ +| +$/, "", comm)
    gsub(/[ ;]/, "_", comm)
    tid = field[1]
    time = field[2] + 0
    thread = comm "-" tid
    if ($0 ~ /PERF_RECORD_SWITCH/) {
      # A thread that was preempted is ready to run: it does not block.
      if ($0 ~ / OUT +preempt/) delete waiting[tid]
      if ($0 ~ / IN / && tid in waiting) {
        emit(waiting[tid], int((time - since[tid]) * 1e9 + 0.5))
        delete waiting[tid]
      }
    } else { open = 1; stack = "" }
  }
  END {
    close_sample()
    for (id in total) {
      printf "%s %d\n", id, total[id]
      if (offcpu) printf "%s %d\n", id, count[id] >counts
    }
  }'

# Folded stacks -> `value<TAB>thread<TAB>label` lines. `mode` selects the frame that a stack counts for.
readonly TABLE='
  function shown(name) { sub(/_\[k\]$/, " [kernel]", name); return name }
  function add(label) { sum[thread "\t" label] += value }
  {
    value = $NF
    sub(/ [0-9]+$/, "")
    n = split($0, frame, ";")
    thread = frame[1]
    if (mode == "thread") { add(""); next }
    if (mode == "self") {
      for (i = n; i > 2 && frame[i] ~ /_\[i\]$/; i--);
      add(n > 1 ? shown(frame[i]) : "[no stack]")
      next
    }
    if (mode == "owner") {
      for (i = n; i > 1 && (frame[i] ~ /_\[i\]$/ || frame[i] !~ /^<*(fraktor_|actor_compare::)/); i--);
      add(i > 1 ? frame[i] : "[no workspace function in the stack]")
      next
    }
    if (mode == "inclusive") {
      split("", seen)
      for (i = 2; i <= n; i++) if (frame[i] !~ /_\[i\]$/ && !(frame[i] in seen)) { seen[frame[i]] = 1; add(shown(frame[i])) }
      next
    }
    if (mode == "blocked") {
      label = ""
      taken = 0
      for (i = n; i > 1 && taken < 4; i--) {
        if (frame[i] ~ /_\[[ki]\]$/ || frame[i] ~ /^\[unknown/ || frame[i] == "syscall") continue
        label = label (taken++ ? "  <-  " : "") substr(frame[i], 1, 110)
      }
      add(label == "" ? "[no user stack]" : label)
    }
  }
  END { for (key in sum) printf "%d\t%s\n", sum[key], key }'

# table <title> <mode> <folded file> <unit> <divisor>: the largest rows, with their share of the total.
table() {
  local title=$1 mode=$2 folded=$3 unit=$4 divisor=$5 total
  total=$(awk '{ sum += $NF } END { printf "%d", sum }' "$folded")
  printf '%s\n\n```text\n%10s %7s  %-24s %s\n' "$title" "$unit" share thread function
  # `sed` reads to the end, where `head` would break the pipe and fail the script.
  LC_ALL=C awk -v mode="$mode" "$TABLE" "$folded" | LC_ALL=C sort -t "$(printf '\t')" -k1,1nr -k2 | sed -n "1,${TOP}p" |
    LC_ALL=C awk -F '\t' -v total="$total" -v divisor="$divisor" \
      '{ printf "%10s %6.2f%%  %-24s %s\n", (divisor == 1 ? $1 : sprintf("%.2f", $1 / divisor)), total ? 100 * $1 / total : 0, $2, substr($3, 1, 300) }'
  printf '```\n\n'
}

profile() {
  local scenario=$1 name operation operations
  case $scenario in
    single_sender) name=tell_throughput/fraktor_classic_std operation=message operations=10000 ;;
    ping_pong) name=ping_pong/fraktor_classic_std operation="round trip" operations=1000 ;;
  esac
  local dir=$OUT/$scenario
  local run=("$BENCH" --bench "^$name\$")
  mkdir "$dir"

  echo "== $scenario: measure, count, sample for $SECONDS_PER_PROFILE s, record switches" >&2
  "${run[@]}" >"$dir/criterion.txt" 2>&1 || die "$scenario: the benchmark failed: $(cat "$dir/criterion.txt")"
  # Criterion runs nothing and succeeds when no case has the name.
  local estimates=$CRITERION_HOME/$name/new/estimates.json
  [[ -f $estimates ]] || die "$scenario: Criterion measured no case named $name"
  LC_ALL=C perf stat -x, -e duration_time,task-clock,context-switches -o "$dir/perf-stat.csv" -- \
    "${run[@]}" --profile-time "$SHORT_SECONDS" >"$dir/perf-stat.log" 2>&1 || die "perf stat: $(cat "$dir/perf-stat.log")"
  perf record -e cpu-clock -F "$SAMPLE_HZ" --call-graph fp -o "$WORK/cpu.data" -- \
    "${run[@]}" --profile-time "$SECONDS_PER_PROFILE" >"$dir/perf-cpu.log" 2>&1 || die "perf record: $(cat "$dir/perf-cpu.log")"
  perf record -e context-switches -c 1 --switch-events --call-graph fp -o "$WORK/switch.data" -- \
    "${run[@]}" --profile-time "$SHORT_SECONDS" >"$dir/perf-switch.log" 2>&1 || die "perf record: $(cat "$dir/perf-switch.log")"

  perf script -i "$WORK/cpu.data" --ns -F comm,tid,time,event,ip,sym,dso 2>>"$dir/perf-cpu.log" |
    LC_ALL=C awk "$FOLD" | LC_ALL=C sort >"$dir/cpu.folded" ||
    die "$scenario: perf script gave no CPU stacks: $(cat "$dir/perf-cpu.log")"
  perf script -i "$WORK/switch.data" --ns --show-switch-events -F comm,tid,time,event,ip,sym,dso 2>>"$dir/perf-switch.log" |
    LC_ALL=C awk -v offcpu=1 -v counts="$dir/blocked-count.folded" "$FOLD" | LC_ALL=C sort >"$dir/blocked-ns.folded" ||
    die "$scenario: perf script gave no switch stacks: $(cat "$dir/perf-switch.log")"
  perf report -i "$WORK/cpu.data" --stdio --no-inline --no-children -g none --sort comm,dso,symbol \
    >"$dir/perf-report-self.txt" 2>>"$dir/perf-cpu.log" || die "$scenario: perf report (self): $(cat "$dir/perf-cpu.log")"
  perf report -i "$WORK/cpu.data" --stdio --no-inline --children -g none --sort comm,dso,symbol \
    >"$dir/perf-report-inclusive.txt" 2>>"$dir/perf-cpu.log" ||
    die "$scenario: perf report (inclusive): $(cat "$dir/perf-cpu.log")"
  # Without symbols the tables would look complete and say nothing.
  grep -q 'fraktor_actor_kernel::' "$dir/cpu.folded" || die "$scenario: no sample names a fraktor function"
  [[ -s $dir/blocked-ns.folded ]] || die "$scenario: no context switch was recorded"

  local median
  median=$(jq -er .median.point_estimate "$estimates") || die "$scenario: Criterion wrote no median to $estimates"
  {
    printf '## %s (`%s`)\n\n' "$scenario" "$name"
    LC_ALL=C awk -F, -v ns="$median" -v operations="$operations" -v operation="$operation" '
      { value[$3] = $1 }
      END {
        wall = value["duration_time"]
        if (wall <= 0 || !("context-switches" in value) || value["task-clock"] <= 0) exit 1
        per = ns / operations
        printf "| Per %s | |\n| --- | ---: |\n", operation
        printf "| Time, measured without perf (median) | %.1f ns |\n", per
        printf "| CPU time, all threads | %.1f ns |\n", value["task-clock"] * 1e6 / wall * per
        printf "| Context switches, all threads | %.5f |\n\n", value["context-switches"] / wall * per
        printf "`perf stat` counted %d context switches in %.2f s.\n\n", value["context-switches"], wall / 1e9
      }' "$dir/perf-stat.csv" || die "$scenario: perf stat gave no usable counts: $(cat "$dir/perf-stat.csv")"
    # perf says so when it could not keep up; the tables are then incomplete.
    grep -hi 'lost' "$dir/perf-cpu.log" "$dir/perf-switch.log" | sed 's/^/> /; $s/$/\n/' || true
    table "### CPU time by thread (samples at $SAMPLE_HZ Hz, $SECONDS_PER_PROFILE s)" thread "$dir/cpu.folded" samples 1
    table '### CPU time by function, self' self "$dir/cpu.folded" samples 1
    table '### CPU time charged to the nearest fraktor or benchmark function' owner "$dir/cpu.folded" samples 1
    table '### CPU time by function, inclusive' inclusive "$dir/cpu.folded" samples 1
    table "### Times a thread blocked, by the functions that block, innermost first ($SHORT_SECONDS s)" blocked "$dir/blocked-count.folded" times 1
    table '### Blocked time by the functions that block, innermost first' blocked "$dir/blocked-ns.folded" ms 1000000
  } >"$dir/report.md"
}

echo "== build the benchmark with frame pointers" >&2
export RUSTFLAGS="${RUSTFLAGS:-} -C force-frame-pointers=yes"
BENCH=$(cargo bench --manifest-path benchmarks/actor-compare/Cargo.toml --locked --bench actor_compare --no-run \
  --message-format=json-render-diagnostics | jq -er 'select(.target.name == "actor_compare" and .executable != null).executable') ||
  die "the benchmark build failed or named no actor_compare executable"
readonly BENCH
export CRITERION_HOME=$WORK/criterion

{
  printf '# actor-compare profile\n\n```text\ncommit %s\n' "${GITHUB_SHA:-$(git rev-parse HEAD)}"
  rustc --version
  perf --version
  uname -srm
  lscpu | grep -E '^(Model name|CPU\(s\)|Thread|Hypervisor|Virtualization)' || true
  printf '```\n\n'
  printf 'Shares are of all threads together, idle ones included. A thread name ends with its ID, because Linux cuts names to 15 characters. '
  printf 'The self and inclusive tables add inlined code to the function that holds it; the folded stacks keep inlined frames. '
  printf 'Compare figures only within one run: shared runners differ from run to run. '
  printf 'Recording every switch slows the blocked-time run, so take the switch rate from the first table.\n\n'
} >"$OUT/report.md"
publish "$OUT/report.md"
lscpu >"$OUT/lscpu.txt"
for scenario in "${scenarios[@]}"; do
  profile "$scenario"
  publish "$OUT/$scenario/report.md"
  cat "$OUT/$scenario/report.md" >>"$OUT/report.md"
done
