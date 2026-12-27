#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Profiles the `fraktor_classic_std` cases of benchmarks/actor-compare with Linux perf (#101).
#
# Usage: scripts/profile_actor_compare.sh <both|single_sender|ping_pong> <seconds, 5 to 60> <empty output directory>
#
# The benchmark code is unchanged, but it is built with frame pointers, so the time per operation can
# differ slightly from the table of bench-actor-compare.yml. Each scenario runs the binary up to five times:
#   1. measured by Criterion, without perf, for the time per operation;
#   2. counted by `perf stat`, for the CPU time, the context switches and the hardware counters per operation;
#   3. sampled by the `cpu-clock` software event, for where threads spend CPU time;
#   4. recorded at every context switch, for where threads block and for how long;
#   5. recorded at the kernel tracepoints of futex calls and context switches, for who waits and who wakes.
# Runs 1 to 4 need no hardware PMU. A virtual machine often has none: the report then says that a
# hardware counter is not available, and says the same of run 5 where the tracepoints are restricted.
# perf needs kernel.perf_event_paranoid=-1 and kernel.kptr_restrict=0, or root. Run 5 also needs
# read access to /sys/kernel/tracing.
#
# The report goes to stdout and, when it is set, to $GITHUB_STEP_SUMMARY, one scenario at a time.
set -euo pipefail

readonly SAMPLE_HZ=997
# The counting and the switch recording need no long run, and a switch-heavy one writes much data.
readonly SHORT_SECONDS=3
readonly TOP=40
readonly HARDWARE_EVENTS=(cycles instructions cache-misses LLC-load-misses branch-misses)
readonly TRACE=(-e sched:sched_switch -e syscalls:sys_enter_futex -c 1 --call-graph fp)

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

# perf must work before a refused event can mean that this machine does not have it.
perf stat -e task-clock -- true >"$WORK/probe.log" 2>&1 || die "perf stat does not work: $(cat "$WORK/probe.log")"
perf record -e cpu-clock -o "$WORK/probe.data" -- true >"$WORK/probe.log" 2>&1 ||
  die "perf record does not work: $(cat "$WORK/probe.log")"
stat_events=duration_time,task-clock,context-switches,cpu-migrations
refused_events=()
for event in "${HARDWARE_EVENTS[@]}"; do
  # perf counts what it can and marks the rest `<not supported>`; it refuses only a name that it cannot resolve.
  if perf stat -e "task-clock,$event" -- true >/dev/null 2>&1; then
    stat_events+=,$event
  else
    refused_events+=("$event")
  fi
done
tracepoints=yes
if ! perf record "${TRACE[@]}" -o "$WORK/probe.data" -- true >"$WORK/probe.log" 2>&1; then
  tracepoints=
  echo "warning: no tracepoint run, because perf cannot open the tracepoints: $(cat "$WORK/probe.log")" >&2
fi
readonly stat_events refused_events tracepoints

# `perf script` text -> folded stacks (`thread-tid;outermost;...;innermost <value>`). The suffixes
# are those of the common flame graph tools: `_[k]` kernel, `_[i]` inlined. With `offcpu=1` the value
# is the nanoseconds from a context switch until the thread runs again, and the file `counts` gets the
# number of these switches; otherwise it is one sample. The innermost frame of a tracepoint sample is
# the operation of the futex call, or the state in which the thread left the CPU.
readonly FOLD='
  BEGIN {
    split("WAIT WAKE FD REQUEUE CMP_REQUEUE WAKE_OP LOCK_PI UNLOCK_PI TRYLOCK_PI WAIT_BITSET WAKE_BITSET WAIT_REQUEUE_PI CMP_REQUEUE_PI LOCK_PI2", futex, " ")
  }
  function traced(text,   low) {
    if (text ~ /syscalls:sys_enter_futex: /) {
      if (!match(text, / op: 0x[0-9a-f]+/)) return ";futex, unknown operation"
      # The low 7 bits are the operation; the others are flags.
      low = substr(text, RSTART + RLENGTH - 2, 2)
      low = (16 * (index("0123456789abcdef", substr(low, 1, 1)) - 1) + index("0123456789abcdef", substr(low, 2, 1)) - 1) % 128
      return ";futex " (low + 1 in futex ? futex[low + 1] : "operation " low)
    }
    if (text ~ /sched:sched_switch: /) {
      if (!match(text, / prev_state=[^ ]+/)) return ";switched out, unknown state"
      text = substr(text, RSTART + 12, RLENGTH - 12)
      return ";switched out, " (text ~ /^R/ ? "still runnable" : text ~ /^S/ ? "asleep" : "state " text)
    }
    return ""
  }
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
    } else { open = 1; stack = traced($0) }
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
      limit = frame[n] ~ /^(futex|switched out)[ ,]/ ? 5 : 4
      for (i = n; i > 1 && taken < limit; i--) {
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

  echo "== $scenario: measure, count, sample for $SECONDS_PER_PROFILE s, record switches${tracepoints:+ and futex calls}" >&2
  "${run[@]}" >"$dir/criterion.txt" 2>&1 || die "$scenario: the benchmark failed: $(cat "$dir/criterion.txt")"
  # Criterion runs nothing and succeeds when no case has the name.
  local estimates=$CRITERION_HOME/$name/new/estimates.json
  [[ -f $estimates ]] || die "$scenario: Criterion measured no case named $name"
  LC_ALL=C perf stat -x, -e "$stat_events" -o "$dir/perf-stat.csv" -- \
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
  if [[ -n $tracepoints ]]; then
    perf record "${TRACE[@]}" -o "$WORK/trace.data" -- \
      "${run[@]}" --profile-time "$SHORT_SECONDS" >"$dir/perf-trace.log" 2>&1 || die "perf record: $(cat "$dir/perf-trace.log")"
    perf script -i "$WORK/trace.data" --ns -F comm,tid,time,event,trace,ip,sym,dso 2>>"$dir/perf-trace.log" |
      LC_ALL=C awk "$FOLD" | LC_ALL=C sort >"$dir/tracepoints.folded" ||
      die "$scenario: perf script gave no tracepoint stacks: $(cat "$dir/perf-trace.log")"
    grep -q ';switched out, ' "$dir/tracepoints.folded" || die "$scenario: the tracepoint run recorded no context switch"
  fi

  local median
  median=$(jq -er .median.point_estimate "$estimates") || die "$scenario: Criterion wrote no median to $estimates"
  {
    printf '## %s (`%s`)\n\n' "$scenario" "$name"
    LC_ALL=C awk -F, -v ns="$median" -v operations="$operations" -v operation="$operation" -v refused="${refused_events[*]}" '
      function is_number(text) { return text ~ /^[0-9]+(\.[0-9]+)?$/ }
      NF < 5 { next }
      { value[$3] = $1 }
      $3 !~ /^(duration_time|task-clock|context-switches)$/ { name[++rows] = $3; counted[rows] = $1; share[rows] = $5 }
      END {
        wall = value["duration_time"]
        clock = value["task-clock"]
        switches = value["context-switches"]
        if (!is_number(wall) || !is_number(clock) || !is_number(switches) || wall <= 0 || clock <= 0) exit 1
        per = ns / operations
        printf "| Per %s | |\n| --- | ---: |\n", operation
        printf "| Time, measured without perf (median) | %.1f ns |\n", per
        printf "| CPU time, all threads | %.1f ns |\n", clock * 1e6 / wall * per
        printf "| Context switches, all threads | %.5f |\n", switches / wall * per
        for (i = 1; i <= rows; i++) {
          if (!is_number(counted[i])) { gsub(/[<>]/, "", counted[i]); printf "| `%s` | %s |\n", name[i], counted[i]; continue }
          # With more events than counters, perf takes turns and extrapolates.
          printf "| `%s` | %.5f%s |\n", name[i], counted[i] / wall * per, share[i] < 100 ? " (extrapolated from " share[i] "% of the time)" : ""
        }
        count = split(refused, missing, " ")
        for (i = 1; i <= count; i++) printf "| `%s` | not supported |\n", missing[i]
        if (is_number(value["cycles"]) && is_number(value["instructions"]) && value["cycles"] > 0)
          printf "| Instructions per cycle | %.2f |\n", value["instructions"] / value["cycles"]
        printf "\n`perf stat` counted %d context switches in %.2f s.\n\n", switches, wall / 1e9
      }' "$dir/perf-stat.csv" || die "$scenario: perf stat gave no usable counts: $(cat "$dir/perf-stat.csv")"
    # perf says so when it could not keep up; the tables are then incomplete.
    grep -hi 'lost' "$dir"/perf-{cpu,switch,trace}.log 2>/dev/null | sed 's/^/> /; $s/$/\n/' || true
    table "### CPU time by thread (samples at $SAMPLE_HZ Hz, $SECONDS_PER_PROFILE s)" thread "$dir/cpu.folded" samples 1
    table '### CPU time by function, self' self "$dir/cpu.folded" samples 1
    table '### CPU time charged to the nearest fraktor or benchmark function' owner "$dir/cpu.folded" samples 1
    table '### CPU time by function, inclusive' inclusive "$dir/cpu.folded" samples 1
    table "### Times a thread blocked, by the functions that block, innermost first ($SHORT_SECONDS s)" blocked "$dir/blocked-count.folded" times 1
    table '### Blocked time by the functions that block, innermost first' blocked "$dir/blocked-ns.folded" ms 1000000
    if [[ -n $tracepoints ]]; then
      table "### Futex calls and context switches by kind ($SHORT_SECONDS s)" self "$dir/tracepoints.folded" times 1
      table '### Futex calls and context switches by the functions that make them, innermost first' blocked "$dir/tracepoints.folded" times 1
    else
      printf 'No table of futex calls: this machine does not let perf open the kernel tracepoints. The two tables above come from the `context-switches` software event.\n\n'
    fi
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
