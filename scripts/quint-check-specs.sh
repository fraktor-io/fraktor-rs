#!/usr/bin/env bash
# Checks every workspace crate's specs/*.qnt with the quint pinned in package-lock.json:
# typecheck, every `run` as a test, and a short simulation of `invariant`.
# Run from the repository root. CI runs it in the `quint` job of ci.yml.
# Spec paths given as arguments are checked instead of every spec: on a pull
# request, `quint-pr-specs` (tools/xtask/src/bin) passes the specs the pull
# request adds or modifies (Refs #1352).
# QUINT_CHECK_JOBS defaults to 4 and is capped at the number of CPUs.
# QUINT_SHARD=k with QUINT_SHARDS=n checks shard k of n (#2541, #169). Shard k
# checks the specs of ranks k, k+n, k+2n, ... (ranked by size, largest first),
# running typecheck, tests, and the full 10000-sample simulation for each spec
# it owns. Without both settings, every spec is checked in full.
# Each spec's group prints the seconds its check took and, on the next line,
# the milliseconds of its typecheck, test and run phases (#2222).
# Design: docs/design/quint-in-ci.md.
set -uo pipefail
shopt -s nullglob

quint=./node_modules/.bin/quint

fail() {
  echo "::error file=$1::$2"
  return 1
}

# The module quint treats as main: the module named after the file (or its
# kind-suffix-stripped stem for `*_contract`/`*_boundary`/`*_impl` renames),
# else the file's only module, else the `main` field in `quint-verify/<base>.json`
# when it matches `$spec` and exists in `$ir`. Keeping filename-matching modules
# ahead of `quint-verify/` ensures specs whose Apalache registration targets a
# separate induction module without `run` declarations still test and simulate
# their filename-matching module.
main_module() {
  local ir=$1 base=$2 spec=$3 reg="quint-verify/$2.json" reg_main=""
  if [ -f "$reg" ]; then
    reg_main=$(jq -r --arg spec "$spec" '
      if .spec == $spec and (.main | type == "string") and (.main | length > 0)
      then .main else empty end' "$reg" 2>/dev/null || true)
  fi
  jq -r --arg base "$base" --arg reg_main "$reg_main" '
    [.modules[].name] as $names
    | ($base | sub("_(contract|boundary|impl)$"; "")) as $stripped
    | if ($names | index($base)) != null then $base
      elif ($stripped != $base and ($names | index($stripped)) != null) then $stripped
      elif ($names | length) == 1 then $names[0]
      elif ($reg_main != "" and ($names | index($reg_main)) != null) then $reg_main
      else empty end' "$ir"
}

# True when `quint-verify/<base>.json` registers `$spec` as a valid 1-step
# `proof_part_of` spec whose parent exists, is distinct, is registered, and is
# not itself a proof part (matching #3232 / #3236). Any malformed, missing,
# chained, or non-1-step registration returns non-zero so the spec falls back
# to the normal `run` requirement.
is_proof_part() {
  local spec=${1#./} base=$2 reg="quint-verify/$2.json" parent parent_base parent_reg
  [ -f "$reg" ] || return 1
  parent=$(jq -r --arg spec "$spec" '
    if .spec == $spec
      and (.proof_part_of | type == "string")
      and (.proof_part_of | length > 0)
      and .proof_part_of != $spec
      and .max_steps == 1
      and ((has("full_max_steps") | not) or .full_max_steps == 1)
    then .proof_part_of else empty end' "$reg" 2>/dev/null) || return 1
  [ -n "$parent" ] || return 1
  [ -f "$parent" ] || return 1
  parent_base=$(basename "$parent" .qnt)
  parent_reg="quint-verify/$parent_base.json"
  [ -f "$parent_reg" ] || return 1
  jq -e --arg parent "$parent" '
    .spec == $parent and ((has("proof_part_of") | not) or .proof_part_of == null)
  ' "$parent_reg" >/dev/null 2>&1 || return 1
}

# Runs quint with stdout in the regular file $1, then copies it to the log.
# Node writes to a pipe without blocking, and quint calls process.exit right
# after printing, which drops whatever a full pipe has not taken yet (#2452).
quint_to() {
  local out=$1 status=0
  shift
  "$quint" "$@" >"$out" || status=$?
  cat "$out" || return 1
  return "$status"
}

# Milliseconds on a clock read only for differences. EPOCHREALTIME is bash 5's,
# with the locale's decimal separator; an older bash counts whole seconds.
now_ms() {
  local now=${EPOCHREALTIME-}
  if [ -n "$now" ]; then
    now=${now/[.,]/}
    printf '%s\n' "${now%???}"
  else
    printf '%s\n' $((SECONDS * 1000))
  fi
}

# Appends " <phase>=<ms>ms" to $dir/phases: the time since the previous lap, or
# since check_spec started. A phase that fails returns before its lap, so the
# file lists the finished phases only.
lap() {
  local now
  now=$(now_ms)
  printf ' %s=%sms' "$2" $((now - lap_at)) >>"$1/phases"
  lap_at=$now
}

check_spec() {
  local spec=$1 dir=$2 base ir out max lap_at main="" main_args=() pure_library=false
  base=$(basename "$spec" .qnt)
  ir=$dir/ir.json
  out=$dir/out
  lap_at=$(now_ms)

  check_definitions "$spec" "$dir" "$base" "$ir" "$out" || return 1
  if $pure_library; then
    return 0
  fi

  # `invariant` is required: a spec without it fails with QNT404. 20 steps and
  # 10000 traces (quint's default) per spec on its owning shard. The seed is
  # random on each run; a violation prints the seed that reproduces it.
  # The worker pool shares CPUs across specs. Each simulation uses one thread.
  quint_to "$out" run "${main_args[@]+"${main_args[@]}"}" --invariant=invariant --max-steps=20 --max-samples="$samples" --verbosity=2 --n-threads=1 "$spec" || return 1
  # max=1 means no trace took a step, so `invariant` was checked on initial states only.
  max=$(sed -nE 's/^Trace length statistics: max=([0-9]+),.*/\1/p' "$out")
  [ -n "$max" ] || fail "$spec" "quint run printed no trace length statistics" || return 1
  [ "$max" -gt 1 ] || fail "$spec" "no trace took a step (max trace length $max): step is never enabled" || return 1
  lap "$dir" run
}

# The typecheck and the tests, which one shard runs for each spec. The typecheck
# phase ends once the parsed run names pass their rules; the test phase follows.
check_definitions() {
  local spec=$1 dir=$2 base=$3 ir=$4 out=$5 module_count runs=() bad=() name passing

  "$quint" typecheck "$spec" || return 1
  "$quint" parse --out="$ir" "$spec" >/dev/null || return 1
  main=$(main_module "$ir" "$base" "$spec")
  [ -n "$main" ] || fail "$spec" "cannot tell the main module: none is named $base and the file has more than one" || return 1
  module_count=$(jq -r '.modules | length' "$ir")
  if [ "$module_count" -gt 1 ] && [ "$main" != "$base" ]; then
    main_args=("--main=$main")
  fi

  # Pure library modules (e.g. `*_rules` contract helper modules under
  # `specs/boundary/` imported by `specs/impl/*_impl.qnt`) contain only
  # `typedef`, `pureval`, and `puredef` declarations and cannot be simulated
  # standalone. They are typechecked here and exercised by their importing specs.
  # quint adds a definition without `pure` for each constructor of a sum type:
  # one that builds the `variant` of its own name, a label of a `typedef`.
  if [ "$module_count" -eq 1 ] && jq -e --arg m "$main" '
    (.modules[] | select(.name == $m) | .declarations) as $decls
    | [$decls[] | select(.kind == "typedef" and .type.kind? == "sum") | .type.fields.fields[].fieldName] as $labels
    | def is_constructor:
        .name as $name
        | .kind == "def" and any($labels[]; . == $name)
        and ((if .expr.kind == "lambda" then .expr.expr else .expr end)
          | .opcode? == "variant" and .args[0].value == $name);
    ($decls | length) > 0
    and ($decls | all(
      .kind == "typedef"
      or (.kind == "def" and (.qualifier == "pureval" or .qualifier == "puredef"))
      or is_constructor
    ))
  ' "$ir" >/dev/null; then
    pure_library=true
    lap "$dir" typecheck
    echo "Pure library module $main: typechecked only (exercised by importing specs)."
    return 0
  fi

  # quint test, without --match, runs only definitions whose name ends in Test.
  # Every run must be one of them, so a run is never left out silently.
  while IFS= read -r name; do
    runs+=("$name")
    case $name in *Test) ;; *) bad+=("$name") ;; esac
  done < <(jq -r --arg m "$main" '.modules[] | select(.name == $m) | .declarations[] | select(.qualifier == "run") | .name' "$ir")
  if is_proof_part "$spec" "$base"; then
    [ ${#runs[@]} -eq 0 ] || fail "$spec" "proof_part_of module $main must define no run (found: ${runs[*]})" || return 1
    lap "$dir" typecheck
    echo "Proof part module $main: run-free per proof_part_of; skipping quint test."
    return 0
  fi
  [ ${#runs[@]} -gt 0 ] || fail "$spec" "module $main defines no run; every spec needs at least one" || return 1
  [ ${#bad[@]} -eq 0 ] || fail "$spec" "quint test skips these runs because their names do not end in Test: ${bad[*]}" || return 1
  lap "$dir" typecheck

  quint_to "$out" test "${main_args[@]+"${main_args[@]}"}" "$spec" || return 1
  passing=$(sed -nE 's/^ *([0-9]+) passing.*/\1/p' "$out")
  [ "$passing" = "${#runs[@]}" ] || fail "$spec" "quint test passed ${passing:-0} test(s) but module $main defines ${#runs[@]} run(s)" || return 1
  lap "$dir" test
}

check_job() {
  local spec=$1 dir=$2 status=0 start=$SECONDS
  mkdir "$dir" || return 1
  # Append only: quint's stderr and the copy of its stdout share this file, and
  # uutils tee splice(2)s into a non-append file at an offset another writer may
  # reuse (#2433).
  check_spec "$spec" "$dir" >>"$dir/log" 2>&1 || status=$?
  printf '%s\n' $((SECONDS - start)) >"$dir/seconds"
  printf '%s\n' "$status" >"$dir/status"
}

discover_specs() {
  local meta crate_dir spec manifest rel_dir known
  if ! meta=$("${CARGO:-cargo}" metadata --format-version 1 --no-deps --offline); then
    echo '::error::cargo metadata failed while discovering Quint specs'
    exit 1
  fi
  local crate_dirs=()
  while IFS= read -r crate_dir; do
    [ -n "$crate_dir" ] && crate_dirs+=("$crate_dir")
  done < <(
    printf '%s\n' "$meta" | jq -r '
      .workspace_root as $root
      | (.workspace_members | map({(.): true}) | add // {}) as $members
      | [
          .packages[]
          | select($members[.id])
          | .manifest_path
          | sub("/Cargo\\.toml$"; "")
          | if startswith($root + "/") then .[(($root | length) + 1):] else empty end
          | select(startswith("crates/"))
        ]
      | sort
      | unique
      | .[]'
  )
  if [ ${#crate_dirs[@]} -eq 0 ]; then
    echo '::error::No workspace crate found under crates/'
    exit 1
  fi
  local unregistered=() manifests
  if [ -d crates ]; then
    if ! manifests=$(find -L crates -name target -prune -o -type f -name Cargo.toml -print); then
      echo '::error::Failed to scan crates/ for Cargo.toml manifests (symlink loop or unreadable path)'
      exit 1
    fi
    while IFS= read -r manifest; do
      [ -n "$manifest" ] || continue
      rel_dir=${manifest%/Cargo.toml}
      known=false
      for crate_dir in "${crate_dirs[@]}"; do
        if [ "$crate_dir" = "$rel_dir" ]; then
          known=true
          break
        fi
      done
      if ! $known; then
        unregistered+=("$manifest")
      fi
    done < <(printf '%s\n' "$manifests" | sort)
  fi
  if [ ${#unregistered[@]} -gt 0 ]; then
    echo "::error::Unregistered crate manifest(s) under crates/: ${unregistered[*]}"
    exit 1
  fi
  for crate_dir in "${crate_dirs[@]}"; do
    [ -d "$crate_dir/specs" ] || continue
    while IFS= read -r spec; do
      [ -n "$spec" ] && specs+=("$spec")
    done < <(find "$crate_dir/specs" -type f -name '*.qnt' ! -path '*/.*' | sort)
  done
}

specs=("$@")
[ $# -gt 0 ] || discover_specs
if [ ${#specs[@]} -eq 0 ]; then
  echo '::error::No Quint spec found under workspace crates specs/**/*.qnt'
  exit 1
fi

shard=${QUINT_SHARD-} shards=${QUINT_SHARDS-}
if [ -z "$shard" ] && [ -z "$shards" ]; then
  shard=1 shards=1
elif ! [[ "$shard" =~ ^[1-9][0-9]{0,3}$ && "$shards" =~ ^[1-9][0-9]{0,3}$ ]] || [ "$shard" -gt "$shards" ]; then
  echo "::error::QUINT_SHARD and QUINT_SHARDS must be set together, with 1 <= QUINT_SHARD <= QUINT_SHARDS (got '$shard' and '$shards')"
  exit 1
fi

# Assign specs round-robin down the size ranking (largest first) so each shard
# checks and simulates only its own specs without repeating quint startup across shards.
order=() selected=() rank=0
while read -r _ i; do
  if [ $((rank % shards)) -eq $((shard - 1)) ]; then
    order+=("$i")
    selected[i]=1
  fi
  rank=$((rank + 1))
done < <(
  for i in "${!specs[@]}"; do
    size=$(wc -c 2>/dev/null <"${specs[i]}") || size=0
    printf '%s %s\n' "$size" "$i"
  done | sort -k1,1nr -k2,2n
)
if [ "${#order[@]}" -eq 0 ]; then
  echo "::error::Shard $shard of $shards has no spec: there are ${#specs[@]}"
  exit 1
fi
samples=10000
if [ "$shards" -gt 1 ]; then
  echo "::notice::Shard $shard of $shards checks ${#order[@]} of ${#specs[@]} specs ($samples samples each)"
fi

cpus=$(nproc 2>/dev/null || sysctl -n hw.ncpu 2>/dev/null) || cpus=1
[[ "$cpus" =~ ^[1-9][0-9]*$ ]] || cpus=1
jobs=${QUINT_CHECK_JOBS-4}
if ! [[ "$jobs" =~ ^[1-9][0-9]*$ ]]; then
  echo '::error::QUINT_CHECK_JOBS must be a positive integer'
  exit 1
fi
if [ "${#jobs}" -gt "${#cpus}" ] || [ "$jobs" -gt "$cpus" ]; then
  jobs=$cpus
fi

work=$(mktemp -d) || exit 1
pool_done=false
cleanup() {
  set +u
  if ! $pool_done && [ -n "$!" ]; then
    kill -TERM -- "-$!" 2>/dev/null || true
    wait "$!" 2>/dev/null || true
  fi
  rm -rf "$work"
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

export quint samples
export -f check_job check_spec check_definitions fail is_proof_part lap main_module now_ms quint_to

# Give the pool and all its children one process group for signal cleanup.
set -m
(
  set +m
  # Quint's first test or run downloads the evaluator into a shared cache.
  if [ "$jobs" -gt 1 ]; then
    printf '%s\n' 'module evaluator { run readyTest = true }' >"$work/evaluator.qnt" || exit 1
    if ! "$quint" test "$work/evaluator.qnt" >"$work/evaluator.log" 2>&1; then
      echo '::warning::Quint evaluator setup failed. Retrying with serial spec checks.'
      cat "$work/evaluator.log"
      jobs=1
    fi
  fi
  # Give the largest specs a head start. Logs are still printed in path order.
  # shellcheck disable=SC2016
  for i in "${order[@]}"; do
    printf '%s\0' "${specs[i]}" "$work/$i"
  done | xargs -0 -n 2 -P "$jobs" "$BASH" -uo pipefail -c 'check_job "$1" "$2"' _
) &
if wait "$!"; then
  pool_done=true
else
  echo '::error::Quint worker pool failed'
fi
set +m

failed=()
for i in "${!specs[@]}"; do
  [ -n "${selected[i]-}" ] || continue
  spec=${specs[i]} dir=$work/$i
  echo "::group::$spec"
  [ -f "$dir/seconds" ] && printf 'quint check (%s samples) took %ss\n' "$samples" "$(cat "$dir/seconds")"
  [ -s "$dir/phases" ] && printf 'quint check phases:%s\n' "$(cat "$dir/phases")"
  if ! cat "$dir/log" 2>&1 || [ "$(cat "$dir/status" 2>/dev/null)" != 0 ]; then
    failed+=("$spec")
  fi
  printf '\n::endgroup::\n'
done

if [ ${#failed[@]} -gt 0 ]; then
  for spec in "${failed[@]}"; do
    echo "::error file=$spec::quint check failed (see the group for $spec above)"
  done
  exit 1
fi

$pool_done || exit 1
