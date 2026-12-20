// SPDX-License-Identifier: Apache-2.0

//! Decisions of the actor-kernel cargo-mutants workflow.

/// The result GitHub Actions reports for a job that the final job needs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JobResult {
  Success,
  Failure,
  Cancelled,
  Skipped,
}

/// The libtest filter a run passes to every test command.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Filter {
  Absent,
  /// Starts with `-`, so Cargo would read it as an option such as `--help`.
  Option,
  Name,
}

/// Why the baseline refuses to start the shards.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BaselineFault {
  FilterIsOption,
  UnfilteredMbt,
  NoTests,
  NoMutants,
  OverBudget,
}

/// cargo-mutants' own minimum test timeout, in seconds, added to the longest dilated wait.
pub const MINIMUM_TEST_TIMEOUT_SECS: u64 = 20;
/// cargo-mutants' own default ratio of the test timeout to the baseline test time.
pub const TEST_TIMEOUT_MULTIPLIER: u64 = 5;
/// The baseline job's `timeout-minutes`, in seconds: no measured baseline is longer.
pub const BASELINE_SECS_LIMIT: u64 = 1_800;
/// The timeout of the longest baseline: `BASELINE_SECS_LIMIT * TEST_TIMEOUT_MULTIPLIER`.
pub const MAXIMUM_TEST_TIMEOUT_SECS: u64 = 9_000;

/// Rejects a filter Cargo reads as an option, and an MBT run over every ignored replay, which
/// takes about ten minutes per mutant.
#[must_use]
pub fn filter_fault(mbt: bool, filter: Filter) -> Option<BaselineFault> {
  match filter {
    | Filter::Option => Some(BaselineFault::FilterIsOption),
    | Filter::Absent => {
      if mbt {
        Some(BaselineFault::UnfilteredMbt)
      } else {
        None
      }
    },
    | Filter::Name => None,
  }
}

/// The measured baseline time, at most the baseline job's limit.
#[must_use]
pub fn capped_secs(elapsed_secs: u64) -> u64 {
  if elapsed_secs > BASELINE_SECS_LIMIT {
    BASELINE_SECS_LIMIT
  } else {
    elapsed_secs
  }
}

/// The longest real-time wait in the actor-kernel tests, before `FRAKTOR_TEST_TIME_FACTOR`:
/// `dilated(Duration::from_secs(60))` in `event_stream_test.rs`, `ask_protocol_test.rs` and
/// `channel_boundary.rs`.
pub const LONGEST_TEST_WAIT_SECS: u64 = 60;
/// The longest real-time wait in the ignored MBT replays: `dilated(Duration::from_secs(600))` in
/// `temp_container_mbt_test.rs`.
pub const LONGEST_MBT_WAIT_SECS: u64 = 600;

/// The shortest per-mutant timeout: a mutant on a failure path can make a test wait out its
/// longest dilated wait before it fails, which the baseline's passing run never shows.
#[must_use]
pub fn minimum_timeout(mbt: bool, time_factor: u64) -> u64 {
  let wait = if mbt { LONGEST_MBT_WAIT_SECS } else { LONGEST_TEST_WAIT_SECS };
  match wait.checked_mul(time_factor) {
    | Some(dilated) => dilated.saturating_add(MINIMUM_TEST_TIMEOUT_SECS),
    | None => MAXIMUM_TEST_TIMEOUT_SECS,
  }
}

/// Five times the measured baseline, as cargo-mutants derives its own timeout.
#[must_use]
pub fn measured_timeout(elapsed_secs: u64) -> u64 {
  capped_secs(elapsed_secs).checked_mul(TEST_TIMEOUT_MULTIPLIER).unwrap_or(MAXIMUM_TEST_TIMEOUT_SECS)
}

/// `value`, or `floor` when `value` is below it.
#[must_use]
pub fn at_least(value: u64, floor: u64) -> u64 {
  if value < floor {
    floor
  } else {
    value
  }
}

/// The per-mutant test timeout in seconds: [`measured_timeout`], but never shorter than
/// [`minimum_timeout`]; or `NoTests` when the baseline ran no test.
pub fn mutant_timeout(passed: u64, elapsed_secs: u64, mbt: bool, time_factor: u64) -> Result<u64, BaselineFault> {
  if passed == 0 {
    return Err(BaselineFault::NoTests);
  }
  Ok(at_least(measured_timeout(elapsed_secs), minimum_timeout(mbt, time_factor)))
}

/// Seconds of a shard job's 360-minute limit left for testing mutants: 30 minutes go to checkout,
/// the toolchain, the first build and the artifact upload.
pub const SHARD_TEST_SECS: u64 = 19_800;

/// The mutants of the largest shard when `mutants` are sliced into `shards` shards.
#[must_use]
pub fn largest_shard(mutants: u64, shards: u64) -> u64 {
  match mutants.checked_div(shards) {
    | None => mutants,
    | Some(whole) => match whole.checked_mul(shards) {
      | Some(covered) => {
        if covered < mutants {
          whole.saturating_add(1)
        } else {
          whole
        }
      },
      | None => whole,
    },
  }
}

/// Refuses a run that selects no mutant, and a run whose largest shard cannot finish in
/// [`SHARD_TEST_SECS`] even if every mutant took only the baseline's test time, so a run bound to
/// hit the job limit never takes the runners.
#[must_use]
pub fn budget_fault(elapsed_secs: u64, mutants: u64, shards: u64) -> Option<BaselineFault> {
  if mutants == 0 {
    return Some(BaselineFault::NoMutants);
  }
  let secs = capped_secs(elapsed_secs);
  match largest_shard(mutants, shards).checked_mul(secs) {
    | Some(needed) => {
      if needed <= SHARD_TEST_SECS {
        None
      } else {
        Some(BaselineFault::OverBudget)
      }
    },
    | None => Some(BaselineFault::OverBudget),
  }
}

/// The counts one shard's `mutants.out/outcomes.json` reports.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Tally {
  /// Entries of the `outcomes` array whose scenario is a mutant.
  pub entries: u64,
  pub total: u64,
  pub caught: u64,
  pub missed: u64,
  pub timeout: u64,
  pub unviable: u64,
}

/// What one shard artifact records.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ShardRecord {
  /// `exit-code.txt`: cargo-mutants' exit code, or 1 when the shard step failed otherwise.
  pub exit: u32,
  /// Length of `mutants.out/mutants.json`, the mutants the shard was given.
  pub listed: u64,
  /// `mutants.out/outcomes.json`, absent when cargo-mutants tested nothing.
  pub tally: Option<Tally>,
}

/// What one shard contributes to the aggregate.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ShardVerdict {
  Failed,
  Unaccounted,
  ExitMismatch,
  /// No viable mutant: none was listed, or every listed mutant failed to build.
  Empty,
  Tested { timeout: bool, missed: bool },
}

/// The exit code cargo-mutants 27.1.0 returns for a tally: a timeout before a missed mutant.
#[must_use]
pub fn expected_exit(t: &Tally) -> u32 {
  if t.timeout > 0 {
    3
  } else if t.missed > 0 {
    2
  } else {
    0
  }
}

/// Whether the four outcome counts sum to the total; a sum past `u64::MAX` never does.
fn adds_up(t: &Tally) -> bool {
  match t.caught.checked_add(t.missed) {
    | None => false,
    | Some(a) => match a.checked_add(t.timeout) {
      | None => false,
      | Some(b) => match b.checked_add(t.unviable) {
        | None => false,
        | Some(c) => c == t.total,
      },
    },
  }
}

/// Whether `exit-code.txt` holds an exit code cargo-mutants returns after testing every mutant.
#[must_use]
pub fn finished(exit: u32) -> bool {
  exit == 0 || exit == 2 || exit == 3
}

fn tally_verdict(exit: u32, listed: u64, t: &Tally) -> ShardVerdict {
  if t.entries != listed || t.total != listed || !adds_up(t) {
    ShardVerdict::Unaccounted
  } else if expected_exit(t) != exit {
    ShardVerdict::ExitMismatch
  } else if t.unviable == t.total {
    ShardVerdict::Empty
  } else {
    ShardVerdict::Tested { timeout: t.timeout > 0, missed: t.missed > 0 }
  }
}

/// Checks one shard on its own, so a short shard cannot offset a long one.
#[must_use]
pub fn shard_verdict(r: &ShardRecord) -> ShardVerdict {
  if !finished(r.exit) {
    return ShardVerdict::Failed;
  }
  match &r.tally {
    | None => {
      if r.exit == 0 && r.listed == 0 {
        ShardVerdict::Empty
      } else {
        ShardVerdict::Unaccounted
      }
    },
    | Some(t) => tally_verdict(r.exit, r.listed, t),
  }
}

/// Whether a shard artifact names a shard of this run.
#[must_use]
pub fn belongs(expected: u64, index: u64, count: u64) -> bool {
  count == expected && index < expected
}

/// Facts the final job reads from the job results and the shard artifacts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Findings {
  pub baseline_ok: bool,
  pub shards_ok: bool,
  pub shard_failed: bool,
  pub shard_missing: bool,
  pub shard_unexpected: bool,
  pub unaccounted: bool,
  pub exit_mismatch: bool,
  pub no_mutants: bool,
  pub timeout: bool,
  pub missed: bool,
}

/// The findings before any shard artifact is read.
#[must_use]
pub fn start(baseline: JobResult, shards: JobResult) -> Findings {
  Findings {
    baseline_ok: matches!(baseline, JobResult::Success),
    shards_ok: matches!(shards, JobResult::Success),
    shard_failed: false,
    shard_missing: false,
    shard_unexpected: false,
    unaccounted: false,
    exit_mismatch: false,
    no_mutants: true,
    timeout: false,
    missed: false,
  }
}

/// Adds one shard's verdict. A fault once found is never cleared.
#[must_use]
pub fn absorb(f: Findings, v: ShardVerdict) -> Findings {
  match v {
    | ShardVerdict::Failed => Findings { shard_failed: true, ..f },
    | ShardVerdict::Unaccounted => Findings { unaccounted: true, ..f },
    | ShardVerdict::ExitMismatch => Findings { exit_mismatch: true, ..f },
    | ShardVerdict::Empty => f,
    | ShardVerdict::Tested { timeout, missed } => {
      Findings { no_mutants: false, timeout: f.timeout || timeout, missed: f.missed || missed, ..f }
    },
  }
}

/// Records which shards arrived: `placed` artifacts named distinct shards of this run, and
/// `stray` says whether any other artifact arrived.
#[must_use]
pub fn coverage(f: Findings, expected: u64, placed: u64, stray: bool) -> Findings {
  Findings { shard_missing: placed < expected, shard_unexpected: stray || placed > expected, ..f }
}

/// Why the aggregated run fails, in the order the final job checks it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Fault {
  BaselineFailed,
  ShardJobFailed,
  ShardFailed,
  MissingShard,
  UnexpectedShard,
  Unaccounted,
  ExitMismatch,
  NoMutants,
  Timeout,
  Missed,
}

/// The first fault of an aggregated cargo-mutants run, or `None` when every
/// shard finished cleanly and no mutant was missed or timed out.
#[must_use]
pub fn fault(f: Findings) -> Option<Fault> {
  if !f.baseline_ok {
    Some(Fault::BaselineFailed)
  } else if !f.shards_ok {
    Some(Fault::ShardJobFailed)
  } else if f.shard_failed {
    Some(Fault::ShardFailed)
  } else if f.shard_missing {
    Some(Fault::MissingShard)
  } else if f.shard_unexpected {
    Some(Fault::UnexpectedShard)
  } else if f.unaccounted {
    Some(Fault::Unaccounted)
  } else if f.exit_mismatch {
    Some(Fault::ExitMismatch)
  } else if f.no_mutants {
    Some(Fault::NoMutants)
  } else if f.timeout {
    Some(Fault::Timeout)
  } else if f.missed {
    Some(Fault::Missed)
  } else {
    None
  }
}
