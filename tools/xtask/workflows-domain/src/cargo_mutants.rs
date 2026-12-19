// SPDX-License-Identifier: Apache-2.0

//! Decisions of the actor-kernel cargo-mutants workflow.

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
  UnreadableClock,
  TimeoutOverBudget,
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

/// One test the libtest filter could run, with the longest real-time wait its source declares
/// (`dilated(Duration::from_secs(N))`, before `FRAKTOR_TEST_TIME_FACTOR`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TestWait {
  /// Whether this run's filter, and `--include-ignored` when MBT is on, selects the test.
  pub selected:  bool,
  pub wait_secs: u64,
}

/// Folds one test into the longest wait among the tests the run selects. A test the run does not
/// select never raises it, so a narrow filter is not charged for waits it never runs.
#[must_use]
pub fn raise_wait(longest: u64, test: TestWait) -> u64 {
  if test.selected && test.wait_secs > longest {
    test.wait_secs
  } else {
    longest
  }
}

/// The shortest per-mutant timeout: a mutant on a failure path can make a selected test wait out
/// its longest dilated wait before it fails, which the baseline's passing run never shows.
#[must_use]
pub fn minimum_timeout(longest_wait_secs: u64, time_factor: u64) -> u64 {
  match longest_wait_secs.checked_mul(time_factor) {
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
pub fn mutant_timeout(
  passed: u64,
  elapsed_secs: u64,
  longest_wait_secs: u64,
  time_factor: u64,
) -> Result<u64, BaselineFault> {
  if passed == 0 {
    return Err(BaselineFault::NoTests);
  }
  Ok(at_least(measured_timeout(elapsed_secs), minimum_timeout(longest_wait_secs, time_factor)))
}

/// Seconds kept at the end of a job for uploading the artifact.
pub const UPLOAD_MARGIN_SECS: u64 = 300;

/// Seconds a job of `job_minutes` that started at `started` (Unix seconds) has left for testing
/// mutants when the plan runs at `now`, less [`UPLOAD_MARGIN_SECS`]; or `None` when the start
/// cannot be trusted: absent, in the future, or longer ago than the job's limit.
#[must_use]
pub fn test_budget_secs(job_minutes: u64, started: Option<u64>, now: u64) -> Option<u64> {
  match started {
    | None => None,
    | Some(started) => match now.checked_sub(started) {
      | None => None,
      | Some(used) => match job_minutes.checked_mul(60) {
        | None => None,
        | Some(limit) => match limit.checked_sub(used) {
          | None => None,
          | Some(left) => Some(left.saturating_sub(UPLOAD_MARGIN_SECS)),
        },
      },
    },
  }
}

/// What one mutant costs at least: a rerun of the baseline tests after an incremental rebuild,
/// both measured by the baseline step and capped at the baseline job's limit.
#[must_use]
pub fn mutant_cost(baseline_secs: u64, rebuild_secs: u64) -> u64 {
  capped_secs(baseline_secs).saturating_add(capped_secs(rebuild_secs))
}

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

/// Refuses a run that selects no mutant, a job whose start cannot be trusted, a per-mutant
/// `timeout` that alone exceeds the job's `budget` (see [`test_budget_secs`]), and a run whose
/// largest shard cannot finish in that budget even if every mutant cost only its rebuild and one
/// baseline run ([`mutant_cost`]), so a run bound to hit the job limit never takes the runners.
/// `timeout` times the mutants is not the rule: a timeout runs out only on a hung mutant.
#[must_use]
pub fn budget_fault(cost: u64, mutants: u64, shards: u64, budget: Option<u64>, timeout: u64) -> Option<BaselineFault> {
  if mutants == 0 {
    return Some(BaselineFault::NoMutants);
  }
  match budget {
    | None => Some(BaselineFault::UnreadableClock),
    | Some(budget) => {
      if timeout > budget {
        Some(BaselineFault::TimeoutOverBudget)
      } else {
        match largest_shard(mutants, shards).checked_mul(cost) {
          | Some(needed) => {
            if needed <= budget {
              None
            } else {
              Some(BaselineFault::OverBudget)
            }
          },
          | None => Some(BaselineFault::OverBudget),
        }
      }
    },
  }
}
