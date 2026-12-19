// SPDX-License-Identifier: Apache-2.0
use crate::{Status, Verdict};

/// The `pull_request` runs of one workflow that count for the head, folded worst first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Run {
  /// No run counts.
  Missing,
  /// Queued or in progress.
  Running,
  Cancelled,
  Failed,
  Succeeded,
}

/// The latest check run of one Main PR CI job in the newest run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Job {
  /// The job has no check run yet, as in a run that is still queued.
  Missing,
  Running,
  Succeeded,
  Skipped,
  /// Failed, cancelled, timed out or any other conclusion.
  Failed,
}

/// The core jobs of the newest Main PR CI run: check-tests, check-lints, fast-gates and check.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Core {
  Pending,
  Passed,
  /// Skipped by a docs-only change, which docs-check covers instead.
  DocsOnly,
  /// The Draft-time shape: check-tests, check-lints, check and docs-check skipped. Such a run is
  /// not counted, even when GitHub created it after the Ready event.
  Draft,
  /// Skipped in another way, which no Ready-time run does.
  Skipped,
  Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Gate {
  /// A run or a core job failed or was cancelled.
  Failed,
  /// A run or a core job has not finished, or no run counts yet.
  Waiting,
  /// Every run finished, but the PR is a Draft.
  Draft,
  /// A core job of a Ready-time run was skipped outside a docs-only change.
  Skipped,
  Ready,
}

/// How one run of a required workflow counts for the PR.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Count {
  Counted,
  Ignored,
}

/// One Main PR CI run on the head commit and how it counts.
pub struct Suite {
  pub suite:    u64,
  pub state:    Run,
  pub count:    Count,
}

/// Whether a run counts for the PR: it must be fresh, created at or after the moment the PR last
/// became Ready or its head last changed. A Draft-shaped Main PR CI run is left out by `main_state`.
pub fn counts(fresh: bool) -> Count {
  if fresh {
    Count::Counted
  } else {
    Count::Ignored
  }
}

/// The worse of two counted runs of one workflow: failed or cancelled, then running, then
/// succeeded. A missing run adds nothing.
pub fn merge_run(a: Run, b: Run) -> Run {
  match (a, b) {
    | (Run::Cancelled | Run::Failed, _) => a,
    | (_, Run::Cancelled | Run::Failed) => b,
    | (Run::Running, _) => a,
    | (_, Run::Running) => b,
    | (Run::Succeeded, _) => a,
    | (Run::Missing, _) => b,
  }
}


/// The worse of the core jobs of two counted Main PR CI runs: failed, then pending, then wrongly
/// skipped, then passed. A Draft-shaped run adds nothing.
pub fn merge_core(a: Core, b: Core) -> Core {
  match (a, b) {
    | (Core::Failed, _) => a,
    | (_, Core::Failed) => b,
    | (Core::Pending, _) => a,
    | (_, Core::Pending) => b,
    | (Core::Skipped, _) => a,
    | (_, Core::Skipped) => b,
    | (Core::Draft, _) => b,
    | (Core::Passed | Core::DocsOnly, _) => a,
  }
}

/// What a set of core jobs shows together: a failure first, then an unfinished job, then all
/// succeeded, all skipped or a mix. Small tables keep the Lean extraction of `core` small (#1269).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Seen {
  Failed,
  Pending,
  Succeeded,
  Skipped,
  Mixed,
}

fn seen(job: Job) -> Seen {
  match job {
    | Job::Failed => Seen::Failed,
    | Job::Missing | Job::Running => Seen::Pending,
    | Job::Succeeded => Seen::Succeeded,
    | Job::Skipped => Seen::Skipped,
  }
}

/// Two sets of core jobs together.
fn both(a: Seen, b: Seen) -> Seen {
  match (a, b) {
    | (Seen::Failed, _) | (_, Seen::Failed) => Seen::Failed,
    | (Seen::Pending, _) | (_, Seen::Pending) => Seen::Pending,
    | (Seen::Succeeded, Seen::Succeeded) => Seen::Succeeded,
    | (Seen::Skipped, Seen::Skipped) => Seen::Skipped,
    | _ => Seen::Mixed,
  }
}

/// The shape of finished core jobs: `trio` is check-tests, check-lints and check together. All four
/// build jobs succeeded is Passed; all four skipped with docs-check succeeded is DocsOnly; the three
/// skipped with docs-check skipped is the Draft-time shape, whatever fast-gates did.
fn shape(trio: Seen, fast: Seen, docs: Seen) -> Core {
  match trio {
    | Seen::Succeeded => match fast {
      | Seen::Succeeded => Core::Passed,
      | _ => Core::Skipped,
    },
    | Seen::Skipped => match docs {
      | Seen::Succeeded => match fast {
        | Seen::Skipped => Core::DocsOnly,
        | _ => Core::Skipped,
      },
      | Seen::Skipped => Core::Draft,
      | _ => Core::Skipped,
    },
    | _ => Core::Skipped,
  }
}

/// The core jobs of one Main PR CI run: a failure first, then an unfinished job, then their shape.
pub fn core(tests: Job, lints: Job, fast: Job, check: Job, docs: Job) -> Core {
  let trio = both(both(seen(tests), seen(lints)), seen(check));
  match both(both(trio, seen(fast)), seen(docs)) {
    | Seen::Failed => Core::Failed,
    | Seen::Pending => Core::Pending,
    | _ => shape(trio, seen(fast), seen(docs)),
  }
}

fn broken(run: Run) -> bool {
  matches!(run, Run::Cancelled | Run::Failed)
}

fn finished(run: Run) -> bool {
  matches!(run, Run::Succeeded)
}

/// CI Success for one head. `runs` is the fold of the counted Main PR CI runs, and `core` the fold
/// of their core jobs.
pub fn gate(draft: bool, runs: Run, core: Core) -> Gate {
  if broken(runs) || matches!(core, Core::Failed) {
    Gate::Failed
  } else if !finished(runs) || matches!(core, Core::Pending | Core::Draft) {
    Gate::Waiting
  } else if draft {
    Gate::Draft
  } else if matches!(core, Core::Passed | Core::DocsOnly) {
    Gate::Ready
  } else {
    Gate::Skipped
  }
}

pub fn verdict(gate: Gate) -> Verdict {
  match gate {
    | Gate::Failed | Gate::Skipped => Verdict::Failure,
    | Gate::Waiting | Gate::Draft => Verdict::Pending,
    | Gate::Ready => Verdict::Success,
  }
}

/// The counted runs.
pub fn counted(suites: &[Suite]) -> impl Iterator<Item = &Suite> {
  suites.iter().filter(|s| s.count == Count::Counted)
}


/// The fold of the counted Main PR CI runs and their core jobs. A Draft-shaped run is left out.
pub fn main_state(runs: &[(Run, Core)]) -> (Run, Core) {
  runs
    .iter()
    .filter(|(_, core)| !matches!(core, Core::Draft))
    .fold((Run::Missing, Core::Draft), |(run, core), (r, c)| (merge_run(run, *r), merge_core(core, *c)))
}

pub fn describe(gate: Gate) -> &'static str {
  match gate {
    | Gate::Failed => "A run or core job failed or was cancelled on this head, rerun it or push",
    | Gate::Waiting => "Awaiting this PR's Main PR CI runs since Ready or a push",
    | Gate::Draft => "Draft, CI Success passes only after Ready",
    | Gate::Skipped => "Main PR CI skipped a core job outside a docs-only change",
    | Gate::Ready => "CI complete",
  }
}

fn rank(state: &str) -> u8 {
  match state {
    | "error" => 3,
    | "failure" => 2,
    | "pending" => 1,
    | _ => 0,
  }
}

/// The worse of the review status and the CI status. A tie keeps the review status.
pub fn worse(review: Status, ci: Status) -> Status {
  if rank(ci.0) > rank(review.0) {
    ci
  } else {
    review
  }
}

pub fn combine(review: Status, gate: Gate) -> Status {
  worse(review, Status(verdict(gate).state(), describe(gate).into()))
}
