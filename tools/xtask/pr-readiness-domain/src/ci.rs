// SPDX-License-Identifier: Apache-2.0
use crate::{Status, Verdict};

/// A workflow whose `pull_request` runs on the head CI Success requires (#1269).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Workflow {
  Main,
  Lean,
  /// PR readiness tests, which replays the CI Success decision itself.
  Tests,
}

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
  /// Still going without its tag: it holds the head at pending until it shows whose it is.
  Running,
  Ignored,
}

/// One GitHub Actions workflow run on the head commit and how it counts.
pub struct Suite {
  pub suite:    u64,
  pub workflow: Workflow,
  pub state:    Run,
  pub count:    Count,
}

/// Whether a run counts for the PR. It must be fresh: created at or after the moment the PR last
/// became Ready or its head last changed. A Main PR CI run then counts; its Draft-time shape is
/// left out by `main_state`, and another PR's run on its head tested the same code. Others count
/// only when they have the "CI Success tag #<PR>" job of this PR. That job is skipped in a
/// Draft-time run and names another PR in that PR's run, so neither stands in for this PR's absent
/// run, and a fork PR's runs count without a branch to match. A run still going without its tag
/// holds the head at pending. A finished run whose tag job failed, was cancelled or has not
/// finished is still this PR's run (#1864): it counts, and `gate_job` with the tag job keeps it
/// from passing.
pub fn counts(main: bool, fresh: bool, tag: Job, state: Run) -> Count {
  if !fresh {
    Count::Ignored
  } else if main {
    Count::Counted
  } else {
    match (tag, state) {
      | (Job::Succeeded, _) => Count::Counted,
      | (_, Run::Running) => Count::Running,
      | (Job::Failed | Job::Running, _) => Count::Counted,
      | (Job::Missing | Job::Skipped, _) => Count::Ignored,
    }
  }
}

/// Whether a workflow run on a `merge_group` commit counts for `CI Success` (#2082).
/// Unlike `pull_request` heads, a merge group commit is synthesized exclusively for the queued
/// entry and runs no Draft-time or per-PR tag jobs; only `merge_group` runs from the canonical
/// workflow files count.
pub fn merge_group_counts(is_merge_group_event: bool, canonical_file: bool) -> Count {
  if is_merge_group_event && canonical_file {
    Count::Counted
  } else {
    Count::Ignored
  }
}

/// The worse of two check runs of the same job (e.g. two shards of `merge-group-tests`, or a shard
/// and the gate behind them): failed, then running, then missing, then skipped, then succeeded.
pub fn merge_job(a: Job, b: Job) -> Job {
  match (a, b) {
    | (Job::Failed, _) | (_, Job::Failed) => Job::Failed,
    | (Job::Running, _) | (_, Job::Running) => Job::Running,
    | (Job::Missing, _) | (_, Job::Missing) => Job::Missing,
    | (Job::Skipped, _) | (_, Job::Skipped) => Job::Skipped,
    | (Job::Succeeded, Job::Succeeded) => Job::Succeeded,
  }
}

/// Combines a workflow suite's own state with its terminal gate job (e.g. `Fraktor CI Gate`,
/// `Lean Verify Gate`, or `readiness-tests`) or its tag job on a PR head. A missing or running gate holds the suite open;
/// a skipped or failed gate fails the suite even if GitHub reported the suite completed.
pub fn gate_job(state: Run, gate_check: Job) -> Run {
  let gate = match gate_check {
    | Job::Missing | Job::Running => Run::Running,
    | Job::Skipped | Job::Failed => Run::Failed,
    | Job::Succeeded => Run::Succeeded,
  };
  require(state, gate)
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

/// What two required workflows need together: success only when both succeeded, and a missing
/// workflow holds the pair back like a running one.
pub fn require(a: Run, b: Run) -> Run {
  match (a, b) {
    | (Run::Cancelled | Run::Failed, _) => a,
    | (_, Run::Cancelled | Run::Failed) => b,
    | (Run::Running, _) => a,
    | (_, Run::Running) => b,
    | (Run::Missing, _) => a,
    | (_, Run::Missing) => b,
    | (Run::Succeeded, Run::Succeeded) => Run::Succeeded,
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
/// build jobs succeeded is Passed; all four skipped with docs-check succeeded is DocsOnly; the
/// three skipped with docs-check skipped is the Draft-time shape, whatever fast-gates did.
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

/// The shape of finished `merge_group` Main PR CI core jobs: `pipeline` is `fast-gates`,
/// `merge-group-preflight`, and `merge-group-tests` together. All three pipeline jobs succeeded
/// with `docs-check` skipped is `Passed`; all three skipped with `docs-check` succeeded is
/// `DocsOnly`. Unlike `pull_request`, a `merge_group` run has no Draft shape, so any other
/// finished mix (including all jobs skipped) is `Skipped` and fails `CI Success` (#2082).
fn merge_group_shape(pipeline: Seen, docs: Seen) -> Core {
  match (pipeline, docs) {
    | (Seen::Succeeded, Seen::Skipped) => Core::Passed,
    | (Seen::Skipped, Seen::Succeeded) => Core::DocsOnly,
    | _ => Core::Skipped,
  }
}

/// The core jobs of one `merge_group` Main PR CI run: `fast-gates`, `merge-group-preflight`,
/// `merge-group-tests` (folded across shards and their gate), and `docs-check`.
pub fn merge_group_core(fast: Job, preflight: Job, tests: Job, docs: Job) -> Core {
  let pipeline = both(both(seen(fast), seen(preflight)), seen(tests));
  match both(pipeline, seen(docs)) {
    | Seen::Failed => Core::Failed,
    | Seen::Pending => Core::Pending,
    | _ => merge_group_shape(pipeline, seen(docs)),
  }
}

fn broken(run: Run) -> bool {
  matches!(run, Run::Cancelled | Run::Failed)
}

fn finished(run: Run) -> bool {
  matches!(run, Run::Succeeded)
}

/// The three required workflows together: Main PR CI, Lean Verify and PR readiness tests, each the
/// fold of its counted runs. Quint Verify runs on main only (#1352); the MBT replays run in Main PR
/// CI behind Fraktor CI Gate.
pub fn required(main: Run, lean: Run, tests: Run) -> Run {
  require(require(main, lean), tests)
}

/// CI Success for one head. `runs` is `required` of the three workflows, and `core` the fold of the
/// core jobs of the counted Main PR CI runs.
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

/// The counted runs of `workflow`.
pub fn counted(suites: &[Suite], workflow: Workflow) -> impl Iterator<Item = &Suite> {
  suites.iter().filter(move |s| s.workflow == workflow && s.count == Count::Counted)
}

/// The fold of the runs of `workflow` that count or are still going without their tag.
pub fn state(suites: &[Suite], workflow: Workflow) -> Run {
  suites.iter().filter(|s| s.workflow == workflow).fold(Run::Missing, |acc, s| match s.count {
    | Count::Counted => merge_run(acc, s.state),
    | Count::Running => merge_run(acc, Run::Running),
    | Count::Ignored => acc,
  })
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
    | Gate::Waiting => "Awaiting this PR's Main PR CI, Lean Verify and readiness test runs since Ready or a push",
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
