// SPDX-License-Identifier: Apache-2.0
//! The runner of every job in the contracted workflows that can take a self-hosted runner (#1319).
//! `check-workflows` renders each job's `runs-on` expression from `rules` and rejects any other
//! text.

/// `github.event_name` of the run.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Event {
  PullRequest,
  MergeGroup,
  Push,
  Schedule,
  Dispatch,
}

/// `github.event.pull_request.draft` in the event payload. Only a pull request reads it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Draft {
  Draft,
  Ready,
}

/// Whether the pull request head is a branch of this repository. Only a pull request reads it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Origin {
  SameRepository,
  Fork,
}

/// Whether the attempt starts before or after the pull request's latest Ready transition. A re-run
/// keeps the payload of its first attempt, so no expression can read this, and the route ignores
/// it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Phase {
  BeforeReady,
  AfterReady,
}

/// `inputs.runner` of a manual run.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DispatchRunner {
  Hosted,
  Pool,
}

/// `matrix.os` of the job's row. Only `HostLink` has rows.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Os {
  Linux,
  Macos,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Run {
  pub event:    Event,
  pub draft:    Draft,
  pub origin:   Origin,
  pub phase:    Phase,
  pub dispatch: DispatchRunner,
  pub os:       Os,
}

/// The routing kind of a job.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Job {
  /// Plans the other jobs of its workflow: `pr-ci-jobs` and each workflow's `changes`.
  Entry,
  /// Jobs that only aggregate other jobs' results: the Quint and Lean gates, `check` and the Quint time
  /// margins.
  Gate,
  FastGates,
  /// Rust and Quint work that a merge group repeats on the merge-queue pool.
  Heavy,
  /// `quint`, which a manual run can send to the shared pool.
  Quint,
  /// `execution-host-link-check`, whose macOS row stays on GitHub's runner.
  HostLink,
  /// The scheduled and manual Quint full runs.
  QuintFull,
  LeanProofs,
}

/// The runner a job asks for.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Runner {
  UbuntuLatest,
  Ubuntu2404,
  MatrixOs,
  PrPool,
  QueuePool,
  SharedPool,
  LeanPool,
}

/// A condition of one routing rule.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum When {
  MacosRow,
  MergeGroup,
  Schedule,
  PoolDispatch,
  NotPullRequest,
  ReadySameRepository,
  Otherwise,
}

fn ready_same_repository(run: Run) -> bool {
  match (run.event, run.draft, run.origin) {
    | (Event::PullRequest, Draft::Ready, Origin::SameRepository) => true,
    | _ => false,
  }
}

/// The runner `job` asks for in `run`.
pub fn route(run: Run, job: Job) -> Runner {
  let ready = ready_same_repository(run);
  let merge_group = matches!(run.event, Event::MergeGroup);
  // The heavy checks run on main once an hour on the PR pool (#1217).
  let schedule = matches!(run.event, Event::Schedule);
  let pull_request = matches!(run.event, Event::PullRequest);
  match job {
    // Light jobs stay on GitHub's runners, so they never queue behind heavy jobs on a busy pool.
    | Job::Entry | Job::Gate => Runner::UbuntuLatest,
    | Job::FastGates | Job::Heavy => {
      if merge_group {
        Runner::QueuePool
      } else if schedule || ready {
        Runner::PrPool
      } else {
        Runner::UbuntuLatest
      }
    },
    | Job::Quint => {
      if merge_group {
        Runner::QueuePool
      } else if schedule {
        Runner::PrPool
      } else if matches!((run.event, run.dispatch), (Event::Dispatch, DispatchRunner::Pool)) {
        Runner::SharedPool
      } else if ready {
        Runner::PrPool
      } else {
        Runner::UbuntuLatest
      }
    },
    | Job::HostLink => {
      if matches!(run.os, Os::Macos) {
        Runner::MatrixOs
      } else if merge_group {
        Runner::QueuePool
      } else if schedule || ready {
        Runner::PrPool
      } else {
        Runner::UbuntuLatest
      }
    },
    | Job::QuintFull => {
      if merge_group {
        Runner::QueuePool
      } else if !pull_request {
        Runner::SharedPool
      } else if ready {
        Runner::PrPool
      } else {
        Runner::UbuntuLatest
      }
    },
    | Job::LeanProofs => {
      if !pull_request || ready {
        Runner::LeanPool
      } else {
        Runner::Ubuntu2404
      }
    },
  }
}

/// Whether `job` takes a self-hosted runner in `run`.
pub fn takes_self_hosted(run: Run, job: Job) -> bool {
  match route(run, job) {
    | Runner::UbuntuLatest | Runner::Ubuntu2404 | Runner::MatrixOs => false,
    | Runner::PrPool | Runner::QueuePool | Runner::SharedPool | Runner::LeanPool => true,
  }
}

/// `route` as first-match rules, the form `check-workflows` renders into `runs-on`.
pub fn rules(job: Job) -> &'static [(When, Runner)] {
  match job {
    | Job::Entry | Job::Gate => &[(When::Otherwise, Runner::UbuntuLatest)],
    | Job::FastGates | Job::Heavy => &[
      (When::MergeGroup, Runner::QueuePool),
      (When::Schedule, Runner::PrPool),
      (When::ReadySameRepository, Runner::PrPool),
      (When::Otherwise, Runner::UbuntuLatest),
    ],
    | Job::Quint => &[
      (When::MergeGroup, Runner::QueuePool),
      (When::Schedule, Runner::PrPool),
      (When::PoolDispatch, Runner::SharedPool),
      (When::ReadySameRepository, Runner::PrPool),
      (When::Otherwise, Runner::UbuntuLatest),
    ],
    | Job::HostLink => &[
      (When::MacosRow, Runner::MatrixOs),
      (When::MergeGroup, Runner::QueuePool),
      (When::Schedule, Runner::PrPool),
      (When::ReadySameRepository, Runner::PrPool),
      (When::Otherwise, Runner::UbuntuLatest),
    ],
    | Job::QuintFull => &[
      (When::MergeGroup, Runner::QueuePool),
      (When::NotPullRequest, Runner::SharedPool),
      (When::ReadySameRepository, Runner::PrPool),
      (When::Otherwise, Runner::UbuntuLatest),
    ],
    | Job::LeanProofs => &[
      (When::NotPullRequest, Runner::LeanPool),
      (When::ReadySameRepository, Runner::LeanPool),
      (When::Otherwise, Runner::Ubuntu2404),
    ],
  }
}

/// Whether `when` holds in `run`.
pub fn holds(when: When, run: Run) -> bool {
  match when {
    | When::MacosRow => matches!(run.os, Os::Macos),
    | When::MergeGroup => matches!(run.event, Event::MergeGroup),
    | When::Schedule => matches!(run.event, Event::Schedule),
    | When::PoolDispatch => matches!((run.event, run.dispatch), (Event::Dispatch, DispatchRunner::Pool)),
    | When::NotPullRequest => !matches!(run.event, Event::PullRequest),
    | When::ReadySameRepository => ready_same_repository(run),
    | When::Otherwise => true,
  }
}
