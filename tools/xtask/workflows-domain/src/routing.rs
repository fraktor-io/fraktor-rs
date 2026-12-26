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

/// Whether a manual run is the hourly heavy run that GitHub Actions dispatches on main (#1349).
/// `Trusted` holds only when `inputs.hourly` is true, the ref is main and GitHub Actions itself
/// dispatched the run, so a person's dispatch or one from a branch never routes like the schedule.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Hourly {
  Absent,
  Trusted,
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
  pub hourly:   Hourly,
}

/// The routing kind of a job.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Job {
  /// Plans the other jobs of its workflow: `pr-ci-jobs` and each workflow's `changes`.
  Entry,
  /// Jobs that only aggregate other jobs' results: the Quint and Lean gates, `check` and the Quint
  /// time margins.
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
  /// Light work on the path of every pull request and merge group: `pr-ci-jobs` and the Fraktor CI
  /// Gate (#3094). Its runners have 4 GiB of memory, so no heavy build belongs here.
  Light,
  /// Light work that leaves GitHub's runners only in a merge group: the Docs CI jobs (#3094).
  LightQueue,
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
  LightPool,
}

/// A condition of one routing rule.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum When {
  MacosRow,
  MergeGroup,
  /// The schedule, or the trusted hourly dispatch that stands in for it (#1349).
  Hourly,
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

fn hourly(run: Run) -> bool {
  match (run.event, run.hourly) {
    | (Event::Schedule, _) | (Event::Dispatch, Hourly::Trusted) => true,
    | _ => false,
  }
}

/// `$then` for a pull request from this repository that is Ready, `$otherwise` for any other run.
macro_rules! when_ready_same_repository {
  ($run:expr, $then:expr, $otherwise:expr) => {
    match $run.event {
      | Event::PullRequest => match $run.draft {
        | Draft::Ready => match $run.origin {
          | Origin::SameRepository => $then,
          | Origin::Fork => $otherwise,
        },
        | Draft::Draft => $otherwise,
      },
      | _ => $otherwise,
    }
  };
}

/// The runner `job` asks for in `run`. It is one `match` in tail position with no call and no
/// `let`, so the Aeneas extraction has no monadic bind and the Lean proofs reduce it with `rfl`
/// (#1346).
pub fn route(run: Run, job: Job) -> Runner {
  match job {
    // These jobs stay on GitHub's runners, so they never queue behind heavy jobs on a busy pool.
    | Job::Entry | Job::Gate => Runner::UbuntuLatest,
    // The heavy checks also run on main once an hour on the PR pool (#1217), started by the schedule
    // or by the trusted hourly dispatch (#1349).
    | Job::FastGates | Job::Heavy => match run.event {
      | Event::MergeGroup => Runner::QueuePool,
      | Event::Schedule => Runner::PrPool,
      | Event::Dispatch => match run.hourly {
        | Hourly::Trusted => Runner::PrPool,
        | Hourly::Absent => Runner::UbuntuLatest,
      },
      | _ => when_ready_same_repository!(run, Runner::PrPool, Runner::UbuntuLatest),
    },
    | Job::Quint => match run.event {
      | Event::MergeGroup => Runner::QueuePool,
      | Event::Schedule => Runner::PrPool,
      | Event::Dispatch => match run.hourly {
        | Hourly::Trusted => Runner::PrPool,
        | Hourly::Absent => match run.dispatch {
          | DispatchRunner::Pool => Runner::SharedPool,
          | DispatchRunner::Hosted => Runner::UbuntuLatest,
        },
      },
      | _ => when_ready_same_repository!(run, Runner::PrPool, Runner::UbuntuLatest),
    },
    | Job::HostLink => match run.os {
      | Os::Macos => Runner::MatrixOs,
      | Os::Linux => match run.event {
        | Event::MergeGroup => Runner::QueuePool,
        | Event::Schedule => Runner::PrPool,
        | Event::Dispatch => match run.hourly {
          | Hourly::Trusted => Runner::PrPool,
          | Hourly::Absent => Runner::UbuntuLatest,
        },
        | _ => when_ready_same_repository!(run, Runner::PrPool, Runner::UbuntuLatest),
      },
    },
    | Job::QuintFull => match run.event {
      | Event::MergeGroup => Runner::QueuePool,
      | Event::PullRequest => when_ready_same_repository!(run, Runner::PrPool, Runner::UbuntuLatest),
      | _ => Runner::SharedPool,
    },
    | Job::LeanProofs => match run.event {
      | Event::MergeGroup => Runner::QueuePool,
      | Event::PullRequest => when_ready_same_repository!(run, Runner::LeanPool, Runner::Ubuntu2404),
      | _ => Runner::LeanPool,
    },
    // No heavy job takes the light pool, so these jobs never queue behind one either (#3094).
    | Job::Light => match run.event {
      | Event::MergeGroup => Runner::LightPool,
      | _ => when_ready_same_repository!(run, Runner::LightPool, Runner::UbuntuLatest),
    },
    | Job::LightQueue => match run.event {
      | Event::MergeGroup => Runner::LightPool,
      | _ => Runner::UbuntuLatest,
    },
  }
}

/// Whether `job` takes a self-hosted runner in `run`.
pub fn takes_self_hosted(run: Run, job: Job) -> bool {
  match route(run, job) {
    | Runner::UbuntuLatest | Runner::Ubuntu2404 | Runner::MatrixOs => false,
    | Runner::PrPool | Runner::QueuePool | Runner::SharedPool | Runner::LeanPool | Runner::LightPool => true,
  }
}

/// `route` as first-match rules, the form `check-workflows` renders into `runs-on`.
pub fn rules(job: Job) -> &'static [(When, Runner)] {
  match job {
    | Job::Entry | Job::Gate => &[(When::Otherwise, Runner::UbuntuLatest)],
    | Job::FastGates | Job::Heavy => &[
      (When::MergeGroup, Runner::QueuePool),
      (When::Hourly, Runner::PrPool),
      (When::ReadySameRepository, Runner::PrPool),
      (When::Otherwise, Runner::UbuntuLatest),
    ],
    | Job::Quint => &[
      (When::MergeGroup, Runner::QueuePool),
      (When::Hourly, Runner::PrPool),
      (When::PoolDispatch, Runner::SharedPool),
      (When::ReadySameRepository, Runner::PrPool),
      (When::Otherwise, Runner::UbuntuLatest),
    ],
    | Job::HostLink => &[
      (When::MacosRow, Runner::MatrixOs),
      (When::MergeGroup, Runner::QueuePool),
      (When::Hourly, Runner::PrPool),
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
      (When::MergeGroup, Runner::QueuePool),
      (When::NotPullRequest, Runner::LeanPool),
      (When::ReadySameRepository, Runner::LeanPool),
      (When::Otherwise, Runner::Ubuntu2404),
    ],
    | Job::Light => &[
      (When::MergeGroup, Runner::LightPool),
      (When::ReadySameRepository, Runner::LightPool),
      (When::Otherwise, Runner::UbuntuLatest),
    ],
    | Job::LightQueue => &[(When::MergeGroup, Runner::LightPool), (When::Otherwise, Runner::UbuntuLatest)],
  }
}

/// Whether `when` holds in `run`.
pub fn holds(when: When, run: Run) -> bool {
  match when {
    | When::MacosRow => matches!(run.os, Os::Macos),
    | When::MergeGroup => matches!(run.event, Event::MergeGroup),
    | When::Hourly => hourly(run),
    | When::PoolDispatch => matches!((run.event, run.dispatch), (Event::Dispatch, DispatchRunner::Pool)),
    | When::NotPullRequest => !matches!(run.event, Event::PullRequest),
    | When::ReadySameRepository => ready_same_repository(run),
    | When::Otherwise => true,
  }
}
