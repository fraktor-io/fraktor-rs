// SPDX-License-Identifier: Apache-2.0
#![no_std]
pub mod cadence;
pub mod cargo_make;
pub mod cargo_mutants;
pub mod check_needs;
pub mod contract;
pub mod first_party_sync;
pub mod heavy;
pub mod itf_cache_fetch;
pub mod itf_cache_publish;
mod mbt_gate;
pub mod publisher_queue;
pub mod release_tags;
mod routing;
pub mod short_checks;
pub mod syn_scan;
mod xtask_tests;
pub use contract::{
  Layout, CARGO_MUTANTS_FILE, CARGO_MUTANTS_WORKFLOW, CHECK, CI_ONLY, CI_RUN_NAME, DOCS_CHECK, EVENTS, GATE,
  HEAVY_SCHEDULE, IGNORED_TESTS, ISSUE_READERS, LEAN_PROOFS, LEAN_PROOFS_TIMEOUT_MINUTES, LEAN_SCHEDULE, LINTS, LINTS_BUILD, LOCAL,
  LOCAL_SELECTED, MAIN_PUSH_CANCEL, MAIN_PUSH_GROUPS, PLATFORM_SCHEDULE, QUINT_VERIFY_HOURLY_IF, ROUTED, SELECT,
  SELECTED, SELECT_TOOLS, SINGLE, SMOKE_JOBS, SMOKE_RUNNER, SONAR, TESTS,
};
pub use short_checks::{
  short_checks_complete, short_checks_job_runs, ShortCheckOutcomes, ShortCheckSelection, ShortChecksVerdict,
  StepOutcome,
};
pub use mbt_gate::{runs_both_modes, GateCall, Interpreter, Layers};
pub use routing::{
  holds, route, rules, takes_self_hosted, DispatchRunner, Draft, Event, Hourly, Job, Origin, Os, Phase, Run, Runner,
  When,
};
pub use xtask_tests::{counts_manifest, xtask_test_run, ManifestPlace, XtaskTestRun, XtaskTestTarget};

/// One action and one event valuation, checked universally by the workflow reader.
pub struct Policy {
  pub layout: bool,
  pub gate: bool,
  pub routing: bool,
  pub cache_write: bool,
  pub push: bool,
  pub main: bool,
  pub external: bool,
  pub revision_length: usize,
  pub lower_hex: bool,
  pub cancelled: bool,
  pub tests: bool,
  pub lints: bool,
}

/// Reject incomplete or cancelled dependencies even if both producers report success.
pub fn accepts_workflow(p: &Policy) -> bool {
  p.layout
    && p.gate
    && p.routing
    && (!p.cache_write || (p.push && p.main))
    && (!p.external || (p.revision_length == 40 && p.lower_hex))
    && !p.cancelled
    && p.tests
    && p.lints
}

/// The event part of the `save-if` of a job that runs in every hourly run of ci.yml on main.
const HOURLY_CACHE_EVENT: &str = "(github.event_name == 'schedule' || github.event_name == 'workflow_dispatch' && \
                                  inputs.hourly && github.triggering_actor == 'github-actions[bot]')";

/// Accept only repository-local actions or external actions pinned to a commit.
pub fn action_allowed(policy: &Policy, uses: &str, save: Option<&str>) -> bool {
  let (name, revision) = uses.split_once('@').unwrap_or((uses, ""));
  let cache = name.eq_ignore_ascii_case("Swatinem/rust-cache") && save != Some("false");
  let guard =
    save.and_then(|s| s.strip_prefix("${{ ")).and_then(|s| s.strip_suffix(" }}")).and_then(|s| s.rsplit_once(" && "));
  let (event, reference) = guard.unwrap_or_default();
  accepts_workflow(&Policy {
    external: !name.starts_with("./"),
    revision_length: revision.len(),
    lower_hex: revision.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')),
    cache_write: cache || policy.cache_write,
    // A cache is written only by a run on main: main-smoke.yml on push, ci.yml on its hourly
    // schedule and the hourly run that GitHub Actions dispatches in its place (#1217, #1349).
    push: if cache {
      event == "github.event_name == 'push'"
        || event == "github.event_name == 'schedule'"
        || event == HOURLY_CACHE_EVENT
    } else {
      policy.push
    },
    main: if cache { reference == "github.ref == 'refs/heads/main'" } else { policy.main },
    ..*policy
  })
}

/// main's required status checks are pinned when CI Success is the only one and GitHub reports it
/// pinned to the App that publishes it. No pin (any source), another App and -1 (any App) fail.
pub fn pinned(only_ci_success: bool, app_id: Option<i64>) -> bool {
  match app_id {
    | Some(id) => only_ci_success && id == contract::CI_SUCCESS_APP_ID,
    | None => false,
  }
}

/// Run the checker on Python gate inputs or a changed or unreadable local tooling diff.
pub fn should_run_workflows(python_selected: bool, docs_only: bool, xtask_changed: bool, diff_readable: bool) -> bool {
  python_selected || (!docs_only && (xtask_changed || !diff_readable))
}

/// The concurrency block of one workflow that runs on a push to main, as check-workflows read it.
pub struct MainPushConcurrency {
  pub block:           bool,
  pub group_names_sha: bool,
  pub cancel_reviewed: bool,
  pub group_reviewed:  bool,
}

/// Why a push run on main could end as `cancelled` (#1217).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MainPushFault {
  /// No block: nothing pins how the run is grouped.
  NoConcurrency,
  /// GitHub keeps one pending run per group, so a group shared by several commits replaces the
  /// older pending run.
  GroupWithoutSha,
  /// `cancel-in-progress` is not a value that is false on a push.
  CancelsMainPush,
  /// The group names `github.sha` but is not the reviewed one in `MAIN_PUSH_GROUPS`.
  GroupChanged,
}

/// Accept a main push concurrency block only when it is present, names the commit, cannot cancel
/// the run and is the reviewed group; otherwise name the first fault.
pub fn main_push_fault(c: &MainPushConcurrency) -> Option<MainPushFault> {
  if !c.block {
    Some(MainPushFault::NoConcurrency)
  } else if !c.group_names_sha {
    Some(MainPushFault::GroupWithoutSha)
  } else if !c.cancel_reviewed {
    Some(MainPushFault::CancelsMainPush)
  } else if !c.group_reviewed {
    Some(MainPushFault::GroupChanged)
  } else {
    None
  }
}

/// How main is checked, as check-workflows read ci.yml and main-smoke.yml (#1217).
pub struct MainCadence {
  pub heavy_on_push: bool,
  pub heavy_hourly:  bool,
  pub smoke_shape:   bool,
}

/// Why the split between the hourly heavy checks and the push smoke test broke (#1217).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MainCadenceFault {
  /// ci.yml starts on a push to main again, so each merge runs every heavy job.
  HeavyOnPush,
  /// ci.yml lacks the hourly schedule, so main gets no heavy check.
  NoHourlySchedule,
  /// main-smoke.yml runs more than the build and the fast gates on the fraktor-pr pool, or not only
  /// on a push to main.
  SmokeGrown,
}

/// Accept only heavy checks off push and on the hourly schedule, and a smoke test of the build and
/// the fast gates; otherwise name the first fault.
pub fn main_cadence_fault(c: &MainCadence) -> Option<MainCadenceFault> {
  if c.heavy_on_push {
    Some(MainCadenceFault::HeavyOnPush)
  } else if !c.heavy_hourly {
    Some(MainCadenceFault::NoHourlySchedule)
  } else if !c.smoke_shape {
    Some(MainCadenceFault::SmokeGrown)
  } else {
    None
  }
}

/// Where a full Lean run can be displaced or run in parallel with another full proof (#1558).
pub enum LeanQueueFault {
  /// A run can be cancelled before it reaches the proof queue.
  Workflow,
  /// Full proofs no longer share one group.
  ProofGroup,
  /// The proof group can cancel a running or waiting proof.
  Pending,
}

/// Check admission to the workflow before the serial queue for full proofs.
pub fn lean_queue_fault(isolated: bool, serial: bool, queued: bool) -> Option<LeanQueueFault> {
  if !isolated {
    Some(LeanQueueFault::Workflow)
  } else if !serial {
    Some(LeanQueueFault::ProofGroup)
  } else if !queued {
    Some(LeanQueueFault::Pending)
  } else {
    None
  }
}

/// Where `BaseSyn`'s base-commit selection can drift on `schedule` or weaken other events.
pub enum BaseSynFault {
  /// Scheduled runs do not pin `BASE_SHA` to `github.sha`, so a later push to `main` skews the
  /// base.
  ScheduleUnpinned,
  /// Non-schedule events no longer keep their reviewed `BASE_SHA` precedence.
  OtherEventsChanged,
}

/// Check that `BaseSyn` pins `BASE_SHA` to `github.sha` only on `schedule` while preserving
/// every other event's base-selection precedence.
pub fn base_syn_fault(schedule_pinned: bool, other_events_preserved: bool) -> Option<BaseSynFault> {
  if !schedule_pinned {
    Some(BaseSynFault::ScheduleUnpinned)
  } else if !other_events_preserved {
    Some(BaseSynFault::OtherEventsChanged)
  } else {
    None
  }
}

/// The first job whose own mapping contains `continue-on-error`. The flag records key presence.
pub fn job_with_continue_on_error<JobId>(jobs: &[(JobId, bool)]) -> Option<&JobId> {
  let mut index = 0;
  while index < jobs.len() {
    let (name, has_key) = &jobs[index];
    if *has_key {
      return Some(name);
    }
    index += 1;
  }
  None
}

mod clippy_docs;
pub use clippy_docs::{doc_advisory, DocAdvisory};

mod runner_allowlist;
pub use runner_allowlist::{
  classify_runner_label, evaluate_matrix_labels, fold_matrix_label, is_github_hosted_allowed, is_hosted_runner_label,
  runner_allowlist_verdict, HostedRunnerLabel, JobRunnerShape, RunnerAllowlistVerdict,
};

pub mod check_tests_setup;
pub mod registry_cache;
