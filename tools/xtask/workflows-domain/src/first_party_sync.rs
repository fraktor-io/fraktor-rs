// SPDX-License-Identifier: Apache-2.0
//! How a release of a first-party crate reaches this workspace.
//!
//! `xtask sync-first-party-crates` reads the request, the files, the branch, and the pull requests
//! into the facts of [`request_fault`], [`classify_branch`], and [`next_step`]. `check-workflows`
//! reads `sync-first-party-crates.yml` into the facts of [`sync_workflow_fault`]. Proved in
//! `tools/lean/tooling/WorkflowsPolicy/FirstPartySync.lean`.

/// A repository whose releases this workspace follows.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Source {
  /// `owner/name` on GitHub.
  pub repository: &'static str,
  /// The name of its crates in the title of a pull request.
  pub family:     &'static str,
  /// Every crate that it may ask to update.
  pub crates:     &'static [&'static str],
}

/// The only repositories that are followed.
pub const SOURCES: [Source; 1] = [Source {
  repository: "fraktor-io/config-rs",
  family:     "fraktor-config",
  crates:     &[
    "fraktor-config-domain",
    "fraktor-config-port",
    "fraktor-config-kernel",
    "fraktor-config-adaptor-std",
    "fraktor-config",
  ],
}];

/// What a request says, as far as its acceptance depends on it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RequestFacts {
  pub known_source:    bool,
  /// The version is SemVer without build metadata.
  pub valid_version:   bool,
  pub names_a_crate:   bool,
  /// It names a crate that its repository does not own.
  pub names_a_foreign: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RequestFault {
  Source,
  Version,
  NoCrate,
  ForeignCrate,
}

/// The first reason to refuse a request.
pub fn request_fault(request: RequestFacts) -> Option<RequestFault> {
  if !request.known_source {
    Some(RequestFault::Source)
  } else if !request.valid_version {
    Some(RequestFault::Version)
  } else if !request.names_a_crate {
    Some(RequestFault::NoCrate)
  } else if request.names_a_foreign {
    Some(RequestFault::ForeignCrate)
  } else {
    None
  }
}

/// What the branch on GitHub and its newest commit have. A push replaces the branch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BranchFacts {
  /// Every requested crate has the requested version or a newer one.
  pub carries_request:          bool,
  /// The command is the author.
  pub own_author:               bool,
  /// The command is the committer. Git names another one after an amend or a rebase.
  pub own_committer:            bool,
  /// The subject is the one that the command writes.
  pub own_subject:              bool,
  pub parents:                  usize,
  /// The commit changes only files that the command changes, too.
  pub only_managed_files:       bool,
  /// No first-party crate has a higher version than after a push.
  pub preserves_existing_bumps: bool,
}

/// The branch on GitHub that belongs to a source and a version.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SyncBranch {
  Absent,
  /// It has the requested versions, perhaps with further commits of a reviewer.
  Synced,
  /// It lacks a requested version, and a push drops nothing.
  Behind,
  /// It lacks a requested version, and a push would drop a commit that somebody else made or the
  /// version of a crate that this request does not name.
  BehindWithWork,
}

/// What a push would do to the branch. `None` stands for no branch.
pub fn classify_branch(branch: Option<BranchFacts>) -> SyncBranch {
  let Some(facts) = branch else { return SyncBranch::Absent };
  if facts.carries_request {
    return SyncBranch::Synced;
  }
  let is_own_commit =
    facts.own_author && facts.own_committer && facts.own_subject && facts.parents == 1 && facts.only_managed_files;
  if is_own_commit && facts.preserves_existing_bumps {
    SyncBranch::Behind
  } else {
    SyncBranch::BehindWithWork
  }
}

/// What is left to do for a request.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NextStep {
  Nothing,
  OpenPullRequest,
  PushBranch,
  PushAndOpen,
  /// Fail and leave the branch as it is. Every push would drop work.
  Refuse,
}

/// What is left to do, when `main` lacks the requested versions (`needed`) or has them already. A
/// push replaces the branch. So one that has the versions or work that a push would drop is never
/// pushed.
pub fn next_step(needed: bool, branch: SyncBranch, is_open: bool) -> NextStep {
  if !needed {
    return NextStep::Nothing;
  }
  match (branch, is_open) {
    | (SyncBranch::Synced, true) => NextStep::Nothing,
    | (SyncBranch::Synced, false) => NextStep::OpenPullRequest,
    | (SyncBranch::BehindWithWork, _) => NextStep::Refuse,
    | (SyncBranch::Absent | SyncBranch::Behind, true) => NextStep::PushBranch,
    | (SyncBranch::Absent | SyncBranch::Behind, false) => NextStep::PushAndOpen,
  }
}

/// What the workflow says outside its steps.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SyncFrame {
  /// It starts on the reviewed event and by hand, and on nothing else.
  pub reviewed_triggers: bool,
  /// Its own permissions are `{}`.
  pub no_permissions:    bool,
  /// The runs of one source wait for each other, and none is cancelled.
  pub reviewed_group:    bool,
  /// It has one job, and that one has the reviewed name.
  pub only_job:          bool,
  /// The job runs only for `main` of this repository.
  pub guarded:           bool,
  /// The job runs on `ubuntu-latest`.
  pub hosted:            bool,
  /// The job may read the contents of the repository and nothing else.
  pub reads_contents:    bool,
  /// The workflow or the job has a key that no rule covers.
  pub unknown_key:       bool,
}

/// What a step is for. Each one but `Other` has its reviewed command or action.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StepRole {
  CheckConfiguration,
  /// The checkout of `main` that keeps no credential.
  Checkout,
  InstallRust,
  BuildXtask,
  /// It validates the request and updates the files.
  Prepare,
  /// It creates the App token with the two reviewed permissions for this repository alone.
  MintToken,
  /// It pushes the branch and opens the pull request.
  Propose,
  Other,
}

/// What one step reads and how it runs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SyncStep {
  pub role:               StepRole,
  /// It reads the payload or an input.
  pub reads_request:      bool,
  pub reads_secret:       bool,
  /// It reads the App token.
  pub reads_token:        bool,
  /// An expression stands in its script.
  pub expands_in_script:  bool,
  pub ignores_failure:    bool,
  /// It runs under its reviewed condition.
  pub reviewed_condition: bool,
}

/// The first rule that the workflow breaks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SyncFault {
  /// The triggers, the permissions, the concurrency group, or a key that no rule covers.
  Workflow,
  /// The name, guard, runner, or permissions of the job.
  Job,
  ExpansionInScript,
  RequestOutsideItsSteps,
  SecretOutsideMint,
  TokenOutsidePropose,
  IgnoredFailure,
  Condition,
  /// A step is missing, added, changed, or at another place.
  Steps,
}

/// The number of steps.
pub const STEPS: usize = 7;

/// Whether the step at `index` has this role.
fn stands_at(role: StepRole, index: usize) -> bool {
  match role {
    | StepRole::CheckConfiguration => index == 0,
    | StepRole::Checkout => index == 1,
    | StepRole::InstallRust => index == 2,
    | StepRole::BuildXtask => index == 3,
    | StepRole::Prepare => index == 4,
    | StepRole::MintToken => index == 5,
    | StepRole::Propose => index == 6,
    | StepRole::Other => false,
  }
}

fn may_read_request(role: StepRole) -> bool {
  matches!(role, StepRole::Prepare | StepRole::Propose)
}

fn may_read_secret(role: StepRole) -> bool {
  matches!(role, StepRole::MintToken)
}

fn may_read_token(role: StepRole) -> bool {
  matches!(role, StepRole::Propose)
}

fn step_fault(step: SyncStep, index: usize) -> Option<SyncFault> {
  if step.expands_in_script {
    Some(SyncFault::ExpansionInScript)
  } else if step.reads_request && !may_read_request(step.role) {
    Some(SyncFault::RequestOutsideItsSteps)
  } else if step.reads_secret && !may_read_secret(step.role) {
    Some(SyncFault::SecretOutsideMint)
  } else if step.reads_token && !may_read_token(step.role) {
    Some(SyncFault::TokenOutsidePropose)
  } else if step.ignores_failure {
    Some(SyncFault::IgnoredFailure)
  } else if !step.reviewed_condition {
    Some(SyncFault::Condition)
  } else if !stands_at(step.role, index) {
    Some(SyncFault::Steps)
  } else {
    None
  }
}

fn steps_fault(steps: &[SyncStep]) -> Option<SyncFault> {
  let mut index = 0;
  while index < steps.len() {
    let fault = step_fault(steps[index], index);
    if fault.is_some() {
      return fault;
    }
    index += 1;
  }
  if steps.len() == STEPS {
    None
  } else {
    Some(SyncFault::Steps)
  }
}

/// The first rule that `sync-first-party-crates.yml` breaks.
pub fn sync_workflow_fault(frame: SyncFrame, steps: &[SyncStep]) -> Option<SyncFault> {
  if !frame.reviewed_triggers || !frame.no_permissions || !frame.reviewed_group || frame.unknown_key {
    Some(SyncFault::Workflow)
  } else if !frame.only_job || !frame.guarded || !frame.hosted || !frame.reads_contents {
    Some(SyncFault::Job)
  } else {
    steps_fault(steps)
  }
}
