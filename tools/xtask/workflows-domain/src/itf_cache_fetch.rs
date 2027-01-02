// SPDX-License-Identifier: Apache-2.0
//! How CI brings the ITF traces into a checkout (#4112): what `.github/actions/itf-cache-fetch` may
//! do with the address and the keys of the bucket, which jobs of `ci.yml` call it before they read a
//! trace, and which secrets reach them. `check-workflows` reads the YAML into these facts. Proved in
//! `tools/lean/tooling/WorkflowsPolicy/ItfCacheFetch.lean`.

/// A job of `ci.yml` whose tests read traces.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TraceJob {
  CheckTestsWorkspace,
  MergeGroupTests,
  ItfMbt,
  KernelNoStd,
}

impl TraceJob {
  /// Every job that has to fetch.
  pub const ALL: [Self; 4] = [Self::CheckTestsWorkspace, Self::MergeGroupTests, Self::ItfMbt, Self::KernelNoStd];

  /// The id of the job in the workflow.
  pub const fn id(self) -> &'static str {
    match self {
      | Self::CheckTestsWorkspace => "check-tests-workspace",
      | Self::MergeGroupTests => "merge-group-tests",
      | Self::ItfMbt => "itf-mbt",
      | Self::KernelNoStd => "kernel-no-std",
    }
  }

  /// A part of the command with which the job first reads traces.
  pub const fn reading_command(self) -> &'static str {
    match self {
      | Self::CheckTestsWorkspace => " -- check-run --workspace-shard ",
      | Self::MergeGroupTests => " -- check-run --merge-group-shard ",
      | Self::ItfMbt => " -- replay-pool --shard ",
      | Self::KernelNoStd => "cargo test --locked --manifest-path tools/kernel-source-tests/Cargo.toml --lib ",
    }
  }
}

/// The command of a step of the action.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FetchCommand {
  /// Builds `xtask`, which runs the build scripts of its dependencies.
  Build,
  /// Masks the address.
  Mask,
  /// Exactly `xtask itf-cache fetch`, which asks the bucket and then the public mirror.
  Fetch,
  Other,
}

/// What a step of the action reads besides its command.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InputUse {
  pub endpoint:   bool,
  pub key_id:     bool,
  pub secret_key: bool,
  /// Any other input, secret, token, or variable.
  pub other:      bool,
}

/// What the masking step hides. The logs are public, and GitHub masks only the secret as a whole.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MaskForms {
  pub url:        bool,
  pub authority:  bool,
  pub host:       bool,
  /// The same three in lower case, as `curl` prints them.
  pub lower_case: bool,
}

/// One step of the action.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FetchStep {
  pub command:           FetchCommand,
  pub reads:             InputUse,
  pub masks:             MaskForms,
  /// It has a condition, so that a run without secrets could skip it.
  pub conditional:       bool,
  pub writes_github_env: bool,
  pub ignores_failure:   bool,
  /// It has a key that no rule covers.
  pub unknown_key:       bool,
}

/// The whole action.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FetchAction<'a> {
  /// Its inputs are the address and the two read-only keys, each of them empty by default.
  pub reviewed_inputs: bool,
  pub steps:           &'a [FetchStep],
}

/// The first rule that the action breaks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FetchActionFault {
  /// An input is missing, new, or not optional, and a fork has no value for it.
  Inputs,
  /// A step reads more than it needs, or reads a key or the address before the address is masked.
  Credentials,
  /// A form of the address stays visible.
  Mask,
  /// A step is missing, new, or out of order, or depends on a condition.
  Steps,
  UnsafeStep,
}

/// A step of a job, as far as the traces are concerned.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TraceStep {
  /// The action with its three read-only secrets and nothing else.
  Fetch,
  /// The action in any other form.
  ChangedFetch,
  /// The command of [`TraceJob::reading_command`].
  Read,
  /// Another test command, which may read traces as well.
  Test,
  Other,
}

/// The first rule that a job with trace tests breaks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TraceJobFault {
  ChangedFetch,
  /// It reads a trace before the fetch, or never fetches.
  ReadBeforeFetch,
  /// No step reads a trace, so its command has changed and the order says nothing.
  NoRead,
}

/// What `ci.yml` and its caller say about the bucket outside the jobs of [`TraceJob`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FetchWiring {
  /// A write key of the bucket is named in either workflow.
  pub names_write_key:  bool,
  /// A job other than those of [`TraceJob`] calls the action or reads a secret of the bucket.
  pub other_user:       bool,
  /// `workflow_call` declares the three read-only secrets and requires none of them.
  pub optional_secrets: bool,
  /// The caller passes the three read-only secrets by their own names.
  pub passed_secrets:   bool,
}

/// The first rule that the two workflows break.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FetchWiringFault {
  WriteKey,
  OtherUser,
  OptionalSecrets,
  PassedSecrets,
}

fn masks_every_form(masks: MaskForms) -> bool {
  masks.url && masks.authority && masks.host && masks.lower_case
}

fn reads_no_credential(reads: InputUse) -> bool {
  !reads.endpoint && !reads.key_id && !reads.secret_key && !reads.other
}

/// A step reads what its command needs: the build nothing, the mask the address, the fetch all
/// three.
fn reads_only_its_inputs(step: FetchStep) -> bool {
  let reads = step.reads;
  match step.command {
    | FetchCommand::Build | FetchCommand::Other => reads_no_credential(reads),
    | FetchCommand::Mask => reads.endpoint && !reads.key_id && !reads.secret_key && !reads.other,
    | FetchCommand::Fetch => reads.endpoint && reads.key_id && reads.secret_key && !reads.other,
  }
}

/// Every step reads only its inputs, and the first one that reads any masks the address.
fn credentials_are_masked(steps: &[FetchStep]) -> bool {
  let mut masked = false;
  let mut index = 0;
  while index < steps.len() {
    let step = steps[index];
    if !reads_only_its_inputs(step) {
      return false;
    }
    if matches!(step.command, FetchCommand::Mask) {
      masked = true;
    } else if !masked && !reads_no_credential(step.reads) {
      return false;
    }
    index += 1;
  }
  true
}

fn masks_are_complete(steps: &[FetchStep]) -> bool {
  let mut index = 0;
  while index < steps.len() {
    if matches!(steps[index].command, FetchCommand::Mask) && !masks_every_form(steps[index].masks) {
      return false;
    }
    index += 1;
  }
  true
}

/// Build, mask, fetch, each of them in every run.
fn reviewed_steps(steps: &[FetchStep]) -> bool {
  steps.len() == 3
    && matches!(steps[0].command, FetchCommand::Build)
    && matches!(steps[1].command, FetchCommand::Mask)
    && matches!(steps[2].command, FetchCommand::Fetch)
    && !steps[0].conditional
    && !steps[1].conditional
    && !steps[2].conditional
}

fn has_unsafe_step(steps: &[FetchStep]) -> bool {
  let mut index = 0;
  while index < steps.len() {
    if steps[index].writes_github_env || steps[index].ignores_failure || steps[index].unknown_key {
      return true;
    }
    index += 1;
  }
  false
}

/// The first rule that the action breaks, in the order of [`FetchActionFault`].
pub fn fetch_action_fault(action: FetchAction<'_>) -> Option<FetchActionFault> {
  if !action.reviewed_inputs {
    Some(FetchActionFault::Inputs)
  } else if !credentials_are_masked(action.steps) {
    Some(FetchActionFault::Credentials)
  } else if !masks_are_complete(action.steps) {
    Some(FetchActionFault::Mask)
  } else if !reviewed_steps(action.steps) {
    Some(FetchActionFault::Steps)
  } else if has_unsafe_step(action.steps) {
    Some(FetchActionFault::UnsafeStep)
  } else {
    None
  }
}

fn has_changed_fetch(steps: &[TraceStep]) -> bool {
  let mut index = 0;
  while index < steps.len() {
    if matches!(steps[index], TraceStep::ChangedFetch) {
      return true;
    }
    index += 1;
  }
  false
}

fn runs_tests(step: TraceStep) -> bool {
  matches!(step, TraceStep::Read | TraceStep::Test)
}

/// No test command comes before the first fetch.
fn fetches_before_tests(steps: &[TraceStep]) -> bool {
  let mut fetched = false;
  let mut index = 0;
  while index < steps.len() {
    let step = steps[index];
    if runs_tests(step) && !fetched {
      return false;
    }
    if matches!(step, TraceStep::Fetch) {
      fetched = true;
    }
    index += 1;
  }
  true
}

fn has_read(steps: &[TraceStep]) -> bool {
  let mut index = 0;
  while index < steps.len() {
    if matches!(steps[index], TraceStep::Read) {
      return true;
    }
    index += 1;
  }
  false
}

/// The first rule that a job of [`TraceJob`] breaks, in the order of [`TraceJobFault`].
pub fn trace_job_fault(steps: &[TraceStep]) -> Option<TraceJobFault> {
  if has_changed_fetch(steps) {
    Some(TraceJobFault::ChangedFetch)
  } else if !fetches_before_tests(steps) {
    Some(TraceJobFault::ReadBeforeFetch)
  } else if !has_read(steps) {
    Some(TraceJobFault::NoRead)
  } else {
    None
  }
}

/// The first rule that `ci.yml` and its caller break, in the order of [`FetchWiringFault`].
pub fn fetch_wiring_fault(wiring: FetchWiring) -> Option<FetchWiringFault> {
  if wiring.names_write_key {
    Some(FetchWiringFault::WriteKey)
  } else if wiring.other_user {
    Some(FetchWiringFault::OtherUser)
  } else if !wiring.optional_secrets {
    Some(FetchWiringFault::OptionalSecrets)
  } else if !wiring.passed_secrets {
    Some(FetchWiringFault::PassedSecrets)
  } else {
    None
  }
}
