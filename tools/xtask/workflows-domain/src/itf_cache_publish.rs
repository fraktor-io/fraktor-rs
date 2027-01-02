// SPDX-License-Identifier: Apache-2.0
//! Which job of `itf-cache-publish.yml` may hold which secret and which write permission, and what
//! each of them runs (#4112). No job has both a write key of the bucket and `contents: write`, and
//! the job with that permission runs no code of the repository. The job with the write keys runs
//! its reviewed steps alone, so neither npm nor Quint comes near them (#4205). `check-workflows`
//! reads the YAML into these facts. Proved in
//! `tools/lean/tooling/WorkflowsPolicy/ItfCachePublish.lean`.

/// The newest snapshots that the cleanup of the mirror leaves.
pub const KEPT_SNAPSHOTS: u32 = 300;

/// A job with a reviewed contract.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PublishJob {
  PublishS3,
  Snapshot,
  PublishMirror,
  RoundTripS3,
  RoundTripMirror,
}

impl PublishJob {
  /// Every job of the workflow.
  pub const ALL: [Self; 5] =
    [Self::PublishS3, Self::Snapshot, Self::PublishMirror, Self::RoundTripS3, Self::RoundTripMirror];

  /// The name of the job in the workflow.
  pub const fn id(self) -> &'static str {
    match self {
      | Self::PublishS3 => "publish-s3",
      | Self::Snapshot => "snapshot",
      | Self::PublishMirror => "publish-mirror",
      | Self::RoundTripS3 => "round-trip-s3",
      | Self::RoundTripMirror => "round-trip-mirror",
    }
  }
}

/// What the workflow says outside its jobs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PublishWorkflow {
  /// It starts on the reviewed paths of `main` and by hand, and on nothing else.
  pub reviewed_triggers: bool,
  /// Its own permissions are `contents: read` alone.
  pub read_only:         bool,
  /// It has a top-level key that no rule covers.
  pub unknown_key:       bool,
  pub missing_job:       bool,
  /// It has a job without a contract.
  pub unknown_job:       bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PublishWorkflowFault {
  TopLevel,
  Jobs,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JobRunner {
  /// The light pool, which reaches the bucket.
  Light,
  /// `ubuntu-latest`
  Hosted,
  Other,
}

/// The whole `permissions` of a job.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TokenAccess {
  ReadContents,
  WriteContents,
  Other,
}

/// The value of a key that only one job may have.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OwnKey {
  Absent,
  Reviewed,
  Other,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JobNeeds {
  Nothing,
  Only(PublishJob),
  Other,
}

/// A job without its name, its time limit and its steps.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct JobFrame {
  /// It runs only on `main` of this repository.
  pub guarded:     bool,
  pub runner:      JobRunner,
  pub token:       TokenAccess,
  pub needs:       JobNeeds,
  /// The environment that holds the write keys and admits only `main`.
  pub environment: OwnKey,
  /// The group in which the runs of `publish-mirror` wait for each other.
  pub concurrency: OwnKey,
  /// The token and the tag for the steps of `publish-mirror`.
  pub env:         OwnKey,
  /// It has a key that no rule covers.
  pub unknown_key: bool,
}

/// The secrets that a job reads anywhere in its text.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SecretUse {
  pub endpoint:         bool,
  pub read_key_id:      bool,
  pub read_secret_key:  bool,
  pub write_key_id:     bool,
  pub write_secret_key: bool,
  pub other:            bool,
}

impl SecretUse {
  /// Collects the names of secrets.
  pub fn of<'a>(names: impl IntoIterator<Item = &'a str>) -> Self {
    let mut found = Self::default();
    for name in names {
      *match name {
        | "ITF_CACHE_S3_ENDPOINT" => &mut found.endpoint,
        | "ITF_CACHE_S3_ACCESS_KEY_ID" => &mut found.read_key_id,
        | "ITF_CACHE_S3_SECRET_ACCESS_KEY" => &mut found.read_secret_key,
        | "ITF_CACHE_S3_RW_ACCESS_KEY_ID" => &mut found.write_key_id,
        | "ITF_CACHE_S3_RW_SECRET_ACCESS_KEY" => &mut found.write_secret_key,
        | _ => &mut found.other,
      } = true;
    }
    found
  }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PublishAction {
  Checkout,
  /// `itf-cache-fetch` without a secret, so that it asks the public mirror alone (#4205).
  FetchFromMirror,
  UploadArtifact,
  DownloadArtifact,
  Other,
}

/// Classifies the `uses` of a step without its version. A call of `itf-cache-fetch` counts only
/// without an input, so the reader of the YAML compares it as a whole.
pub fn classify_action(name: &str) -> PublishAction {
  match name {
    | "actions/checkout" => PublishAction::Checkout,
    | "actions/upload-artifact" => PublishAction::UploadArtifact,
    | "actions/download-artifact" => PublishAction::DownloadArtifact,
    | _ => PublishAction::Other,
  }
}

/// One call of `xtask itf-cache`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CacheCommand {
  /// Takes the traces from the archive of the job `snapshot`, without a request to any source.
  UnpackSnapshot,
  PushSnapshot,
  WriteSnapshot,
  NegativeControl,
  FetchSnapshot,
  FetchBlobs,
  FetchMirror,
  Other,
}

/// Classifies what follows `xtask itf-cache` in a line.
pub fn classify_command(arguments: &str) -> CacheCommand {
  match arguments {
    | "fetch --offline --from-snapshot \"$SNAPSHOT\"" => CacheCommand::UnpackSnapshot,
    | "push --snapshot" => CacheCommand::PushSnapshot,
    | "push --snapshot-out \"$SNAPSHOT\"" => CacheCommand::WriteSnapshot,
    | "round-trip --mode negative-control --shard 1/1000" => CacheCommand::NegativeControl,
    | "round-trip --mode s3-snapshot" => CacheCommand::FetchSnapshot,
    | "round-trip --mode s3-blobs --shard 1/30" => CacheCommand::FetchBlobs,
    | "round-trip --mode mirror" => CacheCommand::FetchMirror,
    | _ => CacheCommand::Other,
  }
}

/// A step as a whole, without its name. Each one but `Other` is a step that the job with the write
/// keys needs, and its text is the reviewed one.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StepText {
  /// The sparse checkout of the manifests and of `xtask`.
  CheckoutTools,
  InstallRust,
  BuildXtask,
  /// The archive that the job `snapshot` handed over.
  DownloadSnapshot,
  UnpackSnapshot,
  MaskAddress,
  PushSnapshot,
  Other,
}

/// What one step does with secrets and failures.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PublishStep {
  pub holds_secret:      bool,
  /// It reads the address alone and masks its URL, its authority and its host.
  pub masks_address:     bool,
  /// Its command starts with `xtask itf-cache`, which was built before.
  pub runs_xtask:        bool,
  /// It can hand a value to every later step.
  pub writes_github_env: bool,
  pub ignores_failure:   bool,
  pub text:              StepText,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct JobFacts<'a> {
  pub frame:    JobFrame,
  pub secrets:  SecretUse,
  /// In order of the steps.
  pub actions:  &'a [PublishAction],
  /// In order of the steps.
  pub commands: &'a [CacheCommand],
  pub steps:    &'a [PublishStep],
}

/// The first rule that a job breaks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PublishJobFault {
  Frame,
  Secrets,
  Actions,
  Commands,
  /// A step gets a secret before the address is masked, or runs something else with it.
  MaskOrder,
  UnsafeStep,
  /// The job with the write keys has another step than the reviewed ones, or another order.
  Steps,
}

/// What one step of `publish-mirror` does with the release.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MirrorStep {
  pub replaces_asset:       bool,
  pub runs_repository_code: bool,
  pub creates_release:      bool,
  pub prerelease:           bool,
  pub uploads:              bool,
  /// It has the id to which the condition of the cleanup refers.
  pub reports_upload:       bool,
  pub cleans_up:            bool,
  /// It runs only when the other step uploaded something.
  pub waits_for_upload:     bool,
  /// How many snapshots its cleanup leaves, if it says so with a plain number.
  pub keeps:                Option<u32>,
}

/// The first rule that `publish-mirror` breaks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MirrorFault {
  /// It replaces an asset or runs code of the repository.
  ForbiddenCommand,
  Prerelease,
  /// It does not keep the newest snapshots, or deletes one without an upload before it.
  Generations,
}

#[derive(Clone, Copy)]
enum MirrorRole {
  CreatesRelease,
  Uploads,
  CleansUp,
}

/// The first rule that the workflow breaks outside its jobs.
pub fn publish_workflow_fault(workflow: PublishWorkflow) -> Option<PublishWorkflowFault> {
  if !workflow.reviewed_triggers || !workflow.read_only || workflow.unknown_key {
    Some(PublishWorkflowFault::TopLevel)
  } else if workflow.missing_job || workflow.unknown_job {
    Some(PublishWorkflowFault::Jobs)
  } else {
    None
  }
}

fn reviewed_runner(job: PublishJob, runner: JobRunner) -> bool {
  match job {
    | PublishJob::PublishS3 | PublishJob::RoundTripS3 => matches!(runner, JobRunner::Light),
    | PublishJob::Snapshot | PublishJob::PublishMirror | PublishJob::RoundTripMirror => {
      matches!(runner, JobRunner::Hosted)
    },
  }
}

fn reviewed_token(job: PublishJob, token: TokenAccess) -> bool {
  match job {
    | PublishJob::PublishMirror => matches!(token, TokenAccess::WriteContents),
    | PublishJob::PublishS3 | PublishJob::Snapshot | PublishJob::RoundTripS3 | PublishJob::RoundTripMirror => {
      matches!(token, TokenAccess::ReadContents)
    },
  }
}

fn reviewed_needs(job: PublishJob, needs: JobNeeds) -> bool {
  match job {
    | PublishJob::Snapshot => matches!(needs, JobNeeds::Nothing),
    | PublishJob::PublishS3 | PublishJob::PublishMirror => {
      matches!(needs, JobNeeds::Only(PublishJob::Snapshot))
    },
    | PublishJob::RoundTripS3 => matches!(needs, JobNeeds::Only(PublishJob::PublishS3)),
    | PublishJob::RoundTripMirror => matches!(needs, JobNeeds::Only(PublishJob::PublishMirror)),
  }
}

/// The owner of a key has the reviewed value, and no other job has the key.
fn reviewed_own_key(owns: bool, key: OwnKey) -> bool {
  match key {
    | OwnKey::Absent => !owns,
    | OwnKey::Reviewed => owns,
    | OwnKey::Other => false,
  }
}

fn reviewed_frame(job: PublishJob, frame: JobFrame) -> bool {
  let mirror = matches!(job, PublishJob::PublishMirror);
  frame.guarded
    && !frame.unknown_key
    && reviewed_runner(job, frame.runner)
    && reviewed_token(job, frame.token)
    && reviewed_needs(job, frame.needs)
    && reviewed_own_key(matches!(job, PublishJob::PublishS3), frame.environment)
    && reviewed_own_key(mirror, frame.concurrency)
    && reviewed_own_key(mirror, frame.env)
}

fn reviewed_secrets(job: PublishJob, secrets: SecretUse) -> bool {
  let writes = matches!(job, PublishJob::PublishS3);
  let reads = matches!(job, PublishJob::RoundTripS3);
  secrets.endpoint == (writes || reads)
    && secrets.read_key_id == reads
    && secrets.read_secret_key == reads
    && secrets.write_key_id == writes
    && secrets.write_secret_key == writes
    && !secrets.other
}

fn reviewed_actions(job: PublishJob, actions: &[PublishAction]) -> bool {
  match job {
    | PublishJob::RoundTripS3 | PublishJob::RoundTripMirror => {
      actions.len() == 1 && matches!(actions[0], PublishAction::Checkout)
    },
    | PublishJob::PublishS3 => {
      actions.len() == 2
        && matches!(actions[0], PublishAction::Checkout)
        && matches!(actions[1], PublishAction::DownloadArtifact)
    },
    | PublishJob::Snapshot => {
      actions.len() == 3
        && matches!(actions[0], PublishAction::Checkout)
        && matches!(actions[1], PublishAction::FetchFromMirror)
        && matches!(actions[2], PublishAction::UploadArtifact)
    },
    | PublishJob::PublishMirror => actions.len() == 1 && matches!(actions[0], PublishAction::DownloadArtifact),
  }
}

fn reviewed_commands(job: PublishJob, commands: &[CacheCommand]) -> bool {
  match job {
    | PublishJob::PublishS3 => {
      commands.len() == 2
        && matches!(commands[0], CacheCommand::UnpackSnapshot)
        && matches!(commands[1], CacheCommand::PushSnapshot)
    },
    | PublishJob::Snapshot => commands.len() == 1 && matches!(commands[0], CacheCommand::WriteSnapshot),
    | PublishJob::PublishMirror => commands.is_empty(),
    | PublishJob::RoundTripS3 => {
      commands.len() == 3
        && matches!(commands[0], CacheCommand::NegativeControl)
        && matches!(commands[1], CacheCommand::FetchSnapshot)
        && matches!(commands[2], CacheCommand::FetchBlobs)
    },
    | PublishJob::RoundTripMirror => commands.len() == 1 && matches!(commands[0], CacheCommand::FetchMirror),
  }
}

/// The first step with a secret masks the address, and every later one runs only `xtask`.
fn masks_the_address_first(steps: &[PublishStep]) -> bool {
  let mut masked = false;
  let mut index = 0;
  while index < steps.len() {
    let step = steps[index];
    if step.holds_secret {
      let allowed = if masked { step.runs_xtask } else { step.masks_address };
      if !allowed {
        return false;
      }
      masked = true;
    }
    index += 1;
  }
  true
}

fn has_unsafe_step(steps: &[PublishStep]) -> bool {
  let mut index = 0;
  while index < steps.len() {
    if steps[index].writes_github_env || steps[index].ignores_failure {
      return true;
    }
    index += 1;
  }
  false
}

/// The job with the write keys has exactly its reviewed steps. An npm package or Quint could change
/// the `xtask` that a later step runs with the keys, so a step without a secret counts as well.
fn reviewed_steps(job: PublishJob, steps: &[PublishStep]) -> bool {
  match job {
    | PublishJob::PublishS3 => {
      steps.len() == 7
        && matches!(steps[0].text, StepText::CheckoutTools)
        && matches!(steps[1].text, StepText::InstallRust)
        && matches!(steps[2].text, StepText::BuildXtask)
        && matches!(steps[3].text, StepText::DownloadSnapshot)
        && matches!(steps[4].text, StepText::UnpackSnapshot)
        && matches!(steps[5].text, StepText::MaskAddress)
        && matches!(steps[6].text, StepText::PushSnapshot)
    },
    | PublishJob::Snapshot | PublishJob::PublishMirror | PublishJob::RoundTripS3 | PublishJob::RoundTripMirror => true,
  }
}

/// The first rule that the job breaks, in the order of [`PublishJobFault`].
pub fn publish_job_fault(job: PublishJob, facts: JobFacts<'_>) -> Option<PublishJobFault> {
  if !reviewed_frame(job, facts.frame) {
    Some(PublishJobFault::Frame)
  } else if !reviewed_secrets(job, facts.secrets) {
    Some(PublishJobFault::Secrets)
  } else if !reviewed_actions(job, facts.actions) {
    Some(PublishJobFault::Actions)
  } else if !reviewed_commands(job, facts.commands) {
    Some(PublishJobFault::Commands)
  } else if !masks_the_address_first(facts.steps) {
    Some(PublishJobFault::MaskOrder)
  } else if has_unsafe_step(facts.steps) {
    Some(PublishJobFault::UnsafeStep)
  } else if !reviewed_steps(job, facts.steps) {
    Some(PublishJobFault::Steps)
  } else {
    None
  }
}

fn has_forbidden_command(steps: &[MirrorStep]) -> bool {
  let mut index = 0;
  while index < steps.len() {
    if steps[index].replaces_asset || steps[index].runs_repository_code {
      return true;
    }
    index += 1;
  }
  false
}

fn has_role(step: MirrorStep, role: MirrorRole) -> bool {
  match role {
    | MirrorRole::CreatesRelease => step.creates_release,
    | MirrorRole::Uploads => step.uploads,
    | MirrorRole::CleansUp => step.cleans_up,
  }
}

/// The position of the step with this role, if exactly one has it.
fn only_step(steps: &[MirrorStep], role: MirrorRole) -> Option<usize> {
  let mut found = None;
  let mut index = 0;
  while index < steps.len() {
    if has_role(steps[index], role) {
      if found.is_some() {
        return None;
      }
      found = Some(index);
    }
    index += 1;
  }
  found
}

fn creates_prerelease(steps: &[MirrorStep]) -> bool {
  match only_step(steps, MirrorRole::CreatesRelease) {
    | Some(creation) => steps[creation].prerelease,
    | None => false,
  }
}

fn is_reviewed_count(keeps: Option<u32>) -> bool {
  match keeps {
    | Some(count) => count == KEPT_SNAPSHOTS,
    | None => false,
  }
}

fn keeps_generations(steps: &[MirrorStep]) -> bool {
  let Some(upload) = only_step(steps, MirrorRole::Uploads) else {
    return false;
  };
  let Some(cleanup) = only_step(steps, MirrorRole::CleansUp) else {
    return false;
  };
  upload < cleanup
    && steps[upload].reports_upload
    && steps[cleanup].waits_for_upload
    && is_reviewed_count(steps[cleanup].keeps)
}

/// The first rule that the steps of `publish-mirror` break, in the order of [`MirrorFault`]: an
/// existing asset stays, and only a cleanup after an upload deletes old ones.
pub fn mirror_fault(steps: &[MirrorStep]) -> Option<MirrorFault> {
  if has_forbidden_command(steps) {
    Some(MirrorFault::ForbiddenCommand)
  } else if !creates_prerelease(steps) {
    Some(MirrorFault::Prerelease)
  } else if !keeps_generations(steps) {
    Some(MirrorFault::Generations)
  } else {
    None
  }
}
