// SPDX-License-Identifier: Apache-2.0
//! Whether a job of `ci.yml` keeps the Cargo registry, and only the registry, of exactly the
//! workspaces that it builds. `check-tests` and `check-tools` follow this rule. Proved in
//! `tools/lean/tooling/WorkflowsPolicy/CheckTestsSetup.lean`.

/// One `Swatinem/rust-cache` step as the workflow writes it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CacheStep {
  /// Position among the steps of the job.
  pub at:            usize,
  /// The step has an `if`.
  pub conditional:   bool,
  /// `shared-key` is the key of this job.
  pub own_key:       bool,
  /// The target directories are cached too, which the action does unless `cache-targets` is
  /// `false`.
  pub keeps_targets: bool,
}

/// One workspace that the cache step lists or that a command of the job builds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WorkspaceUse {
  /// How often `workspaces` lists it.
  pub listed: usize,
  /// A command of the job builds it.
  pub built:  bool,
}

/// What one job says about its cache.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CacheUse<'a> {
  /// Every cache step of the job.
  pub steps:      &'a [CacheStep],
  /// Every workspace that is listed or built, once each.
  pub workspaces: &'a [WorkspaceUse],
  /// Position of `cargo-build-jobs`, if the job has it.
  pub jobs_at:    Option<usize>,
}

/// The first rule that a cache breaks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RegistryCacheFault {
  /// There is not exactly one cache step.
  StepCount,
  /// The listed workspaces are not the built ones, or one is listed twice.
  Workspaces,
  /// `cargo-build-jobs` comes first. Its `CARGO_BUILD_JOBS` would split the key by the number of
  /// cores.
  AfterBuildJobs,
  Conditional,
  SharedKey,
  /// The target directories are cached as well.
  Targets,
}

/// Whether every built workspace is listed once and no other one is listed.
fn lists_built_workspaces(workspaces: &[WorkspaceUse]) -> bool {
  let mut index = 0;
  while index < workspaces.len() {
    let expected = if workspaces[index].built { 1 } else { 0 };
    if workspaces[index].listed != expected {
      return false;
    }
    index += 1;
  }
  true
}

/// The first broken rule, in the order of [`RegistryCacheFault`]. A job without `cargo-build-jobs`
/// may have its cache anywhere.
pub fn registry_cache_fault(cache: CacheUse<'_>) -> Option<RegistryCacheFault> {
  if cache.steps.len() != 1 {
    return Some(RegistryCacheFault::StepCount);
  }
  let step = cache.steps[0];
  if !lists_built_workspaces(cache.workspaces) {
    return Some(RegistryCacheFault::Workspaces);
  }
  if let Some(jobs_at) = cache.jobs_at {
    if step.at >= jobs_at {
      return Some(RegistryCacheFault::AfterBuildJobs);
    }
  }
  if step.conditional {
    Some(RegistryCacheFault::Conditional)
  } else if !step.own_key {
    Some(RegistryCacheFault::SharedKey)
  } else if step.keeps_targets {
    Some(RegistryCacheFault::Targets)
  } else {
    None
  }
}
