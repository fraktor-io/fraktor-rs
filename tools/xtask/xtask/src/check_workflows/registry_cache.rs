// SPDX-License-Identifier: Apache-2.0
//! Reads the cache of a job for `workflows_domain::registry_cache`, which decides about it.
use std::collections::BTreeSet;

use serde_json::Value;
use workflows_domain::registry_cache::{registry_cache_fault, CacheStep, CacheUse, RegistryCacheFault, WorkspaceUse};

/// The cache steps of one job, and the workspaces that they list and that its commands build.
pub(super) struct JobCache<'a> {
  job:        &'a str,
  steps:      Vec<CacheStep>,
  listed:     Vec<&'a str>,
  built:      BTreeSet<&'a str>,
  workspaces: Vec<WorkspaceUse>,
  jobs_at:    Option<usize>,
}

/// The workspaces that the steps name with `--manifest-path`.
fn built_workspaces(steps: &[Value]) -> BTreeSet<&str> {
  steps
    .iter()
    .filter_map(|step| step["run"].as_str())
    .flat_map(|run| run.split_whitespace().skip_while(|word| *word != "--manifest-path"))
    .filter_map(|word| word.strip_suffix("/Cargo.toml"))
    .collect()
}

impl<'a> JobCache<'a> {
  pub(super) fn read(job: &'a str, shared_key: &str, steps: &'a [Value], jobs_at: Option<usize>) -> Self {
    let caches: Vec<_> = steps
      .iter()
      .enumerate()
      .filter(|(_, step)| step["uses"].as_str().is_some_and(|uses| uses.starts_with("Swatinem/rust-cache@")))
      .collect();
    let listed: Vec<_> = caches
      .iter()
      .filter_map(|(_, step)| step["with"]["workspaces"].as_str())
      .flat_map(str::split_whitespace)
      .collect();
    let built = built_workspaces(steps);
    let named: BTreeSet<_> = listed.iter().copied().chain(built.iter().copied()).collect();
    Self {
      job,
      steps: caches
        .iter()
        .map(|(at, step)| CacheStep {
          at:            *at,
          conditional:   step.get("if").is_some(),
          own_key:       step["with"]["shared-key"] == shared_key,
          keeps_targets: step["with"]["cache-targets"] != false,
        })
        .collect(),
      workspaces: named
        .iter()
        .map(|name| WorkspaceUse {
          listed: listed.iter().filter(|other| *other == name).count(),
          built:  built.contains(name),
        })
        .collect(),
      listed,
      built,
      jobs_at,
    }
  }

  pub(super) fn facts(&self) -> CacheUse<'_> {
    CacheUse { steps: &self.steps, workspaces: &self.workspaces, jobs_at: self.jobs_at }
  }

  /// Names both lists of workspaces when they are what `fault` is about.
  pub(super) fn explain(&self, fault: RegistryCacheFault) {
    if fault == RegistryCacheFault::Workspaces {
      eprintln!("{} caches the workspaces {:?} and builds {:?}", self.job, self.listed, self.built);
    }
  }

  pub(super) fn accepted(&self) -> bool {
    let fault = registry_cache_fault(self.facts());
    if let Some(fault) = fault {
      self.explain(fault);
    }
    fault.is_none()
  }
}
