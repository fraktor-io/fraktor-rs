// SPDX-License-Identifier: Apache-2.0

#[cfg(test)]
#[path = "property_config_test.rs"]
mod tests;

use std::{env, path::PathBuf};

use crate::shrink::ShrinkBudget;

/// Configuration for a fixed-seed property-based test run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PropertyConfig {
  property_name: String,
  base_seed: u64,
  cases: usize,
  steps_per_case: usize,
  shrink_budget: ShrinkBudget,
  persist_path: Option<PathBuf>,
}

fn parse_env_seed(raw: &str) -> Option<u64> {
  let trimmed = raw.trim();
  if let Some(hex) = trimmed.strip_prefix("0x").or_else(|| trimmed.strip_prefix("0X")) {
    u64::from_str_radix(hex, 16).ok()
  } else {
    trimmed.parse::<u64>().ok()
  }
}

fn sanitize_filename(name: &str) -> String {
  let sanitized: String =
    name.chars().map(|ch| if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' { ch } else { '_' }).collect();
  if sanitized.is_empty() {
    "property".to_owned()
  } else {
    sanitized
  }
}

impl PropertyConfig {
  /// Default number of fixed-seed cases per property run.
  pub const DEFAULT_CASES: usize = 64;

  /// Default number of generated operations per case.
  pub const DEFAULT_STEPS_PER_CASE: usize = 200;

  /// Creates a property configuration with deterministic defaults.
  #[must_use]
  pub fn new(property_name: impl Into<String>, base_seed: u64) -> Self {
    Self {
      property_name: property_name.into(),
      base_seed,
      cases: Self::DEFAULT_CASES,
      steps_per_case: Self::DEFAULT_STEPS_PER_CASE,
      shrink_budget: ShrinkBudget::default(),
      persist_path: None,
    }
  }

  /// Sets the number of fixed-seed cases to execute.
  #[must_use]
  pub const fn with_cases(mut self, cases: usize) -> Self {
    self.cases = cases;
    self
  }

  /// Sets the sequence length hint passed to the generator on each case.
  #[must_use]
  pub const fn with_steps_per_case(mut self, steps_per_case: usize) -> Self {
    self.steps_per_case = steps_per_case;
    self
  }

  /// Sets the shrinking budget applied when a case fails.
  #[must_use]
  pub const fn with_shrink_budget(mut self, shrink_budget: ShrinkBudget) -> Self {
    self.shrink_budget = shrink_budget;
    self
  }

  /// Sets the file path where a discovered minimal failing sequence is persisted.
  #[must_use]
  pub fn with_persist_path(mut self, path: impl Into<PathBuf>) -> Self {
    self.persist_path = Some(path.into());
    self
  }

  /// Applies optional environment overrides (`FRAKTOR_PBT_SEED`, `FRAKTOR_PBT_CASES`,
  /// `FRAKTOR_PBT_STEPS`, `FRAKTOR_PBT_PERSIST_DIR`).
  ///
  /// When `FRAKTOR_PBT_SEED` is set and `FRAKTOR_PBT_CASES` is unset, `cases` is set to `1`
  /// so a single reproducing seed runs immediately.
  #[must_use]
  pub fn with_env_overrides(self) -> Self {
    self.apply_overrides(
      env::var("FRAKTOR_PBT_SEED").ok().as_deref(),
      env::var("FRAKTOR_PBT_CASES").ok().as_deref(),
      env::var("FRAKTOR_PBT_STEPS").ok().as_deref(),
      env::var("FRAKTOR_PBT_PERSIST_DIR").ok().as_deref(),
    )
  }

  pub(crate) fn apply_overrides(
    mut self,
    seed_override: Option<&str>,
    cases_override: Option<&str>,
    steps_override: Option<&str>,
    persist_dir_override: Option<&str>,
  ) -> Self {
    let mut seed_was_set = false;
    if let Some(seed) = seed_override.and_then(parse_env_seed) {
      self.base_seed = seed;
      seed_was_set = true;
    }
    if let Some(cases) = cases_override.and_then(|raw| raw.trim().parse::<usize>().ok()) {
      self.cases = cases;
    } else if seed_was_set {
      self.cases = 1;
    }
    if let Some(steps) = steps_override.and_then(|raw| raw.trim().parse::<usize>().ok()) {
      self.steps_per_case = steps;
    }
    if self.persist_path.is_none() {
      if let Some(dir) = persist_dir_override.map(str::trim).filter(|dir| !dir.is_empty()) {
        let filename = format!("{}.pbt", sanitize_filename(&self.property_name));
        self.persist_path = Some(PathBuf::from(dir).join(filename));
      }
    }
    self
  }

  /// Returns the property name.
  #[must_use]
  pub fn property_name(&self) -> &str {
    &self.property_name
  }

  /// Returns the starting fixed seed.
  #[must_use]
  pub const fn base_seed(&self) -> u64 {
    self.base_seed
  }

  /// Returns the deterministic seed assigned to `case_index`.
  #[must_use]
  pub const fn seed_for_case(&self, case_index: usize) -> u64 {
    self.base_seed.wrapping_add(case_index as u64)
  }

  /// Returns the configured case count.
  #[must_use]
  pub const fn cases(&self) -> usize {
    self.cases
  }

  /// Returns the configured step count per case.
  #[must_use]
  pub const fn steps_per_case(&self) -> usize {
    self.steps_per_case
  }

  /// Returns the configured shrink budget.
  #[must_use]
  pub const fn shrink_budget(&self) -> ShrinkBudget {
    self.shrink_budget
  }

  /// Returns the optional persistence path for minimal failing sequences.
  #[must_use]
  pub fn persist_path(&self) -> Option<&PathBuf> {
    self.persist_path.as_ref()
  }
}
