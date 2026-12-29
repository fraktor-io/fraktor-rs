// SPDX-License-Identifier: Apache-2.0

//! Configuration options controlling [`crate::Config::resolve_with`].

use fraktor_config_domain::resolve::VisitStack;

/// Options controlling substitution resolution (HOCON analogue: `ConfigResolveOptions`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResolveOptions {
  allow_unresolved: bool,
  use_env_fallback: bool,
  max_depth: usize,
  max_bytes: u64,
  max_steps: u64,
}

impl ResolveOptions {
  /// Default maximum resolved byte budget (16 MiB).
  pub const DEFAULT_MAX_BYTES: u64 = 16 * 1024 * 1024;
  /// Default maximum resolution step budget.
  pub const DEFAULT_MAX_STEPS: u64 = 100_000;

  /// Creates default options that fail on missing required substitutions, allow the environment fallback, and use
  /// default budgets.
  pub fn new() -> Self {
    Self {
      allow_unresolved: false,
      use_env_fallback: true,
      max_depth: VisitStack::MAX_CAPACITY,
      max_bytes: Self::DEFAULT_MAX_BYTES,
      max_steps: Self::DEFAULT_MAX_STEPS,
    }
  }

  /// Sets whether missing required substitutions remain unresolved instead of failing.
  pub fn with_allow_unresolved(mut self, allow: bool) -> Self {
    self.allow_unresolved = allow;
    self
  }

  /// Sets whether [`crate::Config::resolve_with_env`] reads a substitution that the tree has no value for from the
  /// environment.
  pub fn with_use_env_fallback(mut self, use_env_fallback: bool) -> Self {
    self.use_env_fallback = use_env_fallback;
    self
  }

  /// Sets the maximum active substitution chain depth (clamped to [`VisitStack::MAX_CAPACITY`]).
  pub fn with_max_depth(mut self, max_depth: usize) -> Self {
    self.max_depth = max_depth;
    self
  }

  /// Sets the maximum resolved byte budget.
  pub fn with_max_bytes(mut self, max_bytes: u64) -> Self {
    self.max_bytes = max_bytes;
    self
  }

  /// Sets the maximum resolution step budget.
  pub fn with_max_steps(mut self, max_steps: u64) -> Self {
    self.max_steps = max_steps;
    self
  }

  /// Returns `true` when unresolved required substitutions are kept in place.
  pub fn allow_unresolved(self) -> bool {
    self.allow_unresolved
  }

  /// Returns `true` when substitutions that the tree has no value for may be read from the environment.
  pub fn use_env_fallback(self) -> bool {
    self.use_env_fallback
  }

  /// Returns the configured maximum active substitution chain depth.
  pub fn max_depth(self) -> usize {
    self.max_depth
  }

  /// Returns the configured maximum resolved byte budget.
  pub fn max_bytes(self) -> u64 {
    self.max_bytes
  }

  /// Returns the configured maximum resolution step budget.
  pub fn max_steps(self) -> u64 {
    self.max_steps
  }
}

impl Default for ResolveOptions {
  fn default() -> Self {
    Self::new()
  }
}
