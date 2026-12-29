// SPDX-License-Identifier: Apache-2.0

//! Limits of [`crate::Config::parse_source`].

use fraktor_config_domain::include::IncludePathPolicy;

/// Which paths `include` statements may name, and how much they may read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IncludeOptions {
  path_policy: IncludePathPolicy,
  max_depth: u32,
  max_bytes: u64,
}

impl IncludeOptions {
  /// Default number of included documents that may be open at once.
  pub const DEFAULT_MAX_DEPTH: u32 = 50;
  /// Default number of bytes that all included documents may have together (16 MiB).
  pub const DEFAULT_MAX_BYTES: u64 = 16 * 1024 * 1024;

  /// Creates options that keep every target below the base root and use the default limits.
  pub fn new() -> Self {
    Self {
      path_policy: IncludePathPolicy::InsideRoot,
      max_depth: Self::DEFAULT_MAX_DEPTH,
      max_bytes: Self::DEFAULT_MAX_BYTES,
    }
  }

  /// Sets which paths an `include` statement may name.
  pub fn with_path_policy(mut self, path_policy: IncludePathPolicy) -> Self {
    self.path_policy = path_policy;
    self
  }

  /// Sets how many included documents may be open at once, of which there are never more than 63.
  pub fn with_max_depth(mut self, max_depth: u32) -> Self {
    self.max_depth = max_depth;
    self
  }

  /// Sets how many bytes all included documents may have together. A document counts each time it is included.
  pub fn with_max_bytes(mut self, max_bytes: u64) -> Self {
    self.max_bytes = max_bytes;
    self
  }

  /// Returns which paths an `include` statement may name.
  pub fn path_policy(self) -> IncludePathPolicy {
    self.path_policy
  }

  /// Returns how many included documents may be open at once.
  pub fn max_depth(self) -> u32 {
    self.max_depth
  }

  /// Returns how many bytes all included documents may have together.
  pub fn max_bytes(self) -> u64 {
    self.max_bytes
  }
}

impl Default for IncludeOptions {
  fn default() -> Self {
    Self::new()
  }
}
