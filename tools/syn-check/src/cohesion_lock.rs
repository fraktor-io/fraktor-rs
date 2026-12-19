// SPDX-License-Identifier: Apache-2.0
use std::path::PathBuf;

/// The lock source for the package-cohesion rule.
pub enum CohesionLock {
  /// Compare the checkout with the rows and filenames embedded at build time.
  Embedded,
  /// Use one independent baseline for an external tree without a repository lock.
  External(PathBuf),
  /// Compare the candidate with the lock and filenames of a separate base checkout.
  Base(PathBuf),
}
