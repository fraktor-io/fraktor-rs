// SPDX-License-Identifier: Apache-2.0

//! Reasons why a `CONFIG_FORCE_` name gives no key.

/// Reason why a name with the `CONFIG_FORCE_` prefix gives no configuration key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MangleError {
  /// The caller's buffer is shorter than the name without its prefix.
  BufferTooSmall,
  /// Four or more underscores follow each other. `README.md` gives no meaning to such a run.
  LongUnderscoreRun,
}
