// SPDX-License-Identifier: Apache-2.0

//! Purpose of an evaluation.

/// Tells whether an evaluation needs the value itself or only a way through it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum LookupMode {
  /// The value becomes a part of the result.
  Value,
  /// Only the keys matter, because a path expression passes through the value.
  Path,
}
