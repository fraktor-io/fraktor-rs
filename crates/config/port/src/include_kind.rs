// SPDX-License-Identifier: Apache-2.0

//! The forms in which an `include` statement names its target.

/// How an `include` statement names what it includes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IncludeKind {
  /// `include "name"`, looked for next to the document that has the statement.
  Heuristic,
  /// `include file("name")`, looked for below the base root.
  File,
}
