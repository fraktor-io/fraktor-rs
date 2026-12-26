// SPDX-License-Identifier: Apache-2.0

//! Identity of an evaluation, for the memo tables and for cycle detection.

use crate::resolve::lookup_mode::LookupMode;

/// Occurrence of a definition together with the scope that it is evaluated in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum EvaluationKey {
  /// A written definition, named by its place in the document tree.
  Definition { occurrence: usize, scope: u32, mode: LookupMode },
  /// A whole merge stack with all of its fields.
  Stack(u32),
}
