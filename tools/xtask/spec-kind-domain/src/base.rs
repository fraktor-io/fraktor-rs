// SPDX-License-Identifier: Apache-2.0
use crate::Row;

/// What the base commit has for a spec.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Base {
  /// There is no base, or it has no list yet.
  NotCompared,
  /// The base has no such spec.
  NewSpec,
  /// The base has the spec, with this row.
  Known(Row),
}
