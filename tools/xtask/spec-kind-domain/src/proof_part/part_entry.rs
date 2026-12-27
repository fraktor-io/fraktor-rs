// SPDX-License-Identifier: Apache-2.0
use super::SoleEntry;

/// The registration of a spec that names a `proof_part_of`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PartEntry {
  /// Not the one entry for the spec, under the name of the spec.
  NotSole,
  /// The one entry for the spec, under the name of the spec.
  Sole(SoleEntry),
}
