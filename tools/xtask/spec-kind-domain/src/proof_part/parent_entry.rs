// SPDX-License-Identifier: Apache-2.0
/// The registration of the parent.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ParentEntry {
  /// Not one entry under the name of the parent.
  NotSole,
  /// One entry that names a `proof_part_of` itself.
  Part,
  /// One entry that names none.
  Whole,
}
