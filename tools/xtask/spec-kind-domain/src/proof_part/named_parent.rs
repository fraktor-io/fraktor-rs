// SPDX-License-Identifier: Apache-2.0
use super::SourceFacts;

/// What `proof_part_of` names.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NamedParent {
  /// No normalized path of a `.qnt` file.
  Malformed,
  /// A file that does not exist.
  Missing,
  /// The part itself.
  Itself,
  /// Another file that exists.
  Another(SourceFacts),
}
