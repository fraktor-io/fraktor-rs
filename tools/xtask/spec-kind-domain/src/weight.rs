// SPDX-License-Identifier: Apache-2.0
/// How much a finding counts, and so a spec with its heaviest finding.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Weight {
  /// No finding, or no such spec.
  Free,
  /// A hint. It keeps a spec of main on the list and never stops a new one.
  Hint,
  /// A certain finding. The spec needs a row in the list.
  Certain,
  /// An error that no row excuses.
  Fatal,
}
