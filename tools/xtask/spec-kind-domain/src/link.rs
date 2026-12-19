// SPDX-License-Identifier: Apache-2.0
/// How a spec's `// spec-pair:` line relates to the counterpart it names.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Link {
  /// The counterpart exists and names this spec back.
  Mutual,
  /// The counterpart exists and names another spec, or none.
  OneSided,
  /// No file of that name exists beside this spec.
  Dangling,
}
