// SPDX-License-Identifier: Apache-2.0
use crate::Kind;

/// The `// spec-kind:` header of a spec file, or why it has none.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Declared {
  Kind(Kind),
  /// No header.
  Undeclared,
  /// A kind that does not exist, or more than one header.
  Unreadable,
}
