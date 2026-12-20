// SPDX-License-Identifier: Apache-2.0
use crate::Kind;

/// The `// spec-kind:` header of a spec file, or its absence.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Declared {
  Kind(Kind),
  /// No header.
  Undeclared,
}
