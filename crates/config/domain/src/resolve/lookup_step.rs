// SPDX-License-Identifier: Apache-2.0

/// How the lookup of a substitution goes on after one place.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LookupStep {
  /// It ends with the value that stands there.
  Value,
  /// It looks at the path from the configuration root.
  Root,
  /// It asks the environment (`HOCON.md:614-622`).
  Environment,
  /// It ends without a value.
  Missing,
}
