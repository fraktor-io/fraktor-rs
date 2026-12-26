// SPDX-License-Identifier: Apache-2.0
/// The rules that a `// spec-version:` header asks for, or why it asks for none.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VersionClass {
  /// `0.1.x`, or no header.
  Legacy,
  /// `0.2.x`.
  Strict,
  /// A version that this checker has no rules for.
  Unsupported,
  Malformed,
  Duplicate,
}
