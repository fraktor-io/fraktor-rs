// SPDX-License-Identifier: Apache-2.0
/// Per-spec ratchet verdict combining layout findings, lockfile membership, and modification state.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SpecRatchetVerdict {
  /// Spec conforms and is not listed in the lockfile.
  Clear,
  /// Path is listed in the lockfile but has no layout violation (conforms or removed).
  RowUnused,
  /// Spec has layout violation(s) and is not listed in the lockfile.
  UnlistedViolation,
  /// Spec has layout violation(s), is listed in the lockfile, and was semantically modified.
  Touched,
  /// Spec has layout violation(s), is listed in the lockfile, and was not semantically modified.
  Grandfathered,
}
