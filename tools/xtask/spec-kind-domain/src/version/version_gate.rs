// SPDX-License-Identifier: Apache-2.0
/// Verdict on the version of one spec. Only `Strict` and `Legacy` pass.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VersionGate {
  /// The rules of `0.2.x` apply.
  Strict,
  /// The ratchet lists the spec, so it only gets a warning.
  Legacy,
  /// A `0.2.x` spec still has a row.
  StaleRow,
  /// A `0.1.x` or unversioned spec without a row.
  UnlistedLegacy,
  Unsupported,
  Malformed,
  Duplicate,
}
