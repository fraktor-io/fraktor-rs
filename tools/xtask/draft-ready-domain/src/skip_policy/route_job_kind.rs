// SPDX-License-Identifier: Apache-2.0

/// Classification of a check of Main PR CI that runs only for code or only for documentation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RouteJobKind {
  /// A job whose success makes a head count as passed code.
  CodeJob,
  /// `Run CI / fast-gates-aislop`, the other half of the fast gates. It runs for code too, but a
  /// head counts as passed code without it, because `Fraktor CI Gate` requires it already.
  FastGatesAislop,
  /// `Run CI / docs-check`, whose success makes a head count as passed documentation.
  DocsCheck,
}
