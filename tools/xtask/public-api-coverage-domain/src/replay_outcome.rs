// SPDX-License-Identifier: Apache-2.0

/// Outcome of `trace-read` for one replay registration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplayOutcome {
  /// The registered test reads its Quint trace or fixture.
  Passed,
  /// The registration failed `trace-read`.
  Failed,
}
