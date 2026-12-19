// SPDX-License-Identifier: Apache-2.0
/// How the command ends when it reports findings.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Mode {
  /// Fail on any finding.
  Check,
  /// Report the findings as warnings and pass, until they reach zero (docs/design/spec-kind.md
  /// section 3.2). An input the command cannot read fails in either mode.
  Warn,
}
