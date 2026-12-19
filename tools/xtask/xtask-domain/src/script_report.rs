// SPDX-License-Identifier: Apache-2.0
//! Exit behavior for the recurring inventory of CI and tooling outside xtask.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
  Clean,
  Warnings,
  AnalysisFailed,
}

#[must_use]
pub fn outcome(analysis_complete: bool, has_findings: bool) -> Outcome {
  match (analysis_complete, has_findings) {
    | (true, false) => Outcome::Clean,
    | (true, true) => Outcome::Warnings,
    | (false, _) => Outcome::AnalysisFailed,
  }
}

#[must_use]
pub fn exit_code(outcome: Outcome) -> u8 {
  match outcome {
    | Outcome::Clean | Outcome::Warnings => 0,
    | Outcome::AnalysisFailed => 2,
  }
}
