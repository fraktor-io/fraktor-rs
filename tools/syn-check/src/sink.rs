use crate::{position::Position, remediation::Remediation};

/// Collects what one rule finds in one file.
#[derive(Default)]
pub struct Sink {
  findings: Vec<(Position, String, Option<Remediation>)>,
}

impl Sink {
  pub fn new() -> Self {
    Self::default()
  }

  /// Reports a violation at `at`. The checker adds the rule id, path, and default help.
  pub fn report(&mut self, at: Position, message: impl Into<String>) {
    self.findings.push((at, message.into(), None));
  }

  /// Reports a violation at `at` with custom non-empty remediation guidance.
  pub fn report_with_help(&mut self, at: Position, message: impl Into<String>, help: Remediation) {
    self.findings.push((at, message.into(), Some(help)));
  }

  pub(crate) fn into_findings(self) -> Vec<(Position, String, Option<Remediation>)> {
    self.findings
  }
}
