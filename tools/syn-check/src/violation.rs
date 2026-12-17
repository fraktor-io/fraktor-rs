use std::path::PathBuf;

use crate::{position::Position, remediation::Remediation};

/// One rule violation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Violation {
  pub rule: String,
  pub path: PathBuf,
  pub position: Position,
  pub message: String,
  pub help: Remediation,
}
