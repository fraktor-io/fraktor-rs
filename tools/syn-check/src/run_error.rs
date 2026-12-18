use std::{fmt, io, path::PathBuf};

/// Why a run could not start.
use std::error;
#[derive(Debug)]
pub enum RunError {
  UnknownRule(String),
  Io(PathBuf, io::Error),
  /// The closed state of a burn-down issue named in `cohesion.lock` could not be read.
  IssueState {
    id: u32,
    attempts: usize,
    why: String,
  },
}

impl fmt::Display for RunError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::UnknownRule(rule) => write!(formatter, "unknown rule `{rule}`"),
      | Self::Io(path, error) => write!(formatter, "{}: {error}", path.display()),
      | Self::IssueState { id, attempts, why } => write!(
        formatter,
        "cannot read whether #{id} is closed after {attempts} attempts ({why}); this is a network or GitHub API failure, \
         not a cohesion.lock violation; `syn-check lock-issues --offline` skips only that check"
      ),
    }
  }
}

impl error::Error for RunError {}
