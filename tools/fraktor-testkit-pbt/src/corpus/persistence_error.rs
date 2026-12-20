// SPDX-License-Identifier: Apache-2.0

use std::{
  error::Error,
  fmt::{Display, Formatter, Result as FmtResult},
  path::PathBuf,
};

/// Error returned when encoding, writing, reading, or decoding a persisted failure record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PersistenceError {
  /// Filesystem I/O failure.
  Io {
    /// Path associated with the I/O operation, if known.
    path: Option<PathBuf>,
    /// Underlying operating-system error message.
    message: String,
  },
  /// Malformed or missing header line in a persisted record.
  InvalidHeader {
    /// 1-based line number where the header error occurred.
    line: usize,
    /// Human-readable description of the problem.
    detail: String,
  },
  /// Record format version is not supported by this reader.
  UnsupportedVersion {
    /// Version found in the file.
    found: u32,
    /// Version expected by this reader.
    expected: u32,
  },
  /// Missing `---` separator between headers and sequence body.
  MissingSeparator,
  /// One encoded sequence item failed validation or decoding.
  InvalidLine {
    /// 1-based line number (or item index when encoding).
    line: usize,
    /// Human-readable decode or encode error.
    detail: String,
  },
  /// Declared `minimal-len` header disagrees with the decoded sequence length.
  LengthMismatch {
    /// Sequence length declared in the header.
    declared: usize,
    /// Actual number of decoded sequence lines.
    actual: usize,
  },
}

impl Display for PersistenceError {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    match self {
      | Self::Io { path: Some(path), message } => write!(f, "I/O error at {}: {message}", path.display()),
      | Self::Io { path: None, message } => write!(f, "I/O error: {message}"),
      | Self::InvalidHeader { line, detail } => write!(f, "invalid header at line {line}: {detail}"),
      | Self::UnsupportedVersion { found, expected } => {
        write!(f, "unsupported failure-record version {found} (expected {expected})")
      },
      | Self::MissingSeparator => write!(f, "missing `---` separator between headers and sequence"),
      | Self::InvalidLine { line, detail } => write!(f, "invalid sequence item at line {line}: {detail}"),
      | Self::LengthMismatch { declared, actual } => {
        write!(f, "minimal-len header declared {declared} item(s), found {actual}")
      },
    }
  }
}

impl Error for PersistenceError {}
