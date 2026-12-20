// SPDX-License-Identifier: Apache-2.0

use std::{
  error::Error,
  fmt::{Display, Formatter, Result as FmtResult},
};

use crate::corpus::PersistenceError;

/// Outcome returned when replaying a persisted failure record does not pass.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReplayError {
  /// Loading or decoding the persisted failure record failed.
  Persistence(PersistenceError),
  /// Replaying the persisted minimal sequence reproduced a property failure.
  Reproduced {
    /// Property name recorded in the file.
    property: String,
    /// Fixed seed recorded in the file.
    seed: u64,
    /// Number of operations in the replayed minimal sequence.
    minimal_len: usize,
    /// Failure message recorded when the sequence was persisted.
    recorded_failure: String,
    /// Failure message observed during replay.
    actual_failure: String,
  },
}

impl Display for ReplayError {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    match self {
      | Self::Persistence(err) => write!(f, "failed to load persisted failure record: {err}"),
      | Self::Reproduced { property, seed, minimal_len, recorded_failure, actual_failure } => write!(
        f,
        "replayed property `{property}` (seed {seed:#018x}, minimal len {minimal_len}) failed: {actual_failure} (recorded: {recorded_failure})"
      ),
    }
  }
}

impl Error for ReplayError {}
