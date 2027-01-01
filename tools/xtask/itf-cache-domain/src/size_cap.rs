// SPDX-License-Identifier: Apache-2.0
//! Which traces may be larger than the size cap, and how their frozen ceilings may change (#4084).

#[cfg(test)]
#[path = "size_cap_test.rs"]
mod tests;

/// The largest size of a trace without a row in the lockfile, in bytes of uncompressed JSON.
pub const TRACE_CAP_BYTES: u64 = 1_048_576;

/// Verdict on one trace path, which has a file, a row in the lockfile, or both.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SizeCapVerdict {
  /// No row, and no file above the cap.
  Within,
  /// The file is above the cap, and its row allows the size.
  Frozen,
  /// The file is above the cap and has no row.
  Unlocked,
  /// The file is larger than its row allows.
  CeilingExceeded,
  /// The row names a file that is gone or within the cap.
  StaleRow,
  /// The row freezes a size that the cap allows anyway.
  NeedlessRow,
}

/// Verdict on one row of the lockfile against the base commit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RatchetVerdict {
  /// The base allows at least this size.
  Held,
  /// The base allows no size above the cap for this path.
  Added,
  /// The base allows less.
  Raised,
}

/// Evaluates the trace of `trace_bytes` bytes, `None` when the file does not exist, against the cap
/// and the ceiling of its row.
///
/// The first fault wins: a row that is wrong whatever the file looks like, a row without a file
/// above the cap, and then the size itself.
pub fn size_cap_verdict(trace_bytes: Option<u64>, cap_bytes: u64, locked_ceiling: Option<u64>) -> SizeCapVerdict {
  let bytes = match trace_bytes {
    | Some(bytes) => bytes,
    | None => 0,
  };
  match locked_ceiling {
    | None => {
      if bytes > cap_bytes {
        SizeCapVerdict::Unlocked
      } else {
        SizeCapVerdict::Within
      }
    },
    | Some(ceiling) => {
      if ceiling <= cap_bytes {
        SizeCapVerdict::NeedlessRow
      } else if bytes <= cap_bytes {
        SizeCapVerdict::StaleRow
      } else if bytes > ceiling {
        SizeCapVerdict::CeilingExceeded
      } else {
        SizeCapVerdict::Frozen
      }
    },
  }
}

/// Evaluates a row with the ceiling `ceiling` against the one that the base commit allows for the
/// same path, `None` when it allows none.
pub fn ratchet_verdict(ceiling: u64, base_ceiling: Option<u64>) -> RatchetVerdict {
  match base_ceiling {
    | None => RatchetVerdict::Added,
    | Some(base) => {
      if ceiling > base {
        RatchetVerdict::Raised
      } else {
        RatchetVerdict::Held
      }
    },
  }
}
