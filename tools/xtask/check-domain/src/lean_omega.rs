// SPDX-License-Identifier: Apache-2.0
//! Whether a Lean file stays within its limit of `omega` tactics (#199, #2164).

/// Verdict on one file.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LimitVerdict {
  Within,
  /// The file has more than `allowed` occurrences. All after the first `allowed` ones are faults.
  Exceeded {
    allowed: usize,
  },
}

/// Judges a file with `count` occurrences against the limit that the baseline gives it, `None` when
/// it has no entry. Such a file may have no occurrence.
pub fn limit_verdict(count: usize, limit: Option<usize>) -> LimitVerdict {
  let allowed = match limit {
    | Some(allowed) => allowed,
    | None => 0,
  };
  if count > allowed {
    LimitVerdict::Exceeded { allowed }
  } else {
    LimitVerdict::Within
  }
}
