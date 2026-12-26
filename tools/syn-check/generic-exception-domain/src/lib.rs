// SPDX-License-Identifier: Apache-2.0
//! Ratchet of the generic-exception-usage rule (#3040).
#![no_std]

/// Judgement of one source file against its lock row. Every variant except `Clean` is a violation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
  /// The row equals the number of sites, or the file has neither.
  Clean,
  /// The file has sites and no row.
  Unlocked,
  /// The file has more sites than its row allows.
  Growth,
  /// The file has fewer sites than its row says, so the row must be lowered.
  Tighten,
  /// The file has no site, so the row must be deleted.
  Stale,
}

/// Judge the number of sites in one file. `cap` is the count in the lock row, if there is a row.
pub fn judge(count: u32, cap: Option<u32>) -> Verdict {
  match cap {
    | None => {
      if count > 0 {
        Verdict::Unlocked
      } else {
        Verdict::Clean
      }
    },
    | Some(cap) => {
      if count == 0 {
        Verdict::Stale
      } else if count > cap {
        Verdict::Growth
      } else if count < cap {
        Verdict::Tighten
      } else {
        Verdict::Clean
      }
    },
  }
}

/// Whether a change makes the lock larger than the lock of its base commit.
///
/// The totals are compared, not the rows, so a site can move to another file together with its count.
pub fn lock_grew(base_total: u64, candidate_total: u64) -> bool {
  candidate_total > base_total
}
