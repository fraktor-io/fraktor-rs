// SPDX-License-Identifier: Apache-2.0

//! Verdict on a substitution cycle that a lookup met below a link (#3186).

/// Decision of one link of a path lookup when the lookup below it ended in a cycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CycleVerdict {
  /// The link is optional and part of the cycle, so the cycle is a missing value there.
  OmitLink,
  /// The link is required or only leads into the cycle, so the cycle stays an error.
  ReportCycle,
}

impl CycleVerdict {
  /// Decides per `HOCON.md` "Self-Referential Substitutions" whether the cycle is a missing value
  /// at the link to `target`.
  ///
  /// `chain` holds the targets of the lookup from the one that came twice up to its second visit.
  /// The link that reached this target first may lie outside the cycle, so the two ends of `chain`
  /// do not make a link part of the cycle. The link that closes the cycle is not decided here: its
  /// lookup never starts.
  pub fn decide(optional: bool, target: usize, chain: &[usize]) -> Self {
    if optional && Self::is_inside(target, chain) {
      Self::OmitLink
    } else {
      Self::ReportCycle
    }
  }

  /// Returns `true` when `target` stands between the two ends of `chain`.
  fn is_inside(target: usize, chain: &[usize]) -> bool {
    if chain.is_empty() {
      return false;
    }
    let last = chain.len() - 1;
    let mut i = 1;
    while i < last {
      if chain[i] == target {
        return true;
      }
      i += 1;
    }
    false
  }
}
