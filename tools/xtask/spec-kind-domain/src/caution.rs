// SPDX-License-Identifier: Apache-2.0
//! The check between the `CAUTION` notes of the `interface` specs and the entries of
//! `docs/pekko-differences/`, in both directions (#3014, docs/design/spec-kind.md section 9.6).

mod citation_verdict;
pub use citation_verdict::CitationVerdict;
mod link_verdict;
pub use link_verdict::LinkVerdict;
mod standing;
pub use standing::Standing;

/// Whether an approval that a note cites is the one of a lasting difference. `standing` is of the
/// entries with the cited issue, and `records_the_day` says whether a lasting one has the cited
/// day.
pub fn judge_citation(standing: Standing, records_the_day: bool) -> CitationVerdict {
  match (standing, records_the_day) {
    | (Standing::Absent, _) => CitationVerdict::Orphan,
    | (Standing::Temporary, _) => CitationVerdict::NotLasting,
    | (Standing::Lasting, false) => CitationVerdict::DayNotRecorded,
    | (Standing::Lasting, true) => CitationVerdict::Recorded,
  }
}

/// Whether a lasting difference and an `interface` spec that belong together may stand as they are.
/// `is_noted` says that a note of the spec cites the approval that the entry records.
pub fn judge_link(is_noted: bool, is_listed: bool) -> LinkVerdict {
  match (is_noted, is_listed) {
    | (true, false) => LinkVerdict::Noted,
    | (true, true) => LinkVerdict::StaleRow,
    | (false, true) => LinkVerdict::Legacy,
    | (false, false) => LinkVerdict::Missing,
  }
}

#[cfg(test)]
#[path = "caution_test.rs"]
mod tests;
