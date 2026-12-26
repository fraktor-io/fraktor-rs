// SPDX-License-Identifier: Apache-2.0
use super::{judge_citation, judge_link, CitationVerdict, LinkVerdict, Standing};

#[test]
fn only_a_lasting_entry_with_the_day_stands_behind_a_citation() {
  for (standing, records_the_day, verdict) in [
    (Standing::Absent, false, CitationVerdict::Orphan),
    (Standing::Absent, true, CitationVerdict::Orphan),
    (Standing::Temporary, false, CitationVerdict::NotLasting),
    (Standing::Temporary, true, CitationVerdict::NotLasting),
    (Standing::Lasting, false, CitationVerdict::DayNotRecorded),
    (Standing::Lasting, true, CitationVerdict::Recorded),
  ] {
    assert_eq!(judge_citation(standing, records_the_day), verdict, "{standing:?} {records_the_day}");
  }
}

#[test]
fn a_link_needs_its_note_or_its_row_and_never_both() {
  for (is_noted, is_listed, verdict) in [
    (true, false, LinkVerdict::Noted),
    (true, true, LinkVerdict::StaleRow),
    (false, true, LinkVerdict::Legacy),
    (false, false, LinkVerdict::Missing),
  ] {
    assert_eq!(judge_link(is_noted, is_listed), verdict, "{is_noted} {is_listed}");
  }
}
