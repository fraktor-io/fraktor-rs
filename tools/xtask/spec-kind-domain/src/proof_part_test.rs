// SPDX-License-Identifier: Apache-2.0
use super::{judge_part, Eligibility, NamedParent, ParentEntry, PartEntry, SoleEntry, SourceFacts, Steps};
use crate::{Declared, Kind};

const FACTS: SourceFacts = SourceFacts {
  parent_entry:          ParentEntry::Whole,
  part_header:           Declared::Kind(Kind::Impl),
  parent_header:         Declared::Kind(Kind::Impl),
  declares_own:          false,
  imports_parent:        true,
  imports_foreign_state: false,
};
const SOLE: SoleEntry =
  SoleEntry { parent: NamedParent::Another(FACTS), max_steps: Steps::One, full_max_steps: Steps::One };

fn judge(facts: SourceFacts) -> Eligibility {
  judge_part(PartEntry::Sole(SoleEntry { parent: NamedParent::Another(facts), ..SOLE }))
}

#[test]
fn a_part_that_keeps_every_rule_is_eligible() {
  assert_eq!(judge_part(PartEntry::Sole(SOLE)), Eligibility::Eligible);
  assert_eq!(judge_part(PartEntry::Sole(SoleEntry { full_max_steps: Steps::Absent, ..SOLE })), Eligibility::Eligible);
}

#[test]
fn a_registration_names_its_broken_rule() {
  assert_eq!(judge_part(PartEntry::NotSole), Eligibility::EntryNotSole);
  for (entry, verdict) in [
    (SoleEntry { parent: NamedParent::Malformed, ..SOLE }, Eligibility::ParentMalformed),
    (SoleEntry { parent: NamedParent::Missing, ..SOLE }, Eligibility::ParentMissing),
    (SoleEntry { parent: NamedParent::Itself, max_steps: Steps::Other, ..SOLE }, Eligibility::ParentItself),
    (SoleEntry { max_steps: Steps::Absent, ..SOLE }, Eligibility::StepsNotOne),
    (SoleEntry { max_steps: Steps::Other, full_max_steps: Steps::Other, ..SOLE }, Eligibility::StepsNotOne),
    (SoleEntry { full_max_steps: Steps::Other, ..SOLE }, Eligibility::FullStepsNotOne),
  ] {
    assert_eq!(judge_part(PartEntry::Sole(entry)), verdict, "{entry:?}");
  }
}

#[test]
fn the_sources_name_the_first_broken_rule() {
  for (facts, verdict) in [
    (SourceFacts { parent_entry: ParentEntry::NotSole, ..FACTS }, Eligibility::ParentEntryNotSole),
    (SourceFacts { parent_entry: ParentEntry::Part, imports_parent: false, ..FACTS }, Eligibility::ParentIsPart),
    (SourceFacts { part_header: Declared::Undeclared, ..FACTS }, Eligibility::NotImpl),
    (SourceFacts { parent_header: Declared::Kind(Kind::Boundary), declares_own: true, ..FACTS }, Eligibility::NotImpl),
    (SourceFacts { declares_own: true, imports_parent: false, ..FACTS }, Eligibility::OwnDeclaration),
    (SourceFacts { imports_parent: false, imports_foreign_state: true, ..FACTS }, Eligibility::ParentNotImported),
    (SourceFacts { imports_foreign_state: true, ..FACTS }, Eligibility::ForeignState),
  ] {
    assert_eq!(judge(facts), verdict, "{facts:?}");
  }
}
