// SPDX-License-Identifier: Apache-2.0
//! Whether a spec that names a `proof_part_of` is a proof part of a 1-step induction (#3212,
//! docs/design/spec-kind.md section 4.4).

mod eligibility;
pub use eligibility::Eligibility;
mod named_parent;
pub use named_parent::NamedParent;
mod parent_entry;
pub use parent_entry::ParentEntry;
mod part_entry;
pub use part_entry::PartEntry;
mod sole_entry;
pub use sole_entry::SoleEntry;
mod source_facts;
pub use source_facts::SourceFacts;
mod steps;
pub use steps::Steps;

use crate::{Declared, Kind};

/// The first broken rule of section 4.4, in the order of its list.
pub fn judge_part(entry: PartEntry) -> Eligibility {
  match entry {
    | PartEntry::NotSole => Eligibility::EntryNotSole,
    | PartEntry::Sole(sole) => judge_sole_entry(sole),
  }
}

fn judge_sole_entry(entry: SoleEntry) -> Eligibility {
  match (entry.parent, entry.max_steps, entry.full_max_steps) {
    | (NamedParent::Malformed, _, _) => Eligibility::ParentMalformed,
    | (NamedParent::Missing, _, _) => Eligibility::ParentMissing,
    | (NamedParent::Itself, _, _) => Eligibility::ParentItself,
    | (NamedParent::Another(_), Steps::Absent | Steps::Other, _) => Eligibility::StepsNotOne,
    | (NamedParent::Another(_), Steps::One, Steps::Other) => Eligibility::FullStepsNotOne,
    | (NamedParent::Another(facts), Steps::One, Steps::Absent | Steps::One) => judge_sources(facts),
  }
}

fn judge_sources(facts: SourceFacts) -> Eligibility {
  match facts.parent_entry {
    | ParentEntry::NotSole => Eligibility::ParentEntryNotSole,
    | ParentEntry::Part => Eligibility::ParentIsPart,
    | ParentEntry::Whole => {
      if !is_impl(facts.part_header) || !is_impl(facts.parent_header) {
        Eligibility::NotImpl
      } else if facts.declares_own {
        Eligibility::OwnDeclaration
      } else if !facts.imports_parent {
        Eligibility::ParentNotImported
      } else if facts.imports_foreign_state {
        Eligibility::ForeignState
      } else {
        Eligibility::Eligible
      }
    },
  }
}

fn is_impl(header: Declared) -> bool {
  matches!(header, Declared::Kind(Kind::Impl))
}

#[cfg(test)]
#[path = "proof_part_test.rs"]
mod tests;
